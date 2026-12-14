# This test is aimed to test the ddl execution for split tables when one table is split and merge
# 1. Start two ticdc-rs servers, and create a table with  multiple regions.
# 2. we enable the split table param, and start a changefeed, and write a ddl and dml event.
# 3. we use failpoint to block the dispatcher write ddl to downstream once.
# 4. then we do merge and split to change the dispatcher id.
# 5. we restart the cdc server to disable the failpoint.
# 6. we check the data consistency between the upstream and downstream.

import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        cdc_pid_1 = ""
        table_id = ""

        def prepare(*args):
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/scheduler/StopBalanceScheduler=return(true)"
            )
            case.server("--logsuffix", "0", "--addr", "127.0.0.1:8300")
            case.sql_file("data/pre.sql")
            case.sql_file("data/pre.sql", "DOWN")
            case.compare("conf/diff_config.toml", "20")
            # make node0 to be maintainer
            time.sleep(10)
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/dispatcher/BlockOrWaitBeforeWrite=pause"
            )
            case.server("--logsuffix", "1", "--addr", "127.0.0.1:8301")
            topic_name = f"ticdc-ddl-split-table-with-merge-and-split-{random.randrange(32768)}"
            match str(case.sink):
                case "kafka":
                    sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760"
                case "storage":
                    sink_uri = (
                        f"file://{case.work}/storage_test/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                    )
                case "pulsar":
                    case.call("run_pulsar_cluster", case.work, "normal")
                    sink_uri = f"pulsar://127.0.0.1:6650/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                case _:
                    sink_uri = "mysql://root:@127.0.0.1:3306/"
            case.call(
                "do_retry",
                "5",
                "3",
                "cdc_cli_changefeed",
                "create",
                f"--sink-uri={sink_uri}",
                "-c",
                "test",
                f"--config={str(case.directory) + '/conf/' + str(args[0]) + '.toml'}",
            )
            match str(case.sink):
                case "kafka":
                    case.call(
                        "run_kafka_consumer",
                        case.work,
                        f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760",
                        f"{case.directory}/conf/{args[0]}.toml",
                    )
                case "storage":
                    case.call("run_storage_consumer", case.work, sink_uri, f"{case.directory}/conf/{args[0]}.toml", "")
                case "pulsar":
                    case.call(
                        "run_pulsar_consumer",
                        "--upstream-uri",
                        sink_uri,
                        "--config",
                        f"{case.directory}/conf/{args[0]}.toml",
                    )

        def run_case():
            nonlocal cdc_pid_1, table_id
            prepare("changefeed")
            # move the table to node 2
            table_id = case.call("get_table_id", "test", "table_1", capture=True)
            case.call("move_split_table_with_retry", "127.0.0.1:8301", table_id, "test", "10", check=False)
            case.sql("ALTER TABLE test.table_1 ADD COLUMN new_col INT;")
            case.call(
                "run_sql_ignore_error",
                f"INSERT INTO test.table_1 (data) VALUES ('{int(time.time())}');",
                case.env["UP_TIDB_HOST"],
                case.env["UP_TIDB_PORT"],
                check=False,
            )
            time.sleep(10)
            ## merge and split make the dispatcher id changed
            # first merge 5 times to merge all dispatchers to one
            # then split
            case.call("merge_table_with_retry", table_id, "test", "10", check=False)
            time.sleep(10)
            case.call("merge_table_with_retry", table_id, "test", "10", check=False)
            time.sleep(10)
            case.call("merge_table_with_retry", table_id, "test", "10", check=False)
            time.sleep(10)
            case.call("merge_table_with_retry", table_id, "test", "10", check=False)
            time.sleep(10)
            case.call("merge_table_with_retry", table_id, "test", "10", check=False)
            time.sleep(10)
            case.call("split_table_with_retry", table_id, "test", "10", check=False)
            time.sleep(10)
            # restart node2 to disable failpoint
            cdc_pid_1 = case.call("get_cdc_pid", "127.0.0.1", "8301", capture=True)
            case.call("kill_cdc_pid", cdc_pid_1)
            time.sleep(5)
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.server("--logsuffix", "1-1", "--addr", "127.0.0.1:8301")
            time.sleep(20)
            case.compare("conf/diff_config.toml", "20")
            case.call("cleanup_process", case.binary)

        def main_with_consistent():
            nonlocal cdc_pid_1, table_id
            if case.sink != "mysql":
                return
            prepare("consistent_changefeed")
            # move the table to node 2
            table_id = case.call("get_table_id", "test", "table_1", capture=True)
            case.call("move_split_table_with_retry", "127.0.0.1:8301", table_id, "test", "10", "1", check=False)
            case.sql("ALTER TABLE test.table_1 ADD COLUMN new_col INT;")
            case.call(
                "run_sql_ignore_error",
                f"INSERT INTO test.table_1 (data) VALUES ('{int(time.time())}');",
                case.env["UP_TIDB_HOST"],
                case.env["UP_TIDB_PORT"],
                check=False,
            )
            time.sleep(10)
            ## merge and split make the dispatcher id changed
            # first merge 5 times to merge all dispatchers to one
            # then split
            case.call("merge_table_with_retry", table_id, "test", "10", "1", check=False)
            time.sleep(10)
            case.call("merge_table_with_retry", table_id, "test", "10", "1", check=False)
            time.sleep(10)
            case.call("merge_table_with_retry", table_id, "test", "10", "1", check=False)
            time.sleep(10)
            case.call("merge_table_with_retry", table_id, "test", "10", "1", check=False)
            time.sleep(10)
            case.call("merge_table_with_retry", table_id, "test", "10", "1", check=False)
            time.sleep(10)
            case.call("split_table_with_retry", table_id, "test", "10", "1", check=False)
            time.sleep(10)
            # restart node2 to disable failpoint
            cdc_pid_1 = case.call("get_cdc_pid", case.env["CDC_HOST"], "8301", capture=True)
            case.call("kill_cdc_pid", cdc_pid_1)
            time.sleep(5)
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.server("--logsuffix", "1-1", "--addr", "127.0.0.1:8301")
            time.sleep(10)
            if bool((int(random.randrange(32768)) % 2)):
                case.call("cleanup_process", case.binary)
                changefeed_id = "test"
                storage_path = f"file://{case.work}/redo"
                tmp_download_path = f"{case.work}/cdc_data/redo/{changefeed_id}"
                rts = case.pipeline(
                    [
                        (("cdc", "redo", "meta", f"--storage={storage_path}", f"--tmp-dir={tmp_download_path}"), {}),
                        (("grep", "-oE", "resolved-ts:[0-9]+"), {}),
                        (("awk", "-F:", "{print $2}"), {}),
                    ],
                    capture=True,
                )
                case.pipeline(
                    [
                        (
                            ("sed", f"s/<placeholder>/{rts}/g", f"{case.directory}/conf/consistent_diff_config.toml"),
                            {"output": (f"{case.work}/consistent_diff_config.toml", "wb")},
                        )
                    ]
                )
                case.call("cat", f"{case.work}/consistent_diff_config.toml")
                case.pipeline(
                    [
                        (
                            (
                                "cdc",
                                "redo",
                                "apply",
                                "--log-level",
                                "debug",
                                f"--tmp-dir={str(tmp_download_path) + '/apply'}",
                                f"--storage={storage_path}",
                                "--sink-uri=mysql://normal:123456@127.0.0.1:3306/",
                            ),
                            {"output": (f"{case.work}/cdc_redo.log", "wb")},
                        )
                    ]
                )
                case.compare(f"{case.work}/consistent_diff_config.toml", "100")
            else:
                case.compare("conf/diff_config.toml", "300")
                case.call("cleanup_process", case.binary)

        run_case()
        case.call("check_logs", case.work)
        case.success()
        case.call("stop_tidb_cluster")
        main_with_consistent()
        case.call("check_logs", case.work)
        print(f"[{time.strftime('%c')}] <<<<<< run consistent test case {case.name} success! >>>>>>", flush=True)


if __name__ == "__main__":
    main()
