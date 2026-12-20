# This test is aimed to test the ddl execution for split tables when the table is sometimes merging, sometimes splitting.
# 1. Start two ticdc-rs servers, and create a table with some data and multiple regions.
# 2. we enable the split table param, and start a changefeed.
# 2. one thread we execute ddl randomly(including add column, drop column, rename table, add index, drop index)
# 3. one thread we execute dmls, and insert data to these table.
# 4. one thread we randomly merge table and then split table.
# finally, we check the data consistency between the upstream and downstream.

import mixed_dml
import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        merge_and_split_table_pid = ""
        normal_table_ddl_pid = ""
        i = ""
        pids = ""
        table_id = ""
        table_name = ""
        table_num = ""

        def prepare(*args):
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            # record tso before we create tables to skip the system table DDLs
            start_ts = case.timestamp()
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/scheduler/StopBalanceScheduler=return(true)"
            )
            case.server("--logsuffix", "0", "--addr", "127.0.0.1:8300")
            case.server("--logsuffix", "1", "--addr", "127.0.0.1:8301")
            case.sql_file("data/pre.sql")
            topic_name = f"ticdc-ddl-split-table-with-random-merge-and-split-{random.randrange(32768)}"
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
                f"--start-ts={start_ts}",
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

        def execute_ddls():
            nonlocal table_name, table_num
            while 0 == 0:
                table_num = (int(random.randrange(32768)) % 5) + 1
                table_name = f"table_{table_num}"
                match str((int(random.randrange(32768)) % 3)):
                    case "0":
                        print(f"DDL: Adding index and dropping index in {table_name}...", flush=True)
                        case.sql(f"CREATE INDEX idx_data ON test.{table_name} (data);")
                        time.sleep(0.5)
                        case.sql(f"DROP INDEX idx_data ON test.{table_name};")
                    case "1":
                        print(f"DDL: Renaming {table_name}...", flush=True)
                        new_table_name = f"table_{int(table_num) + 100}"
                        case.sql(f"RENAME TABLE test.{table_name} TO test.{new_table_name};")
                        time.sleep(0.5)
                        case.sql(f"RENAME TABLE test.{new_table_name} TO test.{table_name};")
                    case "2":
                        print(f"DDL: Adding column to {table_name}...", flush=True)
                        case.sql(f"ALTER TABLE test.{table_name} ADD COLUMN new_col INT;")
                        time.sleep(0.5)
                        case.sql(f"ALTER TABLE test.{table_name} DROP COLUMN new_col;")
                    case "3":
                        print(f"DDL: Truncating {table_name}...", flush=True)
                        case.sql(f"TRUNCATE TABLE test.{table_name};")
                time.sleep(1)

        def execute_dml(*args):
            nonlocal table_name
            table_name = f"table_{args[0]}"
            mixed_dml.execute(case, table_name, case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"])

        def merge_and_split_table():
            nonlocal table_id, table_name, table_num
            while 0 == 0:
                table_num = (int(random.randrange(32768)) % 5) + 1
                table_name = f"table_{table_num}"
                # move table to a random node
                table_id = case.call("get_table_id", "test", table_name, capture=True)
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

        def merge_and_split_table_consistent():
            nonlocal table_id, table_name, table_num
            while 0 == 0:
                table_num = (int(random.randrange(32768)) % 5) + 1
                table_name = f"table_{table_num}"
                # move table to a random node
                table_id = case.call("get_table_id", "test", table_name, capture=True)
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

        def run_case():
            nonlocal merge_and_split_table_pid, normal_table_ddl_pid, i, pids
            prepare("changefeed")
            last_process = case.background(execute_ddls)
            normal_table_ddl_pid = last_process.pid
            pids = []
            for i in range(1, 6):
                last_process = case.background(execute_dml, i)
                pids += [last_process.pid]
            last_process = case.background(merge_and_split_table)
            merge_and_split_table_pid = last_process.pid
            time.sleep(500)
            case.call("kill", "-9", normal_table_ddl_pid, *pids, merge_and_split_table_pid)
            time.sleep(10)
            # Allow the consumer to drain the 500-second workload before the final diff.
            case.compare("conf/diff_config.toml", "300")
            case.call("cleanup_process", case.binary)

        def main_with_consistent():
            nonlocal merge_and_split_table_pid, normal_table_ddl_pid, i, pids
            if case.sink != "mysql":
                return
            prepare("consistent_changefeed")
            last_process = case.background(execute_ddls)
            normal_table_ddl_pid = last_process.pid
            pids = []
            for i in range(1, 6):
                last_process = case.background(execute_dml, i)
                pids += [last_process.pid]
            last_process = case.background(merge_and_split_table_consistent)
            merge_and_split_table_pid = last_process.pid
            time.sleep(500)
            case.call("kill", "-9", normal_table_ddl_pid, *pids, merge_and_split_table_pid)
            # to ensure row changed events have been replicated to ticdc-rs
            time.sleep(20)
            if bool((int(random.randrange(32768)) % 2)):
                # For rename table, modify column ddl, drop column, drop index and drop table ddl, the struct of table is wrong when appling snapshot.
                # see https://github.com/pingcap/tidb/issues/63464.
                # So we can't check sync_diff with snapshot.
                changefeed_id = "test"
                storage_path = f"file://{case.work}/redo"
                tmp_download_path = f"{case.work}/cdc_data/redo/{changefeed_id}"
                current_tso = case.timestamp()
                case.retry(
                    50, "check_redo_resolved_ts", changefeed_id, current_tso, storage_path, f"{tmp_download_path}/meta"
                )
                case.call("cleanup_process", case.binary)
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
                case.compare("conf/diff_config.toml", "100")
                case.call("cleanup_process", case.binary)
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
