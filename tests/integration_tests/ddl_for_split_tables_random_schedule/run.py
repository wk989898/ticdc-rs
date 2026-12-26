# This test is aimed to test the schedule process for split tables and non-split tables with dml
# 1. Start three ticdc-rs servers, and create 5 split tables and 5 non-split tables.
# 2. we enable the split table param, and start a changefeed.
# 3. we execute dmls to these table.
# finally, we check the data consistency between the upstream and downstream, and final dispatchers count of these tables,
# to make sure the schedule process is correct.

import mixed_dml
import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        cdc_pid_1 = ""
        i = ""
        pids = ""

        def prepare(*args):
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            # record tso before we create tables to skip the system table DDLs
            start_ts = case.timestamp()
            case.server("--logsuffix", "0", "--addr", "127.0.0.1:8300")
            case.server("--logsuffix", "1", "--addr", "127.0.0.1:8301")
            case.server("--logsuffix", "2", "--addr", "127.0.0.1:8302")
            case.sql_file("data/pre.sql")
            topic_name = f"ticdc-ddl-split-table-with-random-schedule-{random.randrange(32768)}"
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

        def execute_dml(*args):
            table_name = f"table_{args[0]}"
            mixed_dml.execute(case, table_name, case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"])

        def run_case():
            nonlocal cdc_pid_1, i, pids
            prepare("changefeed")
            pids = []
            for i in range(1, 11):
                last_process = case.background(execute_dml, i)
                pids += [last_process.pid]
            time.sleep(200)
            case.call("kill", "-9", *pids)
            time.sleep(60)
            case.compare("conf/diff_config.toml", "100")
            case.call("query_dispatcher_count", "127.0.0.1:8300", "test", "36", "100", "le")
            # 6 * 5 + 5 + 1
            cdc_pid_1 = case.call("get_cdc_pid", "127.0.0.1", "8300", capture=True)
            if not cdc_pid_1:
                print("ERROR: cdc server 1 is not running", flush=True)
                raise SystemExit(1)
            case.call("kill_cdc_pid", cdc_pid_1)
            time.sleep(60)
            case.call("query_dispatcher_count", "127.0.0.1:8301", "test", "26", "100", "le")
            # 4 * 5 + 5 + 1
            case.call("cleanup_process", case.binary)

        def main_with_consistent():
            nonlocal cdc_pid_1, i, pids
            if case.sink != "mysql":
                return
            prepare("consistent_changefeed")
            pids = []
            for i in range(1, 11):
                last_process = case.background(execute_dml, i)
                pids += [last_process.pid]
            time.sleep(200)
            case.call("kill", "-9", *pids)
            time.sleep(60)
            case.compare("conf/diff_config.toml", "100")
            case.call("query_dispatcher_count", "127.0.0.1:8300", "test", "36", "100", "le", "1")
            # 6 * 5 + 5 + 1
            cdc_pid_1 = case.call("get_cdc_pid", "127.0.0.1", "8300", capture=True)
            if not cdc_pid_1:
                print("ERROR: cdc server 1 is not running", flush=True)
                raise SystemExit(1)
            case.call("kill_cdc_pid", cdc_pid_1)
            time.sleep(60)
            case.call("query_dispatcher_count", "127.0.0.1:8301", "test", "26", "100", "le", "1")
            # 4 * 5 + 5 + 1
            case.call("cleanup_process", case.binary)

        run_case()
        mixed_dml.check_capture_logs(case, (0, 1, 2))
        case.success()
        case.call("stop_tidb_cluster")
        main_with_consistent()
        mixed_dml.check_capture_logs(case, (0, 1, 2))
        print(f"[{time.strftime('%c')}] <<<<<< run consistent test case {case.name} success! >>>>>>", flush=True)


if __name__ == "__main__":
    main()
