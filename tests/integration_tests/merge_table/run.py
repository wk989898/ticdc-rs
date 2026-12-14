# this merge_table.sh is used to test the merge table feature
# it first split a table as multiple dispatchers, then try to use merge table
# to merge the dispatchers into one dispatcher

import random
import time

from harness import Case


def main():
    with Case(__file__) as case:

        def prepare():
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
            case.server("--logsuffix", "1", "--addr", "127.0.0.1:8301")
            topic_name = f"ticdc-merge-table-test-{random.randrange(32768)}"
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
                    sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
            case.call(
                "do_retry",
                "5",
                "3",
                "cdc_cli_changefeed",
                "create",
                f"--sink-uri={sink_uri}",
                "-c",
                "test",
                f"--config={str(case.directory) + '/conf/changefeed.toml'}",
            )
            match str(case.sink):
                case "kafka":
                    case.call(
                        "run_kafka_consumer",
                        case.work,
                        f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760",
                        f"{case.directory}/conf/changefeed.toml",
                    )
                case "storage":
                    case.call("run_storage_consumer", case.work, sink_uri, f"{case.directory}/conf/changefeed.toml", "")
                case "pulsar":
                    case.call(
                        "run_pulsar_consumer",
                        "--upstream-uri",
                        sink_uri,
                        "--config",
                        f"{case.directory}/conf/changefeed.toml",
                    )

        def main(*args):
            prepare()
            # move the table to node 2
            table_id = case.call("get_table_id", "test", "table_1", capture=True)
            time.sleep(10)
            ## merge dispatcher and write ddl and dml, loop 10 times
            for i in range(1, 11):
                case.call("merge_table_with_retry", table_id, "test", "10", check=False)
                time.sleep(10)
                case.sql(f"ALTER TABLE test.table_1 ADD COLUMN new_col_{i} INT;")
                case.call(
                    "run_sql_ignore_error",
                    f"INSERT INTO test.table_1 (data) VALUES ('{case.call('date', '+%s', capture=True)}');",
                    case.env["UP_TIDB_HOST"],
                    case.env["UP_TIDB_PORT"],
                    check=False,
                )
            time.sleep(10)
            case.compare("conf/diff_config.toml", "20")
            case.call("cleanup_process", case.binary)

        main()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
