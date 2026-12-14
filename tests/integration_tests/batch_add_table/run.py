import random

from harness import Case


def main():
    with Case(__file__) as case:
        sink_uri = ""
        topic_name = ""

        def run_with_fast_create_table():
            nonlocal sink_uri, topic_name
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.sql("set global tidb_enable_fast_create_table=on")
            case.server()
            topic_name = f"ticdc-batch-add-table-test-{random.randrange(32768)}"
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
                "cdc_cli_changefeed",
                "create",
                f"--sink-uri={sink_uri}",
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
            ## to generate batch create ddl. In changefeed.toml, we filter test.t_1
            for i in range(1, 100 + (1)):
                case.spawn(
                    (
                        "mysql",
                        "-h",
                        case.env["UP_TIDB_HOST"],
                        "-P",
                        case.env["UP_TIDB_PORT"],
                        "-u",
                        "root",
                        "-D",
                        "test",
                        "-e",
                        f"create table t_{i} (a int primary key , b int)",
                    ),
                    {},
                )
            for i in range(1, 100 + (1)):
                case.call("check_table_exists", f"test.t_{i}", case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"])
            for i in range(1, 100 + (1)):
                case.call(
                    "mysql",
                    "-h",
                    case.env["UP_TIDB_HOST"],
                    "-P",
                    case.env["UP_TIDB_PORT"],
                    "-u",
                    "root",
                    "-D",
                    "test",
                    "-e",
                    f"insert into t_{i} values(1,2)",
                )
            case.downstream_table("test.t_100")
            case.sql_file("data/prepare.sql")
            case.sql_file("data/test.sql")
            # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
            case.downstream_table("batch_add_table.finish_mark")
            # check the ddl of this table is skipped
            case.call("check_table_not_exists", "test.t_1", case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"])
            case.compare("conf/diff_config.toml", "300")
            case.call("cleanup_process", case.binary)

        def run_without_fast_create_table():
            nonlocal sink_uri, topic_name
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.sql("set global tidb_enable_fast_create_table=off")
            case.server()
            topic_name = f"ticdc-batch-add-table-test-{random.randrange(32768)}"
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
            case.call("cdc_cli_changefeed", "create", f"--sink-uri={sink_uri}")
            match str(case.sink):
                case "kafka":
                    case.call(
                        "run_kafka_consumer",
                        case.work,
                        f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760",
                    )
                case "storage":
                    case.call("run_storage_consumer", case.work, sink_uri, "", "")
                case "pulsar":
                    case.call("run_pulsar_consumer", "--upstream-uri", sink_uri)
            case.sql_file("data/prepare.sql")
            case.sql_file("data/test.sql")
            # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
            case.downstream_table("batch_add_table.finish_mark")
            case.compare("conf/diff_config.toml", "300")
            case.call("cleanup_process", case.binary)

        run_without_fast_create_table()
        case.call("stop_tidb_cluster")
        run_with_fast_create_table()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
