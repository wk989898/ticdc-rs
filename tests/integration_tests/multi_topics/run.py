import time

from harness import Case


def main():
    with Case(__file__) as case:

        if case.sink != "kafka":
            case.skip("unsupported configuration")
        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        default_topic_name = "multi_topics"
        # record tso before we create tables to skip the system table DDLs
        start_ts = case.timestamp()
        case.server()
        sink_uri = f"kafka://127.0.0.1:9092/{default_topic_name}?protocol=canal-json&enable-tidb-extension=true&kafka-version={case.env['KAFKA_VERSION']}"
        case.call(
            "cdc_cli_changefeed",
            "create",
            f"--start-ts={start_ts}",
            f"--sink-uri={sink_uri}",
            "--config",
            f"{case.directory}/conf/changefeed.toml",
        )
        case.sql_file("data/step1.sql")
        # NOTICE: we need to wait for the kafka topic to be created.
        time.sleep(120)
        for i in range(1, 3 + 1):
            case.call(
                "run_kafka_consumer",
                case.work,
                f"kafka://127.0.0.1:9092/test_table{i}?protocol=canal-json&version={case.env['KAFKA_VERSION']}&enable-tidb-extension=true",
                f"{case.directory}/conf/changefeed.toml",
                "",
                i,
            )
        case.call(
            "run_kafka_consumer",
            case.work,
            "kafka://127.0.0.1:9092/workload?protocol=canal-json&enable-tidb-extension=true",
            f"{case.directory}/conf/changefeed.toml",
        )
        # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
        for i in range(1, 3 + 1):
            case.downstream_table(f"test.table{i}", "60")
        case.compare("conf/diff_config.toml", "30")
        case.sql("rename table test.table1 to test.table10, test.table2 to test.table20")
        case.downstream_table("test.table10", "60")
        case.downstream_table("test.table20", "60")
        case.compare("conf/diff_config.toml", "30")
        case.sql_file("data/step2.sql")
        time.sleep(30)
        case.call(
            "run_kafka_consumer",
            case.work,
            f"kafka://127.0.0.1:9092/test_table10?protocol=canal-json&version={case.env['KAFKA_VERSION']}&enable-tidb-extension=true",
            f"{case.directory}/conf/changefeed.toml",
            "",
            "10",
        )
        case.call(
            "run_kafka_consumer",
            case.work,
            f"kafka://127.0.0.1:9092/test_table20?protocol=canal-json&version={case.env['KAFKA_VERSION']}&enable-tidb-extension=true",
            f"{case.directory}/conf/changefeed.toml",
            "",
            "20",
        )
        case.call(
            "run_kafka_consumer",
            case.work,
            f"kafka://127.0.0.1:9092/test_finish?protocol=canal-json&version={case.env['KAFKA_VERSION']}&enable-tidb-extension=true",
            f"{case.directory}/conf/changefeed.toml",
            "",
            "finish",
        )
        case.downstream_table("test.finish", "60")
        case.compare("conf/diff_config.toml", "30")
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
