import time

from harness import Case


def main():
    with Case(__file__) as case:
        # use kafka-consumer with open-protocol decoder to sync data from kafka to mysql

        if case.sink != "kafka":
            case.skip("unsupported configuration")
        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        topic_name = "open-protocol-claim-check"
        # record tso before we create tables to skip the system table DDLs
        start_ts = case.timestamp()
        case.sql_file("data/data.sql")
        time.sleep(3)
        target_ts = case.timestamp()
        case.server()
        sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&max-message-bytes=800&kafka-version={case.env['KAFKA_VERSION']}"
        case.call(
            "cdc_cli_changefeed",
            "create",
            f"--start-ts={start_ts}",
            f"--target-ts={target_ts}",
            f"--sink-uri={sink_uri}",
            f"--config={str(case.directory) + '/conf/changefeed.toml'}",
        )
        case.spawn(
            (
                "cdc_kafka_consumer",
                "--upstream-uri",
                sink_uri,
                "--downstream-uri=mysql://root@127.0.0.1:3306/?safe-mode=true&batch-dml-enable=false&enable-ddl-ts=false",
                f"--upstream-tidb-dsn=root@tcp({case.env['UP_TIDB_HOST']}:{case.env['UP_TIDB_PORT']})/?",
                f"--config={str(case.directory) + '/conf/changefeed.toml'}",
                "--log-file",
                f"{case.work}/cdc_kafka_consumer.log",
            ),
            {"stderr": -2},
        )
        # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
        case.downstream_table("test.finish_mark", "200")
        case.compare("conf/diff_config.toml")
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
