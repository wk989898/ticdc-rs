from harness import Case
from kafka_client import check_ddl_partitions


def main():
    with Case(__file__) as case:
        max_retries = "10"
        # use kafka-consumer with canal-json decoder to sync data from kafka to mysql

        if case.sink != "kafka":
            case.skip("unsupported configuration")
        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        topic_name = "dispatcher-test"
        case.server("--loglevel", "info")
        changefeed_id = "test"
        case.sql("DROP DATABASE if exists verify;")
        case.sql("CREATE DATABASE verify;")
        case.sql("CREATE TABLE verify.t (a int primary key, b int);")
        # record tso before we create tables to skip the system table DDLs
        start_ts = case.timestamp()
        sink_uri = (f"kafka://127.0.0.1:9092/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                    "&partition-num=4&ddl-dispatch-rule=partition-all")
        case.call(
            "cdc_cli_changefeed",
            "create",
            f"--start-ts={start_ts}",
            f"--sink-uri={sink_uri}",
            "-c",
            changefeed_id,
            f"--config={str(case.directory) + '/conf/changefeed.toml'}",
        )
        case.retry(
            int(max_retries),
            "check_changefeed_state",
            f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
            changefeed_id,
            "normal",
            "null",
            "",
        )
        case.sql("DROP DATABASE if exists dispatcher;")
        case.sql("CREATE DATABASE dispatcher;")
        case.sql("CREATE TABLE dispatcher.index (a int primary key, b int);")
        case.sql("CREATE TABLE dispatcher.columns (id int primary key, col1 int);")
        case.sql("INSERT INTO dispatcher.index values (1, 2);")
        case.sql("INSERT INTO dispatcher.columns values (1, 2);")
        case.retry(
            int(max_retries),
            "check_changefeed_state",
            f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
            changefeed_id,
            "failed",
            "ErrDispatcherFailed",
        )
        case.call(
            "cdc_cli_changefeed",
            "update",
            "-c",
            changefeed_id,
            f"--sink-uri={sink_uri}",
            f"--config={str(case.directory) + '/conf/new_changefeed.toml'}",
            "--no-confirm",
        )
        case.call("cdc_cli_changefeed", "resume", "-c", changefeed_id)
        case.retry(
            int(max_retries),
            "check_changefeed_state",
            f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
            changefeed_id,
            "normal",
            "null",
            "",
        )
        case.spawn(
            (
                "cdc_kafka_consumer",
                "--upstream-uri",
                sink_uri,
                "--downstream-uri=mysql://root@127.0.0.1:3306/?safe-mode=true&batch-dml-enable=false&enable-ddl-ts=false",
                f"--upstream-tidb-dsn=root@tcp({case.env['UP_TIDB_HOST']}:{case.env['UP_TIDB_PORT']})/?",
                f"--config={str(case.directory) + '/conf/new_changefeed.toml'}",
                "--log-file",
                f"{case.work}/cdc_kafka_consumer.log",
            ),
            {"stderr": -2},
        )
        case.sql("INSERT INTO dispatcher.index values (2, 3);")
        case.sql("INSERT INTO dispatcher.index values (3, 4);")
        case.sql("INSERT INTO dispatcher.index values (4, 5);")
        case.sql("UPDATE dispatcher.index set b = 5 where a = 1;")
        case.sql("UPDATE dispatcher.index set b = 6 where a = 2;")
        case.sql("DELETE FROM dispatcher.index where a = 3;")
        # make sure send rows into same partition
        case.sql("INSERT INTO dispatcher.columns values (2, 3);")
        case.sql("INSERT INTO dispatcher.columns values (4, 5);")
        case.sql("UPDATE dispatcher.columns set col1 = 3 where id = 1;")
        case.sql("UPDATE dispatcher.columns set CoL1 = 4 where ID = 2;")
        case.sql("DELETE FROM dispatcher.columns where Id = 4;")
        case.sql("CREATE TABLE test.finish_mark (a int primary key);")
        # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
        case.downstream_table("test.finish_mark", "200")
        check_ddl_partitions(topic_name, case.work, "finish_mark", count=4, broadcast=True)
        case.compare("conf/diff_config.toml")
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
