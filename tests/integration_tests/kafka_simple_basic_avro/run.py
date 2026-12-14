import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        # use kafka-consumer with canal-json decoder to sync data from kafka to mysql

        if case.sink != "kafka":
            case.skip("unsupported configuration")
        # clean up environment
        case.reset_workdir()
        # start tidb cluster
        case.call("start_tidb_cluster", "--workdir", case.work)
        # upstream tidb cluster enable row level checksum
        case.sql("set global tidb_enable_row_level_checksum=true")
        case.server()
        topic_name = f"ticdc-simple-basic-avro-{random.randrange(32768)}"
        sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=simple&encoding-format=avro"
        case.call(
            "cdc_cli_changefeed",
            "create",
            f"--sink-uri={sink_uri}",
            f"--config={str(case.directory) + '/conf/changefeed.toml'}",
        )
        time.sleep(5)
        # wait for changefeed to start
        # determine the sink uri and run corresponding consumer
        # currently only kafka and pulsar are supported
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
        case.sql_file("data/data.sql")
        # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
        case.sql("CREATE TABLE test.finish_mark1 (a int primary key);")
        case.downstream_table("test.finish_mark1", "200")
        case.compare("conf/diff_config.toml")
        case.sql_file("data/data_gbk.sql")
        case.sql("CREATE TABLE test.finish_mark2 (a int primary key);")
        case.downstream_table("test.finish_mark2", "200")
        case.compare("conf/diff_config.toml")
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
