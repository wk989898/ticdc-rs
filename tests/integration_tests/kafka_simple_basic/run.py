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
        # upstream TiDB disable the cluster index
        case.sql("set global tidb_enable_clustered_index=0;")
        # upstream tidb cluster enable row level checksum
        case.sql("set global tidb_enable_row_level_checksum=true")
        topic_name = f"ticdc-simple-basic-{random.randrange(32768)}"
        case.server()
        sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=simple"
        case.call(
            "cdc_cli_changefeed",
            "create",
            f"--sink-uri={sink_uri}",
            f"--config={str(case.directory) + '/conf/changefeed.toml'}",
            "-c",
            "simple-basic",
        )
        time.sleep(5)
        # wait for changefeed to start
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
        # pre execute some ddls
        case.sql_file("data/pre_ddl.sql")
        case.downstream_table("test.finish_mark_for_ddl", "200")
        # pause and resume changefeed makes sure changefeed sending bootstrap events
        # when it is resumed, so the data after pause can be decoded correctly
        topic_name = f"ticdc-simple-basic-{random.randrange(32768)}"
        sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=simple"
        case.call("cdc_cli_changefeed", "pause", "-c", "simple-basic")
        case.call(
            "cdc_cli_changefeed",
            "update",
            "-c",
            "simple-basic",
            f"--sink-uri={sink_uri}",
            f"--config={str(case.directory) + '/conf/changefeed.toml'}",
            "--no-confirm",
        )
        case.call("cdc_cli_changefeed", "resume", "-c", "simple-basic")
        case.spawn(
            (
                "cdc_kafka_consumer",
                "--upstream-uri",
                sink_uri,
                "--downstream-uri=mysql://root@127.0.0.1:3306/?safe-mode=true&batch-dml-enable=false&enable-ddl-ts=false",
                f"--upstream-tidb-dsn=root@tcp({case.env['UP_TIDB_HOST']}:{case.env['UP_TIDB_PORT']})/?",
                f"--config={str(case.directory) + '/conf/changefeed.toml'}",
                "--log-file",
                f"{case.work}/cdc_kafka_consumer_resume.log",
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
