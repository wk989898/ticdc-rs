import random
import time

from harness import Case


def check_sparse_checksums(case, topic):
    # Each SET GLOBAL takes effect in a new session. The UPDATE has a
    # checksummed after-image but an old value written without a checksum.
    case.sql("SET GLOBAL tidb_enable_row_level_checksum=false")
    case.sql("CREATE TABLE test.checksum_sparse (id INT PRIMARY KEY CLUSTERED, v INT); "
             "INSERT INTO test.checksum_sparse VALUES (1,10),(3,30),(5,50),(7,70),(9,90)")
    case.sql("SET GLOBAL tidb_enable_row_level_checksum=true")
    case.sql("BEGIN; DELETE FROM test.checksum_sparse WHERE id IN (1,3,7,9); "
             "INSERT INTO test.checksum_sparse VALUES (2,20),(4,40),(8,80); "
             "UPDATE test.checksum_sparse SET v=51 WHERE id=5; COMMIT")
    case.downstream_table("test.checksum_sparse", 200)
    case.compare("conf/diff_config.toml")
    # With one partition, a marker written after convergence bounds the dump.
    case.sql("CREATE TABLE test.checksum_sparse_done (id INT PRIMARY KEY); "
             "INSERT INTO test.checksum_sparse_done VALUES (1)")
    case.downstream_table("test.checksum_sparse_done", 200)
    dump = case.work / "checksum_sparse.json"
    case.pipeline([(("kafka_dump", "--topic", topic, "--until-table", "checksum_sparse_done"),
                    {"output": (dump, "wb")})])
    case.call("python3", "-B", case.directory / "check_checksum.py", dump)


def main():
    with Case(__file__) as case:
        # use kafka-consumer with the Simple decoder to sync data from kafka to mysql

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
        sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=simple&partition-num=1"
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
        sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=simple&partition-num=1"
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
        check_sparse_checksums(case, topic_name)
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
