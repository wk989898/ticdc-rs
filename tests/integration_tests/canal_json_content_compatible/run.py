import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        # test MQ sink only in this case

        if (case.sink != "kafka") and (case.sink != "pulsar"):
            case.skip("unsupported configuration")
        # clean up environment
        case.reset_workdir()
        # start tidb cluster
        case.call("start_tidb_cluster", "--workdir", case.work)
        topic_name = f"ticdc-canal-json-content-compatible-{random.randrange(32768)}"
        case.server()
        if case.sink == "kafka":
            sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=canal-json&enable-tidb-extension=true&content-compatible=true"
        if case.sink == "pulsar":
            case.call("run_pulsar_cluster", case.work, "normal")
            sink_uri = f"pulsar://127.0.0.1:6650/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
        case.call("cdc_cli_changefeed", "create", f"--sink-uri={sink_uri}")
        time.sleep(5)
        # wait for changefeed to start
        # determine the sink uri and run corresponding consumer
        # currently only kafka and pulsar are supported
        if case.sink == "kafka":
            case.call("run_kafka_consumer", case.work, sink_uri)
        if case.sink == "pulsar":
            case.call("run_pulsar_consumer", "--upstream-uri", sink_uri)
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
