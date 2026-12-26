import random
import time

from harness import Case
from kafka_client import check_ddl_partitions


def main():
    with Case(__file__) as case:
        # test MQ sink only in this case

        if (case.sink != "kafka") and (case.sink != "pulsar"):
            case.skip("unsupported configuration")
        # clean up environment
        case.reset_workdir()
        # start tidb cluster
        case.call("start_tidb_cluster", "--workdir", case.work)
        topic_name = f"ticdc-canal-json-basic-{random.randrange(32768)}"
        case.server()
        options = []
        if case.sink == "kafka":
            query = "protocol=canal-json&enable-tidb-extension=true"
            default_topic = f"{topic_name}-default"
            default_uri = f"kafka://127.0.0.1:9092/{default_topic}?{query}&partition-num=3"
            case.call("cdc_cli_changefeed", "create", "-c", "default-rule", f"--sink-uri={default_uri}")
            # URI partition-all must override partition-zero in the file.
            sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?{query}&partition-num=4&ddl-dispatch-rule=partition-all"
            options.append(f"--config={case.directory}/conf/changefeed.toml")
        if case.sink == "pulsar":
            case.call("run_pulsar_cluster", case.work, "normal")
            sink_uri = f"pulsar://127.0.0.1:6650/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
        case.call("cdc_cli_changefeed", "create", f"--sink-uri={sink_uri}", *options)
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
        if case.sink == "kafka":
            default = check_ddl_partitions(default_topic, case.work, "finish_mark1", count=3, broadcast=False)
            broadcast = check_ddl_partitions(topic_name, case.work, "finish_mark1", count=4, broadcast=True)
            if default != broadcast:
                raise AssertionError(f"DDL or commit timestamp differs between feeds: {default} != {broadcast}")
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
