import json
import random
import time

from harness import Case
from kafka_client import available, consumer


def check_broadcast(topic, work):
    client = consumer(topic, "127.0.0.1:9092", f"ddl-check-{topic}", "earliest")
    seen = {}
    try:
        partitions = set(client.list_topics(topic, timeout=20).topics[topic].partitions)
        if len(partitions) != 4:
            raise AssertionError(f"expected 4 partitions, got {partitions}")
        deadline = time.monotonic() + 90
        while seen.keys() != partitions and time.monotonic() < deadline:
            for message in available(client.consume(128, timeout=1)):
                event = json.loads(message.value())
                if (event.get("isDdl") is True and event["database"] == "test"
                        and event["table"] == "finish_mark1"):
                    seen[message.partition()] = (event["sql"], event["_tidb"]["commitTs"])
        (work / "ddl_partitions.json").write_text(json.dumps(seen, sort_keys=True))
        if seen.keys() != partitions or len(set(seen.values())) != 1:
            raise AssertionError(f"finish_mark1 DDL missing or inconsistent across {partitions}: {seen}")
    finally:
        client.close()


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
            sink_uri = (f"kafka://127.0.0.1:9092/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                        "&partition-num=4&ddl-dispatch-rule=partition-all")
            # URI partition-all must override partition-zero in the file.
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
            check_broadcast(topic_name, case.work)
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
