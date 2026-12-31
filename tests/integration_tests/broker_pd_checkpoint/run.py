"""Native Kafka and Pulsar output and PD checkpoint recovery without a SQL registry."""
import json
from urllib.request import urlopen

from harness import Case
from native_server import request
from sql import connect, rows


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    if case.sink == "pulsar":
        case.call("run_pulsar_cluster", case.work, "normal")
    case.env.pop("DOWNSTREAM", None)
    case.env.update(UPSTREAM="mysql://root@127.0.0.1:1", STATUS="http://127.0.0.1:1")
    case.server()
    topic = "pd-checkpoint"
    uri = (f"kafka://127.0.0.1:9092/{topic}?protocol=debezium&enable-tidb-extension=true"
           "&partition-num=1")
    if case.sink == "pulsar":
        uri = f"pulsar://127.0.0.1:6650/{topic}?protocol=canal-json&enable-tidb-extension=true"
    config = case.work / "feed.toml"
    config.write_text('''performance-mode = "low-latency"
[filter]
rules = ["pd_broker.*"]
[[filter.event-filters]]
matcher = ["pd_broker.events"]
ignore-insert-value-expr = "MOD(ABS(id), 2) = 0 AND CHAR_LENGTH(LOWER(label)) = 8 AND label LIKE 'Item%'"
''')
    if case.sink == "kafka":
        with config.open("a") as stream:
            stream.write("[sink.debezium]\ninclude-start-ts = true\n")
    case.call("cdc_cli_changefeed", "create", "-c", topic, "--sink-uri", uri, "--config", config)

    if case.sink == "pulsar":
        case.start_consumer(uri)

    def wait_checkpoint():
        goal = int(case.timestamp())

        def caught_up():
            with urlopen(f"http://127.0.0.1:8300/api/v2/changefeeds/{topic}", timeout=10) as response:
                detail = json.load(response)
            assert detail["state"] != "failed", detail
            return detail["checkpoint_ts"] >= goal

        case.wait_for(90, caught_up, interval=1)

    case.sql("CREATE DATABASE pd_broker; CREATE TABLE pd_broker.events(id INT PRIMARY KEY, "
             "label VARCHAR(32) COLLATE utf8mb4_bin DEFAULT 'Item ABC'); "
             "INSERT INTO pd_broker.events(id) VALUES (1),(2)")
    wait_checkpoint()
    case.call("cleanup_process", case.binary)
    case.sql("INSERT INTO pd_broker.events(id) VALUES (3),(4)")
    case.server()
    wait_checkpoint()
    feed = f"http://127.0.0.1:8300/api/v2/changefeeds/{topic}"
    request(feed + "/pause", "POST", {})
    case.wait_for(30, lambda: request(feed)["state"] == "stopped", interval=1)
    case.sql("INSERT INTO pd_broker.events(id) VALUES (5),(6)")
    checkpoint = int(case.timestamp())
    case.sql("INSERT INTO pd_broker.events(id) VALUES (7),(8)")
    request(feed + "/resume", "POST", {"overwrite_checkpoint_ts": checkpoint})
    wait_checkpoint()
    case.sql("CREATE TABLE pd_broker.done(id INT PRIMARY KEY); INSERT INTO pd_broker.done VALUES (1)")
    wait_checkpoint()
    if case.sink == "pulsar":
        case.downstream_table("pd_broker.done", "120")
        with connect("127.0.0.1", 3306) as down:
            assert rows(down, "SELECT id FROM pd_broker.events ORDER BY id") == ((1,), (3,), (7,))
    else:
        dump = case.work / "records.jsonl"
        case.pipeline([(("kafka_dump", "--topic", topic, "--timeout", "60s",
                         "--until-table", "done"), {"output": (dump, "wb")})])
        delivered = []
        for line in dump.read_text().splitlines():
            message = json.loads(line)
            payload = message.get("payload") or {}
            source = payload.get("source", {})
            if source.get("table") == "events" and payload.get("op") == "c":
                assert 0 < source["start_ts"] < source["commit_ts"]
                delivered.append(payload["after"]["id"])
        assert delivered == [1, 3, 7], delivered
        with connect("127.0.0.1", 3306) as down:
            assert not rows(down, "SHOW DATABASES LIKE 'tidb_cdc'")
    case.finish()
