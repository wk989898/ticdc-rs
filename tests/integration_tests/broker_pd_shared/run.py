"""The slowest PD member limits the resolved messages on a shared static topic."""
import json
from urllib.error import HTTPError

from harness import Case
from native_server import request
from sql import connect, rows


def exercise(case, protocol):
    fast, slow = ("fast", "slow") if protocol == "canal-json" else ("debfast", "debslow")
    feeds = "http://127.0.0.1:8300/api/v2/changefeeds"
    topic = f"shared-frontier-{protocol}"
    broker = ("pulsar://127.0.0.1:6650" if case.sink == "pulsar" else "kafka://127.0.0.1:9092")
    uri = f"{broker}/{topic}?protocol={protocol}&enable-tidb-extension=true"
    if case.sink == "kafka":
        uri += "&partition-num=1"

    def wait(name):
        target = int(case.timestamp())

        def caught_up():
            detail = request(f"{feeds}/{name}")
            assert detail["state"] != "failed", detail
            return detail["checkpoint_ts"] >= target

        case.wait_for(90, caught_up, interval=1)
        return target

    for name in (fast, slow):
        request(feeds, "POST", {"changefeed_id": name, "sink_uri": uri,
                                "replica_config": {"filter": {"rules": [f"{name}.*"]}}})
        wait(name)
    if case.sink == "pulsar":
        case.start_consumer(uri)
    for name in (fast, slow):
        case.sql(f"CREATE DATABASE {name}; CREATE TABLE {name}.events(id INT PRIMARY KEY); "
                 f"INSERT INTO {name}.events VALUES(1)")
        wait(name)
    paused = f"{feeds}/{slow}"
    request(paused + "/pause", "POST", {})
    case.wait_for(30, lambda: request(paused)["state"] == "stopped", interval=1)
    bound = request(paused)["checkpoint_ts"]
    case.sql(f"INSERT INTO {slow}.events VALUES(2); INSERT INTO {fast}.events VALUES(2)")
    advanced = wait(fast)
    assert advanced > bound
    try:
        request(paused + "/resume", "POST", {"overwrite_checkpoint_ts": advanced})
    except HTTPError as error:
        assert "shared broker topic" in error.read().decode(), error
    else:
        raise AssertionError("accepted a unilateral shared topic reset")
    case.call("cleanup_process", case.binary)
    case.server()
    assert request(paused)["checkpoint_ts"] == bound
    wait(fast)
    request(paused + "/resume", "POST", {})
    wait(slow)
    wait(fast)
    request(paused, "DELETE")
    case.wait_for(60, lambda: request(feeds)["total"] == 1, interval=1)
    target = wait(fast)
    case.sql(f"CREATE TABLE {fast}.done(id INT PRIMARY KEY); INSERT INTO {fast}.done VALUES(1)")
    wait(fast)
    if case.sink == "pulsar":
        case.downstream_table("fast.done", "120")
        with connect("127.0.0.1", 3306) as down:
            for name in (fast, slow):
                assert rows(down, f"SELECT id FROM {name}.events ORDER BY id") == ((1,), (2,))
    else:
        dump = case.work / f"{topic}.jsonl"
        case.pipeline([(("kafka_dump", "--topic", topic, "--timeout", "60s",
                         "--until-table", "done"), {"output": (dump, "wb")})])
        events, watermarks = [], []
        for line in dump.read_text().splitlines():
            msg = json.loads(line)
            watermark = None
            if protocol == "debezium":
                payload = msg.get("payload") or {}
                source = payload.get("source", {})
                if payload.get("op") == "m":
                    watermark = source["commit_ts"]
                elif payload.get("op") == "c" and source["table"] == "events":
                    events.append((source["db"], int(payload["after"]["id"])))
            elif msg["type"] == "TIDB_WATERMARK":
                watermark = msg["_tidb"]["watermarkTs"]
            elif msg["type"] == "INSERT" and msg["table"] == "events":
                events.append((msg["database"], int(msg["data"][0]["id"])))
            if watermark is not None:
                watermarks.append(watermark)
                if (slow, 2) not in events:
                    assert watermark <= bound, (bound, watermarks, events)
        assert events == [(fast, 1), (slow, 1), (fast, 2), (slow, 2)], events
        assert max(watermarks) >= target, (target, watermarks)
        print("PD shared topic boundary, last watermark and events", bound, max(watermarks), events)
    request(f"{feeds}/{fast}", "DELETE")
    case.wait_for(60, lambda: request(feeds)["total"] == 0, interval=1)


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    if case.sink == "pulsar":
        case.call("run_pulsar_cluster", case.work, "normal")
    case.env.pop("DOWNSTREAM", None)
    case.env.update(UPSTREAM="mysql://root@127.0.0.1:1", STATUS="http://127.0.0.1:1")
    case.server()
    exercise(case, "canal-json")
    if case.sink == "kafka":
        exercise(case, "debezium")
    case.finish()
