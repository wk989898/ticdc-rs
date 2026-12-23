"""Read Simple JSON directly from Kafka to test the wire field, including omission."""

import json
import time

from harness import Case
from kafka_client import available, consumer
from sql import connect, endpoint, rows


def probe(case, mode):
    topic = f"simple-start-ts-{mode}"
    uri = f"kafka://127.0.0.1:9092/{topic}?protocol=simple&partition-num=1"
    options = []
    if mode == "uri":
        uri += "&simple-include-start-ts=true"
    elif mode == "toml":
        options = ["--config", case.directory / "conf/changefeed.toml"]
    case.call("cdc_cli_changefeed", "create", "-c", topic, f"--sink-uri={uri}", *options)
    case.retry(10, "check_changefeed_state", case.env["PD"], topic, "normal", "null", "")
    with connect(*endpoint("UP")) as db:
        rows(db, "CREATE DATABASE IF NOT EXISTS test")
        rows(db, "CREATE TABLE IF NOT EXISTS test.cdc_start_ts_probe "
                 "(id BIGINT PRIMARY KEY, expected_start_ts BIGINT UNSIGNED NOT NULL)")
        rows(db, "TRUNCATE TABLE test.cdc_start_ts_probe")
        db.begin()
        ts = int(rows(db, "SELECT @@tidb_current_ts")[0][0])
        rows(db, "INSERT INTO test.cdc_start_ts_probe VALUES (1,%s),(2,%s)", (ts, ts))
        db.commit()
    client = consumer(topic, "127.0.0.1:9092", topic, "earliest")
    seen = set()
    try:
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline and seen != {1, 2}:
            for msg in available(client.consume(20, timeout=1)):
                event = json.loads(msg.value())
                if event.get("table") != "cdc_start_ts_probe" or event.get("type") != "INSERT":
                    continue
                data = event["data"]
                if (int(data["expected_start_ts"]) != ts or
                        (mode == "off" and "startTs" in event) or
                        (mode != "off" and event.get("startTs") != ts)):
                    raise AssertionError(f"{mode}: expected transaction {ts}, got {event}")
                seen.add(int(data["id"]))
        if seen != {1, 2}:
            raise AssertionError(f"{mode}: expected two distinct inserts, saw {seen}")
    finally:
        client.close()
    case.call("cdc_cli_changefeed", "remove", "-c", topic)


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    case.server()
    for mode in ("off", "uri", "toml"):
        probe(case, mode)
    case.finish()
