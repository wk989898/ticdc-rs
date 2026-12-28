"""Measure Kafka replication and verify every column after each update wave."""

import json
import time
import uuid

from harness import Case
from sql import connect, endpoint, rows

ROW_COUNT = 1500
BATCH = 100
COLUMNS = [f"c{i}" for i in range(24)]


def wait_for_rows(down, table, revision):
    deadline = time.monotonic() + 90
    while True:
        state = rows(down, f"SELECT COUNT(*), MIN(rev), MAX(rev) FROM {table}")[0]
        if state == (ROW_COUNT, revision, revision):
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(f"{table} revision {revision} stalled at {state}")
        time.sleep(0.1)


def measure(case, protocol):
    name = "codec_" + protocol.replace("-", "_")
    table = f"test.{name}"
    config = case.work / f"{name}.toml"
    config.write_text(f'[filter]\nrules = ["{table}"]\n')
    topic = f"codec-{uuid.uuid4().hex}"
    uri = f"kafka://127.0.0.1:9092/{topic}?protocol={protocol}&partition-num=1"
    if protocol == "canal-json":
        uri += "&enable-tidb-extension=true"
    case.call("cdc_cli_changefeed", "create", "-c", protocol, f"--sink-uri={uri}", f"--config={config}")
    time.sleep(5)
    case.spawn(
        (
            "cdc_kafka_consumer", "--upstream-uri", uri,
            "--downstream-uri=mysql://root@127.0.0.1:3306/?safe-mode=true&batch-dml-enable=false&enable-ddl-ts=false",
            f"--upstream-tidb-dsn=root@tcp({case.env['UP_TIDB_HOST']}:{case.env['UP_TIDB_PORT']})/?",
            f"--config={config}", "--log-file", f"{case.work}/cdc_kafka_consumer_{name}.log",
        ),
        {"stderr": -2},
    )
    columns = ", ".join(f"{c} VARCHAR(64)" for c in COLUMNS)
    case.sql(f"CREATE TABLE {table} (id BIGINT PRIMARY KEY, rev INT NOT NULL, {columns})")
    case.downstream_table(table, "120")
    with connect(*endpoint("UP")) as up, connect(*endpoint("DOWN")) as down, up.cursor() as writer:
        # Warm up replication with inserts, then time full before/after images.
        for revision in range(4):
            values = ", ".join(f"{c}=CONCAT('<{c}&payload-{revision}>', id)" for c in COLUMNS)
            start = time.monotonic()
            for first in range(0, ROW_COUNT, BATCH):
                if revision == 0:
                    data = ", ".join(f"({i}, 0)" for i in range(first, first + BATCH))
                    writer.execute(f"INSERT INTO {table} (id, rev) VALUES {data}")
                else:
                    writer.execute(f"UPDATE {table} SET rev={revision}, {values} "
                                   f"WHERE id >= {first} AND id < {first + BATCH}")
            written = time.monotonic()
            wait_for_rows(down, table, revision)
            elapsed = time.monotonic() - start
            query = f"SELECT * FROM {table} ORDER BY id"
            if rows(up, query) != rows(down, query):
                raise AssertionError(f"{table} revision {revision} differs downstream")
            if revision:
                print("codec_e2e " + json.dumps(dict(
                    protocol=protocol, revision=revision, rows=ROW_COUNT,
                    write_s=round(written - start, 4), total_s=round(elapsed, 4),
                    rows_per_s=round(ROW_COUNT / elapsed, 1),
                )), flush=True)
    case.call("cdc_cli_changefeed", "remove", "-c", protocol)


def main():
    with Case(__file__) as case:
        if case.sink != "kafka":
            case.skip("requires Kafka")
        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.server()
        for protocol in ("canal-json", "simple"):
            measure(case, protocol)
        case.finish()


if __name__ == "__main__":
    main()
