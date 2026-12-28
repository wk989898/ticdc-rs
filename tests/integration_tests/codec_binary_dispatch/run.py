"""Check raw byte routing, column selection and per-key order through Kafka."""

import json
import time
import uuid
from zlib import crc32

from harness import Case
from kafka_client import available, consumer
from sql import connect, endpoint

PARTITIONS = 4
ROWS = 256
TABLE = "codec_binary"


def token(i):
    return bytes([0, i, 255, 92])


def payload(i):
    return bytes(range(256)) + bytes([i])


def verify(topic, fence):
    client = consumer(topic, "127.0.0.1:9092", f"verify-{topic}", "earliest")
    steps = [0] * ROWS
    resolved = [0] * PARTITIONS
    seen = set()
    operations = ["INSERT", "UPDATE", "UPDATE", "DELETE"]
    try:
        deadline = time.monotonic() + 150
        while min(resolved) < fence and time.monotonic() < deadline:
            for message in available(client.consume(128, timeout=1)):
                event = json.loads(message.value())
                part = message.partition()
                if event["type"] == "TIDB_WATERMARK":
                    resolved[part] = event["_tidb"]["watermarkTs"]
                    continue
                if event["isDdl"] or event["table"] != TABLE:
                    continue
                data = event["data"][0]
                i = int(data["id"])
                if not 0 <= i < ROWS or steps[i] >= len(operations):
                    raise AssertionError(f"unexpected row {i}")
                step = steps[i]
                expected = (crc32(f"test{TABLE}".encode()) ^ crc32(b"token" + token(i))) % PARTITIONS
                if part != expected or event["type"] != operations[step]:
                    raise AssertionError(f"row {i} step {step} got {event['type']} in partition {part}")
                if resolved[part] >= event["_tidb"]["commitTs"]:
                    raise AssertionError(f"watermark overtook row {i} in partition {part}")
                image = payload(i) if step == 0 else payload(i)[::-1]
                if data != {"id": str(i), "token": token(i).decode("latin1"), "payload": image.decode("latin1")}:
                    raise AssertionError(f"row {i} step {step} binary projection differs")
                if event.get("old") and "hidden" in event["old"][0]:
                    raise AssertionError(f"row {i} leaked a filtered column")
                seen.add(part)
                steps[i] += 1
        if min(resolved) < fence or len(seen) != PARTITIONS or steps != [len(operations)] * ROWS:
            raise AssertionError(f"incomplete stream at {fence}, watermarks {resolved}, partitions {seen}, steps {steps}")
        print(f"verified {sum(steps)} events across {len(seen)} partitions", flush=True)
    finally:
        client.close()


with Case(__file__) as case:
    if case.sink != "kafka":
        case.skip("requires Kafka")
    case.reset_workdir()
    case.call("start_tidb_cluster", "--workdir", case.work)
    case.server()
    topic = f"binary-{uuid.uuid4().hex}"
    config = case.work / "binary.toml"
    config.write_text(f"""[sink]
dispatchers = [{{matcher = ["test.{TABLE}"], partition = "columns", columns = ["token"]}}]
column-selectors = [{{matcher = ["test.{TABLE}"], columns = ["*", "!hidden"]}}]
""")
    uri = (f"kafka://127.0.0.1:9092/{topic}?protocol=canal-json&enable-tidb-extension=true"
           f"&partition-num={PARTITIONS}&ddl-dispatch-rule=partition-all")
    case.call("cdc_cli_changefeed", "create", "-c", "binary", f"--start-ts={case.timestamp()}",
              f"--sink-uri={uri}", f"--config={config}")
    with connect(*endpoint("UP"), database="test") as up, up.cursor() as writer:
        writer.execute(f"CREATE TABLE {TABLE} (id INT PRIMARY KEY, token VARBINARY(8), payload BLOB, hidden INT)")
        writer.executemany(f"INSERT INTO {TABLE} VALUES (%s,%s,%s,0)",
                           [(i, token(i), payload(i)) for i in range(ROWS)])
        writer.execute(f"UPDATE {TABLE} SET payload=REVERSE(payload)")
        # This update changes only a filtered column. It must still be delivered.
        writer.execute(f"UPDATE {TABLE} SET hidden=1")
        writer.execute(f"DELETE FROM {TABLE}")
    verify(topic, int(case.timestamp()))
    case.finish()
