import base64
from contextlib import closing
import json
import subprocess
import time

from harness import Case
from kafka_client import available, consumer
from kafka_selection import registry


def check_before_images(case, registry_url):
    # Snapshot all partitions after sync_diff. The final state alone cannot
    # distinguish a full before image from a delete containing just the key.
    messages = []
    with closing(consumer("ticdc-avro-test", "127.0.0.1:9092", "check-avro-before", "earliest")) as client:
        end = None
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            records = client.consume(num_messages=128, timeout=0.5)
            if end is None and client.assignment():
                end = {p.partition: client.get_watermark_offsets(p, timeout=5)[1] for p in client.assignment()}
            for record in available(records):
                if record.key() and record.value() and record.value()[0] == 0:
                    messages.append(json.dumps({"key": base64.b64encode(record.key()).decode(),
                                                "value": base64.b64encode(record.value()).decode()}))
            positions = {p.partition: p.offset for p in client.position(client.assignment())}
            if end and all(offset == 0 or positions.get(p, -1) >= offset for p, offset in end.items()):
                break
        else:
            raise TimeoutError("did not reach Avro topic offsets")

    result = subprocess.run(["cdc", "decode-avro", "--schema-registry", registry_url,
                             "--extension", "true", "--watermark", "true"],
                            input="\n".join(messages) + "\n", text=True, env=case.env,
                            check=True, timeout=60, stdout=subprocess.PIPE)
    rows = [row for row in map(json.loads, result.stdout.splitlines()) if row["table"] == "t2"]
    (case.work / "before-images.json").write_text(json.dumps(rows, indent=2))

    def image(columns):
        if columns is None:
            return None
        values = {c["name"]: c["value"]["value"] for c in columns}
        assert set(values) == {"id", "v", "note"}, columns
        return values["id"], values["v"], bytes(values["note"]).decode()

    events = {}
    for row in rows:
        checksum = row["checksum"]
        assert checksum and not checksum["corrupted"], row
        assert checksum["previous" if row["kind"] == "delete" else "current"], row
        event = (row["kind"], image(row["before"]), image(row["columns"]))
        previous = events.setdefault(row["commit_ts"], event)
        assert row["commit_ts"] > 0 and previous == event, row
    original = (1, 10, "before-delete")
    updated = (1, 11, "updated-before-delete")
    assert [events[ts] for ts in sorted(events)] == [
        ("insert", None, original), ("insert", None, (2, 20, "keep")),
        ("update", original, updated), ("delete", updated, None)
    ], events
    print("Verified Avro before images and checksums for two inserts, one update and one delete")


case = Case(__file__)
if case.sink == "kafka":
    with case:
        address = registry(case)
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.sql("SET GLOBAL tidb_enable_row_level_checksum=true")
        start = case.timestamp()
        case.server()
        uri = ("kafka://127.0.0.1:9092/ticdc-avro-test?protocol=avro&enable-tidb-extension=true"
               "&avro-enable-watermark=true&avro-decimal-handling-mode=string&avro-bigint-unsigned-handling-mode=string"
               "&avro-include-before-value=true")
        config = case.directory / "conf/changefeed.toml"
        case.call("cdc_cli_changefeed", "create", f"--start-ts={start}", f"--sink-uri={uri}",
                  f"--config={config}", f"--schema-registry={address}")
        case.start_consumer(uri, config=config, schema_registry=address)
        case.sql_file("data/data.sql")
        case.downstream_table("test.finish_mark", 200)
        case.compare("conf/diff_config.toml")
        check_before_images(case, address)
        case.finish()
