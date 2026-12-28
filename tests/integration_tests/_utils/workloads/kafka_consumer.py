"""Replay Kafka CDC records into the fixture's downstream SQL endpoint."""

import argparse
import base64
from contextlib import ExitStack
from heapq import heappop, heappush
from itertools import count
import json
import logging
from pathlib import Path
from queue import Empty, Queue
import re
import signal
import subprocess
from threading import Event, Thread
import tomllib
from urllib.parse import parse_qs, unquote, urlsplit
import uuid

from kafka_client import available, consumer
from open_reconstruction import claims, connect_source, full_row
from sql import connect, rows
from sql_replay import Apply


def fallback_option(query, sink, name, default):
    return query.get(name, [sink.get(name, default)])[0]


def decoder_args(protocol, query, sink, opts, partition):
    codec = {"open-protocol": "open", "canal-json": "canal", "debezium": "debezium", "simple": "simple", "avro": "avro"}[protocol]
    args = ["cdc", f"decode-{codec}"]
    large = sink.get("kafka-config", {}).get("large-message-handle", {})
    compression = fallback_option(query, large, "large-message-handle-compression", "none")
    extension = str(fallback_option(query, sink, "enable-tidb-extension", False)).lower()
    if codec in {"open", "canal", "simple"}:
        args += ["--compression", compression]
    if codec in {"canal", "debezium", "avro"}:
        args += ["--extension", extension]
    if codec in {"canal", "simple"}:
        if claim := fallback_option(query, large, "claim-check-storage-uri", ""):
            raw = str(fallback_option(query, large, "claim-check-raw-value", False)).lower()
            args += ["--claim-storage", claim, "--claim-raw-value", raw]
        if opts.upstream_tidb_dsn:
            dsn = re.fullmatch(r"([^@]+)@tcp\(([^)]+)\)/.*", opts.upstream_tidb_dsn)
            if dsn is None:
                raise ValueError("invalid upstream TiDB DSN for snapshot reconstruction")
            args += ["--upstream", f"mysql://{dsn[1]}@{dsn[2]}/"]
    if codec == "simple":
        args += ["--encoding-format", fallback_option(query, sink, "encoding-format", "json")]
    if codec == "avro":
        registry = opts.schema_registry_uri or fallback_option(query, sink, "schema-registry", "")
        watermark = str(fallback_option(query, sink, "avro-enable-watermark", False)).lower()
        args += ["--schema-registry", registry, "--watermark", watermark, "--index", str(partition)]
    if codec == "debezium":
        args += ["--partition-index", str(partition), "--time-zone", opts.tz]
    return args


class DecoderProcesses:
    def __init__(self, events, stop):
        self.events = events
        self.stop = stop
        self.processes = {}

    def receive(self, partition, process):
        try:
            for line in process.stdout:
                self.events.put((partition, json.loads(line)))
            if not self.stop.is_set():
                self.events.put(RuntimeError(f"decoder on partition {partition} exited with {process.wait()}"))
        except Exception as error:
            self.events.put(error)

    def send(self, partition, command, key, value, *, preserve_nil=False):
        if partition not in self.processes:
            process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
            self.processes[partition] = process
            Thread(target=self.receive, args=(partition, process), daemon=True).start()
        process = self.processes[partition]
        message = {name: base64.b64encode(data).decode() if data is not None else (None if preserve_nil else "")
                   for name, data in (("key", key), ("value", value))}
        process.stdin.write(json.dumps(message).encode() + b"\n")

    def flush(self, partitions):
        for partition in partitions:
            self.processes[partition].stdin.flush()

    def close(self):
        for process in self.processes.values():
            if process.poll() is None:
                process.terminate()
        for process in self.processes.values():
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


def fetch(opts, location, topic, protocol, query, sink, event_queue, stop):
    decoders = DecoderProcesses(event_queue, stop)
    try:
        with ExitStack() as stack:
            client = consumer(topic, location.netloc, f"ticdc-rs-test-{uuid.uuid4().hex}", "earliest", query)
            stack.callback(client.close)
            settings = sink.get("kafka-config", {}).get("large-message-handle", {})
            claim_uri = fallback_option(query, settings, "claim-check-storage-uri", "") if protocol == "open-protocol" else ""
            active = set()
            while not stop.is_set():
                records = client.consume(num_messages=128, timeout=0.5)
                assigned = {(item.topic, item.partition) for item in client.assignment()}
                if assigned != active:
                    active = assigned
                    event_queue.put(active)
                touched = set()
                for record in available(records):
                    number = record.partition()
                    partition = record.topic(), number
                    key, value = record.key(), record.value()
                    packets = claims(key, value, claim_uri) if claim_uri else ((key, value),)
                    for actual_key, actual_value in packets:
                        decoders.send(partition, decoder_args(protocol, query, sink, opts, number),
                                      actual_key, actual_value, preserve_nil=protocol == "avro")
                    touched.add(partition)
                decoders.flush(touched)
    except Exception as error:
        event_queue.put(error)
    finally:
        decoders.close()


def replay(db, queue, stop, ordered, reconstruct=None):
    apply = Apply(db, reconstruct)
    partitions = set()
    watermarks = {}
    pending = []
    order = count()
    ddl = set()
    checkpoint = 0
    while not stop.is_set():
        try:
            item = queue.get(timeout=1)
        except Empty:
            continue
        if isinstance(item, Exception):
            raise item
        if isinstance(item, set):
            partitions = item
            continue
        partition, event = item
        if event["type"] == "resolved":
            watermarks[partition] = max(event["ts"], watermarks.get(partition, 0))
            frontier = min((watermarks.get(index, 0) for index in partitions), default=0)
            applied = 0
            while pending and pending[0][0] <= frontier:
                _ts, _rank, _position, entry = heappop(pending)
                apply.write(entry)
                applied += 1
            if applied:
                logging.info("applied %d events at resolved timestamp %d", applied, frontier)
            if frontier > checkpoint:
                checkpoint = frontier
                ddl = {key for key in ddl if key[0] > checkpoint}
                logging.info("consumer checkpoint %d across %d partitions", checkpoint, len(partitions))
            continue
        timestamp = event["commit_ts"]
        if event["type"] == "ddl":
            key = timestamp, event.get("schema"), event.get("table"), event["query"]
            if key in ddl or 0 < timestamp <= checkpoint:
                continue
            ddl.add(key)
        if ordered and timestamp:
            # A row at the DDL timestamp still uses the pre-DDL schema.
            # Match the Canal decoder's strict boundary for schema versions.
            heappush(pending, (timestamp, int(event["type"] == "ddl"), next(order), event))
            if len(pending) > 20_000:
                raise RuntimeError("received more than 20,000 events before a complete partition watermark")
        else:
            apply.write(event)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--upstream-uri", required=True)
    parser.add_argument("--downstream-uri", required=True)
    parser.add_argument("--upstream-tidb-dsn")
    parser.add_argument("--config", type=Path)
    parser.add_argument("--schema-registry-uri")
    parser.add_argument("--log-file", type=Path)
    parser.add_argument("--log-level", default="info")
    parser.add_argument("--tz", default="UTC")
    args = parser.parse_args()
    logging.basicConfig(filename=args.log_file, level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    location, target = urlsplit(args.upstream_uri), urlsplit(args.downstream_uri)
    query = parse_qs(location.query)
    sink = tomllib.loads(args.config.read_text()).get("sink", {}) if args.config else {}
    protocol = fallback_option(query, sink, "protocol", "open-protocol")
    ordered = protocol in {"open-protocol", "simple", "debezium"} or (
        protocol == "canal-json" and str(fallback_option(query, sink, "enable-tidb-extension", False)).lower() == "true") or (
        protocol == "avro" and str(fallback_option(query, sink, "avro-enable-watermark", False)).lower() == "true")
    events, stop = Queue(128), Event()
    signal.signal(signal.SIGTERM, lambda _signal, _frame: stop.set())
    reader = Thread(target=fetch, args=(args, location, unquote(location.path.lstrip("/")), protocol, query, sink, events, stop),
                    daemon=True)
    try:
        with ExitStack() as stack:
            db = stack.enter_context(connect(target.hostname, target.port or 3306, user=unquote(target.username or "root"),
                                             password=unquote(target.password or "")))
            reconstruct = None
            if protocol == "open-protocol" and args.upstream_tidb_dsn:
                source = stack.enter_context(connect_source(args.upstream_tidb_dsn))
                reconstruct = lambda event, textual: full_row(source, event, textual)
            rows(db, "SET SESSION time_zone='+00:00'")
            reader.start()
            replay(db, events, stop, ordered, reconstruct)
    except Exception:
        logging.exception("Kafka fixture consumer failed")
        raise
    finally:
        stop.set()


if __name__ == "__main__":
    main()
