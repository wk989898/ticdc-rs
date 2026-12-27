"""Replay schema records and indexed data objects from a TiCDC sink."""

import argparse
import base64
from contextlib import closing
import csv
import json
import logging
import os
from pathlib import Path, PurePosixPath
import re
import signal
import subprocess
from tempfile import TemporaryDirectory
from threading import Event, Thread
import tomllib
from urllib.parse import parse_qs, quote, unquote, urlsplit
from urllib.request import urlopen

from checksum import selects
from sql import connect, rows
from sql_replay import Apply


SCHEMA = re.compile(r"schema_(\d+)_\d+\.json$")
INDEX = re.compile(r"(CDC_(?:[0-9a-f]{32}_)?)(\d+)\.(json|csv)$")


class Directory:
    def __init__(self, path):
        self.root = path.resolve()

    def keys(self):
        return {name.relative_to(self.root).as_posix() for name in self.root.rglob("*") if name.is_file()}

    def open(self, key):
        path = (self.root / key).resolve(strict=True)
        if not path.is_relative_to(self.root):
            raise ValueError(f"storage index escaped its workspace: {key}")
        return path.open("rb")


class Bucket:
    def __init__(self, uri, options):
        import boto3
        from botocore.config import Config

        self.bucket = uri.hostname
        self.prefix = unquote(uri.path).strip("/")
        if self.prefix:
            self.prefix += "/"
        self.client = boto3.client("s3", endpoint_url=options.get("endpoint"),
                                   region_name=options.get("region", "us-east-1"),
                                   aws_access_key_id=options.get("access-key"),
                                   aws_secret_access_key=options.get("secret-access-key"),
                                   config=Config(s3={"addressing_style": "path"}))

    def keys(self):
        return {item["Key"].removeprefix(self.prefix)
                for page in self.client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=self.prefix)
                for item in page.get("Contents", [])}

    def open(self, key):
        try:
            return closing(self.client.get_object(Bucket=self.bucket, Key=self.prefix + key)["Body"])
        except self.client.exceptions.NoSuchKey as error:
            raise FileNotFoundError(key) from error


def read(storage, key):
    with storage.open(key) as stream:
        data = stream.read(16 << 20 | 1)
    if len(data) > 16 << 20:
        raise ValueError(f"storage metadata file exceeds 16 MiB: {key}")
    return data


def entries(storage, keys, checkpoint, completed, progress, settings):
    scheduled = []
    for key in sorted(keys - completed):
        path = PurePosixPath(key)
        if match := SCHEMA.fullmatch(path.name):
            version = int(match[1])
            if version <= checkpoint:
                scheduled.append((version, 0, key, None))
        elif path.suffix == ".index" and path.name.startswith("CDC"):
            latest = read(storage, key).decode().strip()
            if not latest:
                continue
            directory = path.parent.parent
            if len(directory.parts) < 3 or not directory.parts[2].isdecimal():
                raise ValueError(f"invalid storage index path: {key}")
            version = int(directory.parts[2])
            if version > checkpoint:
                continue
            match = INDEX.fullmatch(latest)
            if not match:
                raise ValueError(f"invalid published file name: {latest}")
            written = progress.get(key, 0)
            for index in range(written + 1, int(match[2]) + 1):
                data = f"{directory}/{match[1]}{index:0{len(match[2])}}.{match[3]}"
                if data not in keys:
                    break
                scheduled.append((version, 1, data, (key, index)))

    def replay_order(entry):
        version, phase, key, _ = entry
        timestamp = 0
        is_csv = key.endswith(".csv")
        if phase and (not is_csv or settings.get("include_commit_ts")):
            # On a dispatcher move, each new writer starts its own file index.
            # UUIDs identify writers but do not order their batches.
            with storage.open(key) as stream:
                lines = stream.iter_lines() if hasattr(stream, "iter_lines") else stream
                if is_csv:
                    delimiter = settings.get("delimiter", ",")
                    quote = settings.get("quote", '"') or None
                    if len(delimiter) == 1 and (not quote or len(quote) == 1):
                        records = csv.reader((line.decode(errors="replace") for line in lines),
                                             delimiter=delimiter, quotechar=quote)
                        if settings.get("output_field_header"):
                            next(records, None)
                        timestamp = int(next(records)[3])
                else:
                    for line in lines:
                        if line.strip():
                            row = json.loads(line)
                            timestamp = (row.get("_tidb") or {}).get("commitTs") or row.get("es", 0)
                            break
        return version, phase, timestamp, key

    return sorted(scheduled, key=replay_order)


def csv_command(directory, storage_file, settings, selectors):
    schema, table, *_ = PurePosixPath(storage_file).parts
    host = os.environ.get("DOWN_TIDB_HOST", "127.0.0.1")
    port = os.environ.get("DOWN_TIDB_STATUS", "20080")
    with urlopen(f"http://{host}:{port}/schema/{quote(schema, safe='')}/{quote(table, safe='')}", timeout=10) as response:
        info = json.load(response)
    # The downstream DDL describes the complete table. CSV contains only
    # the selected columns, in their original order.
    for rule in selectors:
        if selects(f"{schema}.{table}", rule["matcher"]):
            info["cols"] = [col for col in info["cols"] if selects(col["name"]["O"], rule["columns"])]
            break
    metadata, options = directory / "table.json", directory / "csv.json"
    metadata.write_text(json.dumps(info))
    options.write_text(json.dumps(settings))
    return [os.environ.get("CDC_BINARY", "cdc"), "decode-csv", "--table-info", str(metadata), "--schema", schema, "--config", str(options)]


def decode(source, command, csv):
    errors = []
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as process:
        def feed():
            try:
                with process.stdin:
                    if csv:
                        while block := source.read(64 * 1024):
                            process.stdin.write(block)
                    else:
                        lines = source.iter_lines() if hasattr(source, "iter_lines") else source
                        for line in lines:
                            if line.strip():
                                data = base64.b64encode(line.rstrip(b"\r\n")).decode()
                                process.stdin.write(json.dumps({"value": data}).encode() + b"\n")
            except Exception as error:
                errors.append(error)
        writer = Thread(target=feed, daemon=True)
        writer.start()
        try:
            for line in process.stdout:
                yield json.loads(line)
        except BaseException:
            if process.poll() is None:
                process.kill()
            raise
        finally:
            writer.join(timeout=5)
        if process.wait() != 0:
            raise subprocess.CalledProcessError(process.returncode, command)
        if errors:
            raise errors[0]


def add_csv_keys(db, event, cache):
    name = event["schema"], event["table"]
    if name not in cache:
        grouped = {}
        for index, column, nullable in rows(db, "SELECT INDEX_NAME,COLUMN_NAME,NULLABLE FROM information_schema.statistics "
                                               "WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s AND NON_UNIQUE=0 "
                                               "ORDER BY INDEX_NAME,SEQ_IN_INDEX", name):
            grouped.setdefault(index, []).append((column, nullable))
        indexes = [keys for keys in grouped.values() if all(column and not nullable for column, nullable in keys)]
        best = grouped.get("PRIMARY") or next(iter(indexes), [])
        cache[name] = {column for column, _ in best}
    event["type"] = "row"
    for column in event["columns"]:
        column["handle_key"] = column["name"] in cache[name]


def replay(storage, db, options, sink, workspace, stop, interval):
    apply = Apply(db)
    completed, ddl = set(), set()
    progress, key_cache = {}, {}
    settings = {}
    raw = sink.get("cloud-storage-config", {}).get("output-raw-change-event", False)
    csv = sink.get("csv", {})
    settings["terminator"] = options.get("terminator", sink.get("terminator")) or "\r\n"
    for field in ("include_commit_ts", "output_old_value", "output_field_header"):
        key = field.replace("_", "-")
        if key in options or key in csv:
            settings[field] = str(options.get(key, csv.get(key))).lower() == "true"
    for field in ("quote", "delimiter", "null", "binary_encoding_method"):
        key = field.replace("_", "-")
        if key in options or key in csv:
            settings[field] = options.get(key, csv.get(key))
    extension = str(options.get("enable-tidb-extension", sink.get("enable-tidb-extension", False))).lower()
    canal = [os.environ.get("CDC_BINARY", "cdc"), "decode-canal", "--extension", extension]
    while not stop.is_set():
        # The sink publishes the checkpoint after its indexes and schema
        # files. A directory walk or paginated list is not a snapshot. Pin
        # the checkpoint first so a rename cannot overtake an older row
        # published in a directory the scanner already visited.
        try:
            checkpoint = int(json.loads(read(storage, "metadata"))["checkpoint-ts"])
        except FileNotFoundError:
            stop.wait(interval)
            continue
        keys = storage.keys()
        for version, phase, path, index in entries(storage, keys, checkpoint, completed, progress, settings):
            if phase == 0:
                value = json.loads(read(storage, path))
                key = (version, value["Query"])
                if value["Query"] and key not in ddl:
                    apply.ddl(value["Schema"], value["Query"])
                    ddl.add(key)
                    key_cache.clear()
                completed.add(path)
            else:
                csv = path.endswith(".csv")
                command = csv_command(workspace, path, settings, sink.get("column-selectors", [])) if csv else canal
                with storage.open(path) as stream:
                    for event in decode(stream, command, csv):
                        if csv:
                            add_csv_keys(db, event, key_cache)
                        if event["type"] == "row":
                            apply.write(event, raw_csv=csv and raw and not settings.get("output_old_value"))
                progress[index[0]] = index[1]
                logging.info("applied indexed object %s", path)
        logging.info("storage scan done checkpoint=%d", checkpoint)
        stop.wait(interval)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--upstream-uri", required=True)
    parser.add_argument("--downstream-uri", required=True)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--log-file", type=Path)
    parser.add_argument("--log-level", default="info")
    parser.add_argument("--tz", default="UTC")
    parser.add_argument("--file-index-width", type=int)
    parser.add_argument("--flush-interval", default="1s")
    args = parser.parse_args()
    interval = re.fullmatch(r"(\d+(?:\.\d+)?)(ms|s)", args.flush_interval)
    if interval is None or float(interval[1]) <= 0:
        parser.error("flush interval must be a positive duration in ms or s")
    seconds = float(interval[1]) / (1000 if interval[2] == "ms" else 1)
    logging.basicConfig(filename=args.log_file, level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    uri, target = urlsplit(args.upstream_uri), urlsplit(args.downstream_uri)
    options = {key: values[-1] for key, values in parse_qs(uri.query, keep_blank_values=True).items()}
    if uri.scheme == "file" and not uri.netloc:
        store = Directory(Path(unquote(uri.path)))
    elif uri.scheme == "s3":
        store = Bucket(uri, options)
    else:
        parser.error(f"unsupported storage test sink {uri.scheme!r}")
    sink = tomllib.loads(args.config.read_text()).get("sink", {}) if args.config else {}
    stop = Event()
    signal.signal(signal.SIGTERM, lambda _signal, _frame: stop.set())
    with (TemporaryDirectory(prefix="storage-decoder-") as workspace,
          connect(target.hostname, target.port or 3306, user=unquote(target.username or "root"),
                  password=unquote(target.password or "")) as db):
        rows(db, "SET SESSION time_zone='+00:00'")
        replay(store, db, options, sink, Path(workspace), stop, seconds)


if __name__ == "__main__":
    main()
