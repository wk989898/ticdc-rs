"""Resolve Open Protocol claim references and partial rows for live fixture replay."""

import base64
import json
from pathlib import Path
import re
import struct
from urllib.parse import unquote, urlsplit

from sql import connect
from sql_replay import scalar
from sync_diff import quoted


def frames(blob, offset=0):
    while offset < len(blob):
        size, = struct.unpack_from(">Q", blob, offset)
        offset += 8
        end = offset + size
        if end > len(blob):
            raise ValueError("incomplete Open Protocol frame")
        yield blob[offset:end]
        offset = end


def frame(payload):
    return struct.pack(">Q", len(payload)) + payload


def claims(key, value, storage_uri):
    """Restore saved, compressed records without changing their partition or TSO."""
    uri = urlsplit(storage_uri)
    if uri.scheme != "file" or uri.netloc:
        raise ValueError("the Open Protocol claim fixture requires local file storage")
    root = Path(unquote(uri.path)).resolve()
    if key[:8] != struct.pack(">Q", 1):
        raise ValueError("invalid Open Protocol key version")
    for raw_key, raw_value in zip(frames(key, 8), frames(value), strict=True):
        location = json.loads(raw_key).get("ccl")
        if location:
            filename = Path(urlsplit(location).path).name
            if not re.fullmatch(r"[0-9a-fA-F-]{36}\.json", filename):
                raise ValueError(f"invalid Open Protocol claim file: {filename}")
            path = (root / filename).resolve(strict=True)
            if path.parent != root:
                raise ValueError("Open Protocol claim file escaped the storage root")
            with path.open("rb") as stream:
                payload = stream.read((64 << 20) + 1)
            if len(payload) > 64 << 20:
                raise ValueError("Open Protocol claim file exceeds 64 MiB")
            envelope = json.loads(payload)
            yield base64.b64decode(envelope["key"], validate=True), base64.b64decode(envelope["value"], validate=True)
        else:
            yield key[:8] + frame(raw_key), frame(raw_value)


def connect_source(dsn):
    matched = re.fullmatch(r"([^@]+)@tcp\(([^)]+)\)/.*", dsn)
    if not matched:
        raise ValueError("invalid upstream TiDB snapshot DSN")
    user, _, password = matched[1].partition(":")
    host, separator, port = matched[2].rpartition(":")
    if not separator:
        raise ValueError("upstream TiDB snapshot DSN needs a port")
    db = connect(host, port, user=user, password=password)
    with db.cursor() as cursor:
        cursor.execute("SET SESSION time_zone='+00:00'")
    return db


def full_row(db, event, textual):
    """Read only the affected row at the TSO carried by the CDC message."""
    handles = [column for column in event["columns"] if column["handle_key"]]
    if not handles:
        raise ValueError("partial Open Protocol event has no handle key")
    table = f"{quoted(event['schema'])}.{quoted(event['table'])}"
    predicate = " AND ".join(f"{quoted(column['name'])} <=> %s" for column in handles)
    values = tuple(scalar(column, textual(column["name"])) for column in handles)
    with db.cursor() as cursor:
        cursor.execute("SET SESSION tidb_snapshot=%s", (str(event["commit_ts"]),))
        try:
            cursor.execute(f"SELECT * FROM {table} WHERE {predicate} LIMIT 2", values)
            found = cursor.fetchall()
            if len(found) != 1:
                raise AssertionError(f"expected one upstream row for {table} at {event['commit_ts']}, found {len(found)}")
            keys = {column["name"] for column in handles}
            result = [{"name": field[0], "handle_key": field[0] in keys,
                       "value": {"kind": "sql", "value": value}}
                      for field, value in zip(cursor.description, found[0], strict=True)]
        finally:
            cursor.execute("SET SESSION tidb_snapshot=''")
    return result
