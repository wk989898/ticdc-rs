#!/usr/bin/env python3
"""Verify the v2 redo representation of numeric and binary boundary values."""

import json
from pathlib import Path
import sys

from redo_wire import Float32, segment


def verify(archive):
    count = 0
    witnessed = set()
    for path in sorted(archive.glob("*.log")):
        for record in segment(path):
            count += 1
            if not (row := record.get("row")):
                continue
            for meta, column in zip(row["row"]["columns"], row["columns"], strict=True):
                if meta is None or column is None:
                    continue
                name, value = meta["name"], column["value"]
                if name == "f" and value is not None:
                    if not isinstance(value, Float32):
                        raise AssertionError("FLOAT column does not use the MessagePack float32 tag")
                    witnessed.add(name)
                elif name == "tm" and value == "-12:34:56.123456":
                    witnessed.add(name)
                elif name == "n" and value == "12345678901234567890123456789012345.123456789012345678901234567890":
                    witnessed.add(name)
                elif name == "j" and isinstance(value, str) and isinstance(json.loads(value).get("d"), float):
                    witnessed.add(name)
                elif name == "b" and column["value-is-empty-bytes"]:
                    witnessed.add(name)
    if missing := {"f", "tm", "n", "j", "b"} - witnessed:
        raise AssertionError(f"missing redo wire evidence for {sorted(missing)}")
    print(f"redo decoder verified {count} records: float32, exact decimal/time/JSON DOUBLE, empty bytes marker")


if __name__ == "__main__":
    verify(Path(sys.argv[1]))
