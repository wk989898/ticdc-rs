#!/usr/bin/env python3
"""Validate storage SchemaFile checksums against the file names."""

import json
from pathlib import Path
import sys
from zlib import crc32


COLUMN_FIELDS = ("ColumnId", "ColumnName", "ColumnType", "ColumnDefault", "ColumnPrecision", "ColumnScale",
                 "ColumnNullable", "ColumnIsPk", "ColumnElems")
ESCAPES = str.maketrans({character: f"\\u{ord(character):04x}" for character in "&<>\u2028\u2029"})


def check(path):
    schema = json.loads(path.read_text())
    columns = [{key: column[key] for key in COLUMN_FIELDS if key in column and column[key] is not None}
               for column in schema.get("TableColumns") or []]
    total = schema["TableColumnsTotal"]
    if len(columns) != total:
        raise AssertionError(f"invalid column count: {path}")
    normalized = {"Table": schema["Table"], "Schema": schema["Schema"], "Version": 0,
                  "TableColumns": sorted(columns, key=lambda column: column["ColumnName"]), "TableColumnsTotal": total}
    checksum = crc32(json.dumps(normalized, ensure_ascii=False, indent=4).translate(ESCAPES).encode())
    expected = int(path.stem.rsplit("_", 1)[-1])
    if checksum != expected:
        raise AssertionError(f"schema checksum mismatch for {path}: got {checksum}, want {expected}")
    return dict(path=str(path), schema=schema["Schema"], table=schema["Table"], version=schema["TableVersion"],
                columns=total, checksum=checksum)


if __name__ == "__main__":
    for name in sys.argv[1:]:
        print(json.dumps(check(Path(name))))
