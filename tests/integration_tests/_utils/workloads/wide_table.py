#!/usr/bin/env python3
"""Exercise wide rows, large byte values and schema changes on upstream TiDB."""

import argparse
import json

from sql import connect


TABLE = "wide_table.wide_rows"
COLUMNS = tuple(f"c{index:03}" for index in range(1, 201))
PAYLOAD_COLUMNS = ("chunk_text", "large_binary", "json_data", "long_value")


def repeated(seed, length):
    return (seed * ((length + len(seed) - 1) // len(seed)))[:length]


def payload(tag, row, stage):
    doc = dict(row=row, stage=stage)
    if stage == "wide-update":
        doc["columns"] = len(COLUMNS)
    return (repeated(f"chunk-{tag}-{row}|", 16384), repeated(f"bin-{tag}-{row}", 16384),
            json.dumps(doc), repeated(f"long-{tag}-{row}|", 90000))


def write_row(cursor, row, tag, min_width):
    cursor.execute(f"INSERT INTO {TABLE} (id,{','.join(PAYLOAD_COLUMNS)}) VALUES (%s,%s,%s,CAST(%s AS JSON),%s)",
                   (row, *payload(tag, row, tag)))
    assignments = [f"{name}=%s" for name in (*COLUMNS, *PAYLOAD_COLUMNS)]
    assignments[-2] = "json_data=CAST(%s AS JSON)"
    values = [repeated(f"row-{row}-col-{name[1:]}-", 96) for name in COLUMNS]
    cursor.execute(f"UPDATE {TABLE} SET {','.join(assignments)} WHERE id=%s",
                   (*values, *payload("update", row, "wide-update"), row))
    size = "+".join(f"COALESCE(OCTET_LENGTH({name}),0)" for name in (*COLUMNS, *PAYLOAD_COLUMNS))
    cursor.execute(f"SELECT {size} FROM {TABLE} WHERE id=%s", (row,))
    width, = cursor.fetchone()
    if width < min_width:
        raise RuntimeError(f"row {row} width {width} bytes is smaller than expected {min_width} bytes")
    print(f"row {row} width {width} bytes", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-host", default="127.0.0.1")
    parser.add_argument("--source-port", type=int, default=4000)
    parser.add_argument("--source-user", default="root")
    parser.add_argument("--source-password", default="")
    parser.add_argument("--source-database", default="test")
    parser.add_argument("--min-row-width", type=int, default=80000)
    args = parser.parse_args()
    with connect(args.source_host, args.source_port, args.source_database,
                 args.source_user, args.source_password) as db, db.cursor() as cursor:
        cursor.execute("DROP DATABASE IF EXISTS wide_table")
        cursor.execute("CREATE DATABASE wide_table")
        definitions = ",".join(f"{name} VARCHAR(256) NOT NULL DEFAULT ''" for name in COLUMNS)
        cursor.execute(f"CREATE TABLE {TABLE} (id BIGINT PRIMARY KEY,{definitions},"
                       "chunk_text MEDIUMTEXT NOT NULL, large_binary MEDIUMBLOB NOT NULL,"
                       "json_data JSON,long_value MEDIUMBLOB NOT NULL)")
        for row in range(1, 5):
            write_row(cursor, row, "seed", args.min_row_width)
        write_row(cursor, 101, "late", args.min_row_width)
        cursor.execute(f"ALTER TABLE {TABLE} ADD COLUMN tail_marker VARCHAR(64) NOT NULL DEFAULT ''")
        cursor.execute(f"UPDATE {TABLE} SET tail_marker=CONCAT('tail-',id)")
        cursor.execute(f"UPDATE {TABLE} SET chunk_text=CONCAT(chunk_text,'-tail'),c120=CONCAT(c120,'-tail') WHERE id>=101")
        cursor.execute(f"UPDATE {TABLE} SET c050=CONCAT(c050,'-patched'),c150=CONCAT(c150,'-patched') WHERE MOD(id,2)=0")
        cursor.execute(f"DELETE FROM {TABLE} WHERE id=2")
        write_row(cursor, 5000, "replacement", args.min_row_width)
        cursor.execute("CREATE TABLE wide_table.finish_mark(id INT PRIMARY KEY)")
        cursor.execute("INSERT INTO wide_table.finish_mark VALUES (1)")


if __name__ == "__main__":
    main()
