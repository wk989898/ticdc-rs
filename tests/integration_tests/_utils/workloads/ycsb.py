#!/usr/bin/env python3
"""Run the SQL load and mixed read/update/insert workloads used by the fixture suite."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import random
import string
import time

from sql import connect, identifier


ALPHABET = (string.ascii_letters + string.digits + "_-").encode("ascii")
TRANSLATION = bytes(ALPHABET[index % len(ALPHABET)] for index in range(256))


def read_properties(path, overrides):
    properties = {}
    lines = path.read_text().splitlines() + overrides
    for line in lines:
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        key, separator, value = line.partition("=")
        if not separator:
            raise ValueError(f"malformed workload property: {line!r}")
        properties[key.strip()] = value.strip()
    return properties


def key(record):
    # FNV-1a on the little-endian record number keeps consecutive rows dispersed.
    hashed = 0xCBF29CE484222325
    for byte in record.to_bytes(8, "little"):
        hashed = ((hashed ^ byte) * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    signed = hashed - (1 << 64) if hashed >= 1 << 63 else hashed
    return f"user{abs(signed)}"


def distribute(total, workers):
    base, extra = divmod(total, workers)
    for number in range(workers):
        start = number * base + min(number, extra)
        yield range(start, start + base + (number < extra))


def execute(mode, properties):
    records = int(properties["recordcount"])
    operations = int(properties.get("operationcount", "0"))
    workers = int(properties.get("threadcount", "1"))
    fields = int(properties.get("fieldcount", "10"))
    length = int(properties.get("fieldlength", "100"))
    start = int(properties.get("insertstart", "0"))
    if min(records, workers, fields, length) < 1 or start < 0 or operations < 0:
        raise ValueError("invalid workload size")
    if properties.get("requestdistribution", "uniform") != "uniform":
        raise ValueError("unsupported request distribution")
    if properties.get("fieldlengthdistribution", "constant") != "constant":
        raise ValueError("unsupported field length distribution")
    table = identifier(properties.get("table", "usertable"))
    names = [identifier(f"FIELD{index}") for index in range(fields)]
    columns = ",".join(f"{name} VARCHAR({length})" for name in names)
    markers = ",".join(["%s"] * (fields + 1))
    insert = f"REPLACE INTO {table} (`YCSB_KEY`,{','.join(names)}) VALUES ({markers})"
    connection = (properties.get("mysql.host", "127.0.0.1"), properties.get("mysql.port", "4000"),
                  properties["mysql.db"], properties.get("mysql.user", "root"),
                  properties.get("mysql.passwd", ""))
    read = float(properties.get("readproportion", "0"))
    update = float(properties.get("updateproportion", "0"))
    create = float(properties.get("insertproportion", "0"))
    target = int(properties.get("target", "0")) if mode == "run" else 0
    if mode == "load":
        with connect(*connection) as db, db.cursor() as cursor:
            cursor.execute(f"CREATE TABLE IF NOT EXISTS {table} (YCSB_KEY VARCHAR(64) PRIMARY KEY,{columns})")
    elif (abs(read + update + create - 1) > 1e-9 or min(read, update, create, target) < 0
          or float(properties.get("scanproportion", "0")) != 0):
        raise ValueError("unsupported operation mix")

    beginning = time.monotonic()
    timeout = int(properties.get("maxexecutiontime", "0")) if mode == "run" else 0

    def work(indices):
        rng = random.Random()
        counts = Counter()

        def value():
            return rng.randbytes(length).translate(TRANSLATION).decode("ascii")

        with connect(*connection) as db, db.cursor() as cursor:
            for offset, index in enumerate(indices):
                if target:
                    time.sleep(max(0, beginning + offset * workers / target - time.monotonic()))
                if timeout and time.monotonic() - beginning >= timeout:
                    raise TimeoutError("workload did not complete its configured operation count")
                if mode == "load":
                    cursor.execute(insert, (key(start + index), *(value() for _ in names)))
                    counts["INSERT"] += 1
                else:
                    record = key(start + rng.randrange(records))
                    column = rng.choice(names)
                    choice = rng.random()
                    if choice < read:
                        selected = "*" if properties.get("readallfields", "true") == "true" else column
                        cursor.execute(f"SELECT {selected} FROM {table} WHERE YCSB_KEY=%s", (record,))
                        if cursor.fetchone() is None:
                            raise RuntimeError(f"fixture row missing: {record}")
                        counts["READ"] += 1
                    elif choice < read + update:
                        cursor.execute(f"UPDATE {table} SET {column}=%s WHERE YCSB_KEY=%s", (value(), record))
                        counts["UPDATE"] += 1
                    else:
                        # Work partitions have disjoint indices beyond the initial key range.
                        cursor.execute(insert, (key(start + records + index), *(value() for _ in names)))
                        counts["INSERT"] += 1
        return counts

    counts = Counter()
    total = records if mode == "load" else operations
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for result in pool.map(work, distribute(total, workers)):
            counts.update(result)
    if sum(counts.values()) != total:
        raise RuntimeError(f"expected {total} successful operations, got {sum(counts.values())}")
    if mode == "run" and create and update and not (counts["INSERT"] and counts["UPDATE"]):
        raise RuntimeError(f"expected both inserts and updates, got {counts}")
    for operation, count in sorted(counts.items()):
        print(f"{operation} - Takes(s): {time.monotonic() - beginning:.3f}, Count: {count}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("load", "run"))
    parser.add_argument("-P", type=Path, required=True)
    parser.add_argument("-p", action="append", default=[])
    opts = parser.parse_args()
    execute(opts.action, read_properties(opts.P, opts.p))


if __name__ == "__main__":
    main()
