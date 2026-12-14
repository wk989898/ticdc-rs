#!/usr/bin/env python3
"""Exercise signed and unsigned integer bounds on primary and unique keys."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import tomllib

from sql import connect


def work(source, table, column_type, constraint, initial, update):
    with connect(*source) as db, db.cursor() as cursor:
        cursor.execute(f"CREATE TABLE {table}(id {column_type} {constraint})")
        cursor.execute(f"INSERT INTO {table}(id) VALUES (%s)", (initial,))
        cursor.execute(f"UPDATE {table} SET id=%s WHERE id=%s", (update, initial))
        cursor.execute(f"INSERT INTO {table}(id) VALUES (%s)", (initial,))
        cursor.execute(f"DELETE FROM {table} WHERE id=%s", (update,))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args()
    config = tomllib.loads(args.config.read_text())["source-db"][0]
    source = tuple(config[key] for key in ("host", "port", "name", "user", "password"))
    futures = []
    with ThreadPoolExecutor(max_workers=16) as pool:
        for index, (name, bits) in enumerate((("BIGINT", 64), ("INT", 32), ("SMALLINT", 16), ("TINYINT", 8))):
            for signed in (False, True):
                limit = (1 << (bits - int(signed))) - 1
                update = -limit - 1 if signed and bits != 8 else limit - 1
                column = name + (" SIGNED" if signed else " UNSIGNED")
                for key_index, constraint in enumerate(("UNIQUE NOT NULL", "PRIMARY KEY")):
                    table = f"pk_or_uk_{2 * index + int(signed)}_{key_index}"
                    futures.append(pool.submit(work, source, table, column, constraint, limit, update))
        for future in futures:
            future.result()
    with connect(*source) as db, db.cursor() as cursor:
        cursor.execute("CREATE TABLE finish_mark(a INT PRIMARY KEY)")


if __name__ == "__main__":
    main()
