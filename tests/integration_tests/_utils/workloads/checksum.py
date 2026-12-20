#!/usr/bin/env python3
"""Compare the projected columns of all tables on both sides of a fixture."""

import argparse
from fnmatch import fnmatchcase
from pathlib import Path
import tomllib

from sql import connect, identifier


def selects(name, rules):
    selected = False
    for entry in rules:
        pattern = entry.removeprefix("!")
        if fnmatchcase(name.casefold(), pattern.casefold()):
            selected = not entry.startswith("!")
    return selected


def checksums(db, schemas, selectors):
    result = {}
    with db.cursor() as cursor:
        for schema in schemas:
            safe_schema = identifier(schema)
            cursor.execute("SELECT TABLE_NAME FROM information_schema.tables "
                           "WHERE TABLE_SCHEMA=%s AND TABLE_TYPE != 'VIEW' ORDER BY TABLE_NAME", (schema,))
            names = [row[0] for row in cursor.fetchall()]
            for name in names:
                table = f"{safe_schema}.{identifier(name)}"
                qualified = f"{schema}.{name}"
                rule = next((entry["columns"] for entry in selectors if selects(qualified, entry["matcher"])), ["*"])
                cursor.execute(f"SHOW COLUMNS FROM {table}")
                columns = []
                for column, kind, *_ in cursor.fetchall():
                    if not selects(column, rule):
                        continue
                    expression = identifier(column)
                    # CONCAT_WS can implicitly cast VECTOR(n) to a string of
                    # length n, truncating the value when evaluated by TiDB.
                    if kind.lower().partition("(")[0] == "vector":
                        expression = f"VEC_AS_TEXT({expression})"
                    columns.append(expression)
                if not columns:
                    raise AssertionError(f"no matching columns for {qualified}")
                cursor.execute(f"SELECT COUNT(*),BIT_XOR(CRC32(CONCAT_WS(',',{','.join(columns)}))) FROM {table}")
                result[qualified] = cursor.fetchone()
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for side in ("upstream", "downstream"):
        parser.add_argument(f"--{side}-host", required=True)
        parser.add_argument(f"--{side}-port", required=True, type=int)
    parser.add_argument("--databases", required=True)
    parser.add_argument("--config", type=Path, required=True)
    args = parser.parse_args()
    rules = tomllib.loads(args.config.read_text()).get("sink", {}).get("column-selectors", [])
    schemas = [schema.strip() for schema in args.databases.split(",")]
    with connect(args.upstream_host, args.upstream_port) as upstream, connect(args.downstream_host, args.downstream_port) as downstream:
        before = checksums(upstream, schemas, rules)
        after = checksums(downstream, schemas, rules)
    if not before or before != after:
        raise AssertionError(f"selected rows differ: upstream={before!r}, downstream={after!r}")
    print(f"compare checksum passed for {len(before)} tables", flush=True)


if __name__ == "__main__":
    main()
