"""Compare table structure and row multisets across two TiDB/MySQL endpoints."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from fnmatch import fnmatchcase
import hashlib
import json
from pathlib import Path
import re
import shutil
import time
import tomllib

from sql import connect


SYSTEM_SCHEMAS = {"information_schema", "inspection_schema", "metrics_schema", "mysql", "performance_schema", "sys"}
MASK = (1 << 256) - 1


def quoted(name):
    return "`" + name.replace("`", "``") + "`"


def rows(connection, query, args=None):
    with connection.cursor() as cursor:
        cursor.execute(query, args)
        return cursor.fetchall()


def database(config):
    db = connect(config["host"], config["port"], user=config["user"], password=config["password"])
    try:
        rows(db, "SET SESSION time_zone='+00:00'")
        if snapshot := config.get("snapshot"):
            rows(db, "SET SESSION tidb_snapshot=%s", (snapshot,))
    except Exception:
        db.close()
        raise
    return db


def tables(connection):
    return [(schema, table, kind) for schema, table, kind in rows(connection,
            "SELECT TABLE_SCHEMA,TABLE_NAME,TABLE_TYPE FROM information_schema.tables")
            if schema.casefold() not in SYSTEM_SCHEMAS and kind == "BASE TABLE"]


def matches(name, rules):
    rule_set = [rule for rule in rules if not rule.startswith("!")]
    excluded = [rule[1:] for rule in rules if rule.startswith("!")]
    return any(fnmatchcase(name, rule) for rule in rule_set) and not any(fnmatchcase(name, rule) for rule in excluded)


def routed_table(schema, table, rules):
    for rule in rules:
        if fnmatchcase(schema, rule["schema-pattern"]) and fnmatchcase(table, rule.get("table-pattern", "*")):
            return rule["target-schema"], rule.get("target-table", table)
    return schema, table


def column_type(kind):
    return re.sub(r"^(tinyint|smallint|mediumint|int|bigint)\(\d+\)", r"\1", kind, flags=re.IGNORECASE)


def structure(db, name, kind):
    columns = []
    for col, native_type, nullable, default, extra, expr, charset, collation, data_type in rows(db,
            "SELECT COLUMN_NAME,COLUMN_TYPE,IS_NULLABLE,COLUMN_DEFAULT,EXTRA,GENERATION_EXPRESSION,"
            "CHARACTER_SET_NAME,COLLATION_NAME,DATA_TYPE FROM information_schema.columns "
            "WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s ORDER BY ORDINAL_POSITION", name):
        if default is not None:
            default = str(default)
            if default.startswith("'") and default.endswith("'"):
                default = default[1:-1].replace("''", "'")
            if data_type in {"date", "datetime", "timestamp", "time"} and default.upper().startswith("CURRENT_TIMESTAMP"):
                default = default.lower().removesuffix("()")
        columns.append((col, column_type(native_type), nullable, default,
                        extra.casefold().replace("default_generated", "").strip(),
                        (expr or "").strip(), charset, collation, data_type))
    indexes = rows(db, "SELECT INDEX_NAME,NON_UNIQUE,SEQ_IN_INDEX,COLUMN_NAME,SUB_PART,INDEX_TYPE,COLLATION,NULLABLE "
                       "FROM information_schema.statistics WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s "
                       "ORDER BY INDEX_NAME,SEQ_IN_INDEX", name) if kind == "BASE TABLE" else ()
    return columns, indexes


def canonical(value, kind):
    if value is None:
        return b"\x00"
    if kind == "json":
        value = json.dumps(json.loads(value), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    if isinstance(value, Decimal):
        value = format(value, "f")
        if "." in value:
            value = value.rstrip("0").rstrip(".")
    if not isinstance(value, bytes):
        value = str(value).encode()
    return b"\x01" + len(value).to_bytes(8, "big") + value


def fingerprint(db, name, columns):
    from pymysql.cursors import SSCursor

    fields = ",".join(quoted(column[0]) for column in columns)
    path = ".".join(map(quoted, name))
    types = [column[-1] for column in columns]
    count = total = xor = 0
    with db.cursor(SSCursor) as cursor:
        cursor.execute(f"SELECT {fields} FROM {path}")
        for row in cursor:
            digest = hashlib.sha256()
            for value, kind in zip(row, types, strict=True):
                digest.update(canonical(value, kind))
            number = int.from_bytes(digest.digest(), "big")
            count += 1
            total = (total + number) & MASK
            xor ^= number
    return count, total, xor


def compare(source_config, target_config, filters, routes=(), *, struct_only=False, permit_empty=False):
    with database(source_config) as source, database(target_config) as target:
        wanted = {}
        for schema, table, kind in tables(source):
            routed = routed_table(schema, table, routes)
            if matches(".".join(routed), filters):
                if routed in wanted:
                    raise AssertionError(f"multiple source tables routed to {routed}")
                wanted[routed] = ((schema, table), kind)
        actual = {(schema, table): kind for schema, table, kind in tables(target)
                  if matches(f"{schema}.{table}", filters)}
        return compare_connections(source, target, wanted, actual, struct_only, permit_empty)


def compare_connections(source, target, wanted, actual, struct_only=False, permit_empty=False):
    missing = wanted.keys() - actual.keys()
    extra = actual.keys() - wanted.keys()
    if missing or extra or not permit_empty and not wanted:
        raise AssertionError(f"table inventory differs: missing={sorted(missing)!r}, extra={sorted(extra)!r}")
    # Each worker owns its connection for the duration of each streaming read.
    counts = {}
    with ThreadPoolExecutor(2) as pool:
        for target_name, (source_name, kind) in sorted(wanted.items()):
            if kind != actual[target_name]:
                raise AssertionError(f"table types differ for {target_name}")
            source_columns, source_indexes = structure(source, source_name, kind)
            target_columns, target_indexes = structure(target, target_name, kind)
            if source_columns != target_columns or source_indexes != target_indexes:
                raise AssertionError(f"structure differs for {target_name}: "
                                     f"source={(source_columns, source_indexes)}, target={(target_columns, target_indexes)}")
            if struct_only:
                counts[target_name] = None
            else:
                before = pool.submit(fingerprint, source, source_name, source_columns)
                after = pool.submit(fingerprint, target, target_name, target_columns)
                source_result, target_result = before.result(), after.result()
                if source_result != target_result:
                    raise AssertionError(f"row data differs for {target_name}: "
                                         f"source={source_result}, target={target_result}")
                counts[target_name] = source_result[0]
    return counts


def compare_config(config):
    task = config["task"]
    sources = config["data-sources"]
    source_name, = task["source-instances"]
    source = sources[source_name]
    routes = [config["routes"][name] for name in source.get("route-rules", [])]
    return compare(source, sources[task["target-instance"]], task["target-check-tables"], routes,
                   struct_only=config.get("check-struct-only", False))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("work", type=Path)
    parser.add_argument("config", type=Path)
    parser.add_argument("attempts", type=int, nargs="?", default=60)
    args = parser.parse_args()
    if args.attempts < 1:
        parser.error("attempts must be positive")
    from pymysql import MySQLError

    config = tomllib.loads(args.config.read_text())
    output = Path(config["task"]["output-dir"])
    output.mkdir(parents=True, exist_ok=True)
    with (args.work / "table-comparison.log").open("a") as diagnostic:
        for attempt in range(1, args.attempts + 1):
            try:
                counts = compare_config(config)
            except (AssertionError, MySQLError) as error:
                message = f"check diff failed, attempt {attempt}: {error}"
                diagnostic.write(message + "\n")
                diagnostic.flush()
                print(message, flush=True)
                if attempt == args.attempts:
                    (output / "sync_diff.log").write_text(message + "\n")
                    raise
                time.sleep(2)
            else:
                message = f"A total of {len(counts)} table have been compared and all are equal."
                diagnostic.write(message + "\n")
                witness = [f'["row count"={count}] {schema}.{table}' for (schema, table), count in counts.items()
                           if count is not None]
                (output / "sync_diff.log").write_text("\n".join([*witness, message, '["check pass!!!"]', ""]))
                summary = ["The table structure and data in following tables are equivalent",
                           "| Table | Upstream rows | Downstream rows |"]
                summary.extend(f"| `{schema}`.`{table}` | {count} | {count} |"
                               for (schema, table), count in counts.items() if count is not None)
                (output / "summary.txt").write_text("\n".join(summary) + "\n")
                print("check diff successfully", flush=True)
                return


if __name__ == "__main__":
    main()
