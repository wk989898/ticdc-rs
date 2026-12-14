"""Exercise original and current column defaults during online DDL."""

from concurrent.futures import ThreadPoolExecutor, as_completed
from itertools import count
from pathlib import Path
from threading import Event
import time
import tomllib

from multi_source import source


DEFAULTS = (
    ("DATE", "2020-10-10"), ("DATETIME", "2020-10-10 10:10:10"),
    ("TIMESTAMP", "2020-10-10 10:10:10"), ("TIME", "10:10:10"),
    ("YEAR", "2020"), ("YEAR", 2020), ("BIT", 1), ("TINYINT", -13),
    ("DECIMAL(5)", -13), ("FLOAT", -13.13), ("DOUBLE", -13.13),
    ("CHAR(10)", "char"), ("VARCHAR(10)", "varchar"), ("BINARY(10)", "binary"),
    ("VARBINARY(10)", "varbinary"), ("ENUM('e0','e1')", "e1"), ("SET('e0','e1')", "e0,e1"),
)
EXPLICIT_ONLY = (("BLOB", "blob"), ("TEXT", "text"),
                 ("JSON", '[99, {"id": "HK500", "cost": 75.99}, ["hot", "cold"]]'))


def write(config, table, worker, default, stop):
    from pymysql import MySQLError

    def run(cursor, query, args):
        try:
            return cursor.execute(query, args)
        except MySQLError as error:
            if error.args[0] not in (1049, 1054, 1062, 1146, 1366):
                raise
            return 0

    inserted = 0
    with source(config) as db, db.cursor() as cursor:
        for index in count():
            key = index + worker * 10_000_000
            if default is None:
                inserted += run(cursor, f"INSERT INTO {table}(id1,id2) VALUES (%s,%s)", (key, key + 1))
            else:
                inserted += run(cursor, f"INSERT INTO {table}(id1,id2,v1) VALUES (%s,%s,%s)", (key, key + 1, default))
            if index % 2 == 0:
                target = index + worker * 100_000_000
                if default is None:
                    run(cursor, f"UPDATE {table} SET v0=13 WHERE id1=%s OR id2=%s", (target, target + 1))
                run(cursor, f"DELETE FROM {table} WHERE id1=%s OR id2=%s", (target, target + 1))
            if stop.is_set() or index % 100 == 0 and stop.wait(0.1):
                return inserted


def exercise(sources, name, index, ddl, explicit=None):
    table = f"test.`{name}`"
    stop = Event()
    with source(sources[0]) as db, db.cursor() as cursor, ThreadPoolExecutor(2) as pool:
        cursor.execute(f"""CREATE TABLE {table} (id1 INT UNIQUE KEY NOT NULL,
            id2 INT UNIQUE KEY NOT NULL, v0 INT DEFAULT 11, v1 INT DEFAULT NULL)""")
        writers = [pool.submit(write, server, table, index + i, explicit, stop) for i, server in enumerate(sources)]
        try:
            time.sleep(0.005)
            ddl(cursor, table)
        finally:
            stop.set()
        inserted = [future.result() for future in writers]
        if not all(inserted):
            raise AssertionError(f"{name} did not insert from both TiDB instances: {inserted}")
        print(f"{name}: successful inserts per server {inserted}", flush=True)


def alter_default(nonnull_original):
    def ddl(cursor, table):
        if nonnull_original:
            cursor.execute(f"ALTER TABLE {table} DROP COLUMN v1")
            cursor.execute(f"ALTER TABLE {table} ADD COLUMN v1 INT DEFAULT 11")
        for operation in ("MODIFY COLUMN v1 INT DEFAULT", "ALTER COLUMN v1 SET DEFAULT"):
            for default in (1, None):
                cursor.execute(f"ALTER TABLE {table} {operation} %s", (default,))
                time.sleep(0.003)
    return ddl


def change_column(kind, default, zero):
    def ddl(cursor, table):
        if zero:
            cursor.execute(f"ALTER TABLE {table} DROP COLUMN v1")
        for not_null in ("", " NOT NULL"):
            if zero:
                cursor.execute(f"ALTER TABLE {table} ADD COLUMN v1 {kind} NOT NULL")
                time.sleep(0.003)
                cursor.execute(f"ALTER TABLE {table} DROP COLUMN v1")
            else:
                cursor.execute(f"ALTER TABLE {table} DROP COLUMN v1")
                time.sleep(0.003)
                cursor.execute(f"ALTER TABLE {table} ADD COLUMN v1 {kind} DEFAULT %s{not_null}", (default,))
            time.sleep(0.003)
    return ddl


def matrix(sources):
    with ThreadPoolExecutor(8) as pool:
        jobs = []
        for zero, cases in ((True, DEFAULTS + EXPLICIT_ONLY), (False, DEFAULTS)):
            for kind, default in cases:
                index = len(jobs)
                jobs.append(pool.submit(exercise, sources, f"testMultiDDLs_{index:02}", index * 2,
                                        change_column(kind, default, zero), default if zero else None))
        for job in as_completed(jobs):
            job.result()


def main():
    sources = tomllib.loads(Path("config.toml").read_text())["source-db"]
    with source(sources[0]) as db, db.cursor() as cursor, ThreadPoolExecutor(3) as pool:
        cursor.execute("DROP DATABASE IF EXISTS mark")
        cursor.execute("CREATE DATABASE mark")
        cursor.execute("CREATE DATABASE IF NOT EXISTS test")
        jobs = [pool.submit(exercise, sources, f"modifyColumnDefaultValueDDL{i + 1}", 0, alter_default(bool(i)))
                for i in range(2)]
        jobs.append(pool.submit(matrix, sources))
        for index, job in enumerate(as_completed(jobs), 1):
            job.result()
            cursor.execute(f"CREATE TABLE mark.finish_mark_{index} (a INT PRIMARY KEY)")
        cursor.execute("CREATE TABLE mark.finish_mark (a INT PRIMARY KEY)")


if __name__ == "__main__":
    main()
