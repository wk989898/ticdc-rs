"""Run concurrent DML from both TiDB instances during seven DDL workloads."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from itertools import count
from pathlib import Path
from random import randrange
from threading import Event
import time
import tomllib

from sql import connect


def source(config):
    return connect(config["host"], config["port"], user=config["user"], password=config["password"])


def create(cursor, table):
    cursor.execute("CREATE DATABASE IF NOT EXISTS test")
    cursor.execute(f"""CREATE TABLE IF NOT EXISTS {table} (
        id INT PRIMARY KEY, id1 INT UNIQUE KEY NOT NULL,
        id2 INT UNIQUE KEY NOT NULL, v1 INT DEFAULT NULL)""")


def ddls(cursor, table, scenario, value):
    if scenario == "createDropSchemaDDL":
        time.sleep(0.1)
        cursor.execute("DROP DATABASE test")
        create(cursor, table)
    elif scenario == "truncateDDL":
        cursor.execute(f"TRUNCATE TABLE {table}")
    elif scenario in {"addDropColumnDDL", "addDropColumnDDL2"}:
        cursor.execute(f"ALTER TABLE {table} DROP COLUMN v1")
        time.sleep(0.1)
        is_int = scenario == "addDropColumnDDL"
        definition = "INT" if is_int else "VARCHAR(20)"
        not_null = value % 5 == 0 if is_int else value % 5 not in {0, 1}
        default = None if value % 5 == 1 else (value if is_int else str(value))
        cursor.execute(f"ALTER TABLE {table} ADD COLUMN v1 {definition} DEFAULT %s"
                       + (" NOT NULL" if not_null else ""), (default,))
    elif scenario == "modifyColumnDDL":
        cursor.execute(f"ALTER TABLE {table} MODIFY COLUMN v1 INT DEFAULT %s",
                       (None if value % 5 == 0 else value,))
    elif scenario == "addDropIndexDDL":
        for index in ("id1", "id2"):
            cursor.execute(f"DROP INDEX {index} ON {table}")
            time.sleep(0.1)
            cursor.execute(f"CREATE UNIQUE INDEX {index} ON {table} ({index})")
            time.sleep(0.1)
    elif randrange(2):
        cursor.execute(f"DROP TABLE {table}")
        time.sleep(0.1)
        cursor.execute(f"RECOVER TABLE {table}")
    else:
        cursor.execute(f"TRUNCATE TABLE {table}")


def ddl_worker(config, table, scenario, stop):
    with source(config) as db, db.cursor() as cursor:
        create(cursor, table)
        if scenario == "DropWithRecoverDDL":
            cursor.execute(f"TRUNCATE TABLE {table}")
        for value in count(1):
            if stop.is_set():
                return value - 1
            ddls(cursor, table, scenario, value)
            stop.wait(0.1)


def dml_worker(config, table, thread, ids, stop):
    from pymysql import MySQLError

    inserted = deleted = 0
    with source(config) as db, db.cursor() as cursor:
        while not stop.is_set():
            key = thread * 100_000_000 + next(ids)
            try:
                cursor.execute(f"INSERT INTO {table} (id,id1,id2) VALUES (%s,%s,%s)", (key, key, key + 1))
                inserted += 1
                if inserted % 2 == 0:
                    deleted += cursor.execute(f"DELETE FROM {table} WHERE id1=%s OR id2=%s", (key, key + 1))
            except MySQLError as error:
                if error.args[0] not in (1049, 1146):
                    raise
                stop.wait(0.01)
    return inserted, deleted


def async_commit(config, stop):
    with source(config) as db, db.cursor() as cursor:
        for index in count():
            if stop.wait(5):
                return
            cursor.execute(f"SET GLOBAL tidb_enable_async_commit={1 - index % 2}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path("config.toml"))
    config = tomllib.loads(parser.parse_args().config.read_text())
    sources, workers, duration = config["source-db"], config["worker-count"], config["duration"]
    scenarios = ("createDropSchemaDDL", "truncateDDL", "addDropColumnDDL", "addDropColumnDDL2",
                 "modifyColumnDDL", "addDropIndexDDL", "DropWithRecoverDDL")
    end = Event()
    ids = count(1)
    with source(sources[0]) as db, db.cursor() as cursor, ThreadPoolExecutor(len(sources) * workers + 2) as pool:
        cursor.execute("CREATE DATABASE mark")
        toggler = pool.submit(async_commit, sources[0], end)
        try:
            for index, scenario in enumerate(scenarios):
                print(f"running ddl test {index} {scenario}", flush=True)
                stop = Event()
                table = f"test.`{scenario}`"
                writers = [[pool.submit(dml_worker, server, table, worker, ids, stop)
                            for worker in range(workers)] for server in sources]
                ddl = pool.submit(ddl_worker, sources[0], table, scenario, stop)
                time.sleep(duration)
                stop.set()
                ddl_count = ddl.result()
                counts = [tuple(map(sum, zip(*(future.result() for future in group)))) for group in writers]
                if not ddl_count or any(not inserted or not deleted for inserted, deleted in counts):
                    raise AssertionError(f"{scenario}: DDL={ddl_count}, DML per server={counts}")
                print(f"{scenario}: DDL={ddl_count}, DML per server={counts}", flush=True)
                time.sleep(5)
                cursor.execute(f"CREATE TABLE mark.finish_mark_{index} (a INT PRIMARY KEY)")
            cursor.execute("CREATE TABLE mark.finish_mark (a INT PRIMARY KEY)")
        finally:
            end.set()
            toggler.result()


if __name__ == "__main__":
    main()
