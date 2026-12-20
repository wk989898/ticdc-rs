"""Run the daily SQL and DDL replication workload against a real TiDB pair."""

from concurrent.futures import ThreadPoolExecutor
from itertools import count
import os
from pathlib import Path
import random
import subprocess
from threading import Event
import time
import tomllib

from sql import connect, rows


def session(config):
    return connect(config["host"], config["port"], config["name"], config["user"], config["password"])


def consistent(source, target):
    # The inspector requires tables to check. After DROP, wait until both
    # databases are empty instead of treating an empty inspection as success.
    tables = "SHOW FULL TABLES WHERE Table_type = 'BASE TABLE'"
    with session(source) as db:
        has_tables = bool(rows(db, tables))
    if has_tables:
        work = Path(os.environ["OUT_DIR"]) / os.environ["TEST_NAME"]
        subprocess.run(["check_sync_diff", work, "diff_config.toml", "120"], check=True)
        return
    deadline = time.monotonic() + 240
    with session(target) as down:
        while rows(down, tables):
            if time.monotonic() >= deadline:
                raise TimeoutError("downstream tables remain after DROP")
            time.sleep(2)


def eligible_tables(source, target):
    with session(source) as db, db.cursor() as cursor, session(target) as down:
        queries = (
            "CREATE TABLE ineligible_table1 (uk INT UNIQUE NULL, ncol INT)",
            "CREATE TABLE ineligible_table2 (ncol1 INT, ncol2 INT)",
            "INSERT INTO ineligible_table1 VALUES (1,1)", "INSERT INTO ineligible_table2 VALUES (2,2)",
            "ALTER TABLE ineligible_table1 ADD COLUMN c1 INT NOT NULL",
            "ALTER TABLE ineligible_table2 ADD COLUMN c1 INT NOT NULL",
            "INSERT INTO ineligible_table1 VALUES (NULL,2,3)", "INSERT INTO ineligible_table2 VALUES (1,1,3)",
            "CREATE TABLE eligible_table (uk INT UNIQUE NOT NULL, ncol INT)",
            "INSERT INTO eligible_table VALUES (1,1)", "INSERT INTO eligible_table VALUES (2,2)",
            "ALTER TABLE eligible_table ADD COLUMN c1 INT NOT NULL", "INSERT INTO eligible_table VALUES (3,4,5)",
        )
        for query in queries:
            cursor.execute(query)
        deadline = time.monotonic() + 240
        while True:
            tables = {row[0] for row in rows(down, "SHOW TABLES")}
            if {"ineligible_table1", "ineligible_table2"} & tables:
                raise AssertionError(f"unexpected downstream tables: {tables}")
            if "eligible_table" in tables and len(rows(down, "SELECT * FROM eligible_table")) == 3:
                break
            if time.monotonic() >= deadline:
                raise TimeoutError("eligible rows failed to reach the downstream")
            time.sleep(1)
        cursor.execute("DROP TABLE ineligible_table1,ineligible_table2,eligible_table")
    consistent(source, target)


def columns_while_updating(source, target, table, add):
    stop = Event()

    def updates():
        with session(source) as db, db.cursor() as cursor:
            for number in range(256) if add else count():
                cursor.execute(f"UPDATE {table} SET val=%s WHERE id=1", (number,))
                if stop.is_set():
                    return

    width = 32 if add else 10
    with session(source) as db, db.cursor() as cursor, ThreadPoolExecutor(1) as pool:
        base = "id INT AUTO_INCREMENT PRIMARY KEY,val INT DEFAULT 0"
        extra = "" if add else "".join(f",col{i} VARCHAR(50) NOT NULL" for i in range(width))
        cursor.execute(f"CREATE TABLE {table} ({base}{extra})")
        vals = "" if add else ",''" * width
        cursor.execute(f"INSERT INTO {table} VALUES (1,0{vals})")
        writer = pool.submit(updates)
        try:
            for index in range(width):
                operation = f"ADD COLUMN col{index} VARCHAR(50)" if add else f"DROP COLUMN col{index}"
                cursor.execute(f"ALTER TABLE {table} {operation}")
        finally:
            if not add:
                stop.set()
        writer.result()
        consistent(source, target)
        cursor.execute(f"DROP TABLE {table}")
    consistent(source, target)


def primary_unique(cursor, rng):
    from pymysql import IntegrityError

    cursor.execute("CREATE TABLE pkuk (pk INT PRIMARY KEY, uk INT, v INT, UNIQUE KEY uk(uk))")
    keyspace = set(range(20))
    used = set()
    completed = 0
    while completed < 1000:
        op = rng.randrange(3)
        free = keyspace - used
        try:
            if op == 0 and free:
                key = rng.choice(sorted(free))
                cursor.execute("INSERT INTO pkuk VALUES (%s,%s,%s)", (key, rng.randrange(20), rng.randrange(10000)))
                used.add(key)
            elif op == 1 and used and free:
                key, old = rng.choice(sorted(free)), rng.choice(sorted(used))
                cursor.execute("UPDATE pkuk SET pk=%s,uk=%s,v=%s WHERE pk=%s",
                               (key, rng.randrange(20), rng.randrange(10000), old))
                used.remove(old)
                used.add(key)
            elif op == 2 and used:
                key = rng.choice(sorted(used))
                cursor.execute("DELETE FROM pkuk WHERE pk=%s", (key,))
                used.remove(key)
            else:
                continue
        except IntegrityError as error:
            if error.args[0] != 1062:
                raise
            continue
        completed += 1


def directed(source, target):
    from pymysql import MySQLError

    rng = random.Random(8279)
    eligible_tables(source, target)
    columns_while_updating(source, target, "growing_cols", True)
    with session(source) as db, db.cursor() as cursor, session(target) as down:
        cursor.execute("CREATE DATABASE to_be_altered CHARACTER SET utf8")
        cursor.execute("ALTER DATABASE to_be_altered CHARACTER SET utf8mb4")
        deadline = time.monotonic() + 240
        while not rows(down, "SELECT * FROM information_schema.schemata WHERE schema_name='to_be_altered' "
                             "AND DEFAULT_CHARACTER_SET_NAME='utf8mb4'"):
            if time.monotonic() >= deadline:
                raise TimeoutError("ALTER DATABASE failed to reach the downstream")
            time.sleep(1)
        cursor.execute("DROP DATABASE to_be_altered")
        cursor.execute("CREATE TABLE binlog_pk_add_duplicate_uk(id INT PRIMARY KEY,a1 INT)")
        cursor.execute("INSERT INTO binlog_pk_add_duplicate_uk VALUES (1,1),(2,1)")
        try:
            cursor.execute("ALTER TABLE binlog_pk_add_duplicate_uk ADD UNIQUE INDEX aidx(a1)")
        except MySQLError as error:
            if error.args[0] != 1062:
                raise
        else:
            raise AssertionError("duplicate rows unexpectedly accepted a unique index")
        consistent(source, target)
        cursor.execute("DROP TABLE binlog_pk_add_duplicate_uk")
    consistent(source, target)
    columns_while_updating(source, target, "many_cols", False)

    with session(source) as db, db.cursor() as cursor:
        cursor.execute("""CREATE TABLE gen_contacts (id INT AUTO_INCREMENT PRIMARY KEY,
            first_name VARCHAR(50) NOT NULL, last_name VARCHAR(50) NOT NULL, other VARCHAR(101),
            fullname VARCHAR(101) GENERATED ALWAYS AS (CONCAT(first_name,' ',last_name)),
            initial VARCHAR(101) GENERATED ALWAYS AS (CONCAT(LEFT(first_name,1),' ',LEFT(last_name,1))) STORED)""")
        for index in range(64):
            cursor.execute("INSERT INTO gen_contacts(first_name,last_name) VALUES (%s,%s)", (f"John{index}", f"Dow{index}"))
            cursor.execute("UPDATE gen_contacts SET other=fullname WHERE first_name=%s", (f"John{rng.randrange(index + 1)}",))
        for index in range(10):
            cursor.execute("DELETE FROM gen_contacts WHERE fullname=%s", (f"John{index} Dow{index}",))
        consistent(source, target)
        cursor.execute("DROP TABLE gen_contacts")
        cursor.execute("""CREATE TABLE base_for_view (id INT AUTO_INCREMENT PRIMARY KEY,
            user_id INT NOT NULL, amount INT NOT NULL)""")
        cursor.execute("""CREATE VIEW view_user_sum (user_id,total) AS
            SELECT user_id,SUM(amount) FROM base_for_view GROUP BY user_id""")
        for user in range(42):
            for index in range(3):
                cursor.execute("INSERT INTO base_for_view (user_id,amount) VALUES (%s,%s)", (user, index * 10 + user))
                if user % 2 == 0 and index == 1:
                    cursor.execute("UPDATE base_for_view SET amount=1111 WHERE user_id=%s", (user,))
        for user in range(10):
            cursor.execute("DELETE FROM base_for_view WHERE user_id=%s AND amount=1111", (user,))
        consistent(source, target)
        query = "SELECT * FROM view_user_sum ORDER BY user_id"
        with session(target) as downstream:
            if rows(db, query) != rows(downstream, query):
                raise AssertionError("replicated view returns different aggregate rows")
        cursor.execute("DROP TABLE base_for_view")
        cursor.execute("DROP VIEW view_user_sum")
        primary_unique(cursor, rng)
        consistent(source, target)
        cursor.execute("DROP TABLE pkuk")
        cursor.execute("CREATE TABLE binlog_big (id INT PRIMARY KEY,data LONGTEXT)")
        db.begin()
        for index in range(5):
            cursor.execute("INSERT INTO binlog_big VALUES (%s,%s)", (index, bytes(1 << 20)))
        db.commit()
        consistent(source, target)
        cursor.execute("DROP TABLE binlog_big")
    consistent(source, target)


def daily_table(source, name, primary, workers, jobs, batch):
    def dml(start, end, grown):
        rng = random.Random(start + 12345)
        with session(source) as db, db.cursor() as cursor:
            for start_key in range(start, end, batch):
                db.begin()
                for key in range(start_key, min(end, start_key + batch)):
                    seconds = (key % 60) + (key // 60 % 60) * 100 + (key // 3600) * 10000
                    col_names = "a,b,d,extra" if grown else "a,b,c,d"
                    values = (key, rng.randrange(1, 10000), seconds, f"v{key}") if grown else (
                        key, rng.randrange(1, 10000), f"v{key}", seconds)
                    cursor.execute(f"INSERT INTO {name} ({col_names}) VALUES (%s,%s,%s,%s)", values)
                if start_key > start:
                    cursor.execute(f"DELETE FROM {name} WHERE a=%s", (start_key - batch,))
                    column = "extra" if grown else "c"
                    cursor.execute(f"UPDATE {name} SET {column}=%s WHERE a=%s", ("updated", start_key - 1))
                db.commit()

    with session(source) as db, db.cursor() as cursor, ThreadPoolExecutor(workers) as pool:
        cursor.execute(f"CREATE TABLE {name} (a INT,b DOUBLE NOT NULL DEFAULT 2.0,c VARCHAR(10) NOT NULL,"
                       f"d TIME {'NOT NULL ' if not primary else ''}UNIQUE{primary})")
        for phase in range(2):
            work = jobs // 2
            start = phase * work
            results = [pool.submit(dml, start + work * idx // workers + 1,
                                  start + work * (idx + 1) // workers + 1, phase == 1) for idx in range(workers)]
            for job in results:
                job.result()
            if phase == 0:
                cursor.execute(f"ALTER TABLE {name} DROP COLUMN c")
                cursor.execute(f"ALTER TABLE {name} ADD COLUMN extra VARCHAR(45) AFTER b")


def main():
    config = tomllib.loads(Path("config.toml").read_text())
    source, = config["source-db"]
    target = config["target-db"]
    directed(source, target)
    tables = {"ptest": ",PRIMARY KEY(a)", "itest": ",PRIMARY KEY(a,b)", "ntest": ""}
    with ThreadPoolExecutor(3) as pool:
        jobs = [pool.submit(daily_table, source, name, key, config["worker-count"], config["job-count"], config["batch"])
                for name, key in tables.items()]
        for job in jobs:
            job.result()
    consistent(source, target)
    with session(source) as db, db.cursor() as cursor:
        for command in ("TRUNCATE TABLE", "DROP TABLE"):
            for table in tables:
                cursor.execute(f"{command} {table}")
            consistent(source, target)
    print("test pass!!!", flush=True)


if __name__ == "__main__":
    main()
