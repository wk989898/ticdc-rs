"""Verify transaction ordering and conserved balances at downstream snapshots."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from queue import Queue
import random
import re
from threading import Lock
import time

from sql import connect, endpoint


BALANCE = 1000


def open_bank(side):
    return connect(*endpoint(side), database="bank")


def prepare(index, accounts):
    with open_bank("UP") as db, db.cursor() as cursor:
        cursor.execute(f"""CREATE TABLE accounts{index} (
            id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, startts BIGINT NOT NULL)""")
        cursor.execute(f"""CREATE TABLE accounts_seq{index} (
            id BIGINT PRIMARY KEY, counter BIGINT NOT NULL, sequence BIGINT NOT NULL, startts BIGINT NOT NULL)""")
        for start in range(0, accounts, 100):
            ids = range(start, min(start + 100, accounts))
            cursor.executemany(f"INSERT INTO accounts{index} VALUES (%s,%s,0)", [(key, BALANCE) for key in ids])
            cursor.executemany(f"INSERT INTO accounts_seq{index} VALUES (%s,0,0,0)", [(key,) for key in ids])


def transaction(cursor, index, accounts):
    sequence = f"accounts_seq{index}"
    account = f"accounts{index}"
    cursor.execute(f"SELECT counter,sequence FROM {sequence} WHERE id=0 FOR UPDATE")
    counter, number = cursor.fetchone()
    key = counter % accounts
    if key == 0:
        counter += 1
        key = 1
    cursor.execute(f"UPDATE {sequence} SET counter=%s,sequence=%s,startts=@@tidb_current_ts WHERE id IN (0,%s)",
                   (counter + 1, number + 1, key))
    source, target = random.sample(range(accounts), 2)
    cursor.execute(f"SELECT balance FROM {account} WHERE id=%s FOR UPDATE", (source,))
    source_balance = cursor.fetchone()[0]
    cursor.execute(f"SELECT balance FROM {account} WHERE id=%s FOR UPDATE", (target,))
    target_balance = cursor.fetchone()[0]
    amount = random.randrange(source_balance // 2 + 1)
    cursor.execute(f"UPDATE {account} SET balance=%s WHERE id=%s", (source_balance - amount, source))
    cursor.execute(f"UPDATE {account} SET balance=%s WHERE id=%s", (target_balance + amount, target))


def marker(cursor, name):
    cursor.execute(f"CREATE TABLE {name} (foo BIGINT PRIMARY KEY)")


class Markers:
    def __init__(self, work):
        self.work = work
        self.positions = {}
        self.timestamps = {}

    def timestamp(self, name, timeout=600):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for log in self.work.glob("*cdc*down*log*"):
                with log.open(errors="replace") as stream:
                    position = self.positions.get(log, 0)
                    stream.seek(position if position <= log.stat().st_size else 0)
                    while line := stream.readline():
                        if not line.endswith("\n"):
                            break
                        self.positions[log] = stream.tell()
                        fields = re.search(r"handle a ddl job.*jobFinishTs=(\d+).*\b(finishmark\d*)\b", line)
                        if fields:
                            self.timestamps[fields[2]] = int(fields[1])
            if name in self.timestamps:
                return self.timestamps[name]
            time.sleep(0.25)
        raise TimeoutError(f"downstream capture did not observe {name}")


def verify(accounts, tables, timestamp):
    from pymysql import MySQLError

    for side, snapshot in (("UP", 0), ("DOWN", timestamp)):
        deadline = time.monotonic() + 120
        while True:
            try:
                with open_bank(side) as db, db.cursor() as cursor:
                    if snapshot:
                        cursor.execute("SET @@tidb_snapshot=%s", (str(snapshot),))
                    for index in range(tables):
                        cursor.execute(f"SELECT COUNT(*),SUM(balance) FROM accounts{index}")
                        actual = cursor.fetchone()
                        if actual != (accounts, accounts * BALANCE):
                            raise AssertionError(f"{side} accounts{index} at {snapshot}: {actual}")
                        cursor.execute(f"SELECT sequence FROM accounts_seq{index} ORDER BY sequence")
                        values = [row[0] for row in cursor.fetchall()]
                        if len(values) != accounts or any(a and b - a > 1 for a, b in zip(values, values[1:])):
                            raise AssertionError(f"{side} accounts_seq{index} at {snapshot}: {values}")
                break
            except (MySQLError, AssertionError):
                if time.monotonic() >= deadline:
                    raise
                time.sleep(1)


def run(rounds, accounts, tables, interval, work):
    from pymysql import MySQLError

    pending = Queue()
    lock = Lock()
    commits = 0

    def writer(index):
        nonlocal commits
        with open_bank("UP") as db, db.cursor() as cursor:
            cursor.execute("SET SESSION tidb_txn_mode='pessimistic'")
            local_rounds = rounds // tables + (index < rounds % tables)
            for _ in range(local_rounds):
                for attempt in range(10):
                    db.begin()
                    try:
                        transaction(cursor, index, accounts)
                        db.commit()
                        break
                    except MySQLError as error:
                        db.rollback()
                        if error.args[0] not in (1205, 1213, 9007) or attempt == 9:
                            raise
                with lock:
                    commits += 1
                    name = f"finishmark{commits}" if commits % interval == 0 else None
                if name:
                    marker(cursor, name)
                    pending.put(name)

    markers = Markers(work)

    def verifier():
        checked = 0
        while (name := pending.get()) is not None:
            timestamp = markers.timestamp(name)
            verify(accounts, tables, timestamp)
            checked += 1
            print(f"bank verified {name} at {timestamp}", flush=True)
        if checked != rounds // interval:
            raise AssertionError(f"verified {checked} of {rounds // interval} milestones")

    with ThreadPoolExecutor(max_workers=tables + 1) as pool:
        list(pool.map(prepare, range(tables), [accounts] * tables))
        with open_bank("UP") as db, db.cursor() as cursor:
            marker(cursor, "finishmark")
        verify(accounts, tables, markers.timestamp("finishmark"))
        checked = pool.submit(verifier)
        try:
            list(pool.map(writer, range(tables)))
        finally:
            pending.put(None)
        checked.result()
    if commits != rounds:
        raise AssertionError(f"committed {commits} of {rounds} transactions")
    print(f"bank test finished with {commits} committed transactions", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=20_000)
    parser.add_argument("--accounts", type=int, default=100)
    parser.add_argument("--tables", type=int, default=5)
    parser.add_argument("--interval", type=int, default=1000)
    opts = parser.parse_args()
    if opts.accounts < 2 or opts.tables < 1 or not 0 < opts.interval <= opts.rounds:
        parser.error("need at least two accounts, one table and one verification milestone")
    run(opts.rounds, opts.accounts, opts.tables, opts.interval, opts.work)


if __name__ == "__main__":
    main()
