#!/usr/bin/env python3
"""Populate both sides of the long-running DDL integration case."""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path

from sql import connect, endpoint


WORKERS = 12
ROWS_PER_WORKER = 500_000 // WORKERS
TOTAL = ROWS_PER_WORKER * WORKERS


def load(address, worker):
    with connect(*address) as db, db.cursor() as cursor:
        for record in range(worker * ROWS_PER_WORKER, (worker + 1) * ROWS_PER_WORKER):
            cursor.execute("INSERT INTO test.t VALUES (%s, %s)", (record, record))


def main():
    addresses = {side: endpoint(side) for side in ("UP", "DOWN")}
    for address in addresses.values():
        with connect(*address) as db, db.cursor() as cursor:
            cursor.execute("CREATE TABLE IF NOT EXISTS test.t (id INT PRIMARY KEY, col DECIMAL(65,30))")
    with ThreadPoolExecutor(max_workers=WORKERS * len(addresses)) as pool:
        tasks = [pool.submit(load, address, worker) for address in addresses.values() for worker in range(WORKERS)]
        for task in tasks:
            task.result()
    counts = {}
    for side, address in addresses.items():
        with connect(*address) as db, db.cursor() as cursor:
            cursor.execute("SELECT COUNT(*),MIN(id),MAX(id) FROM test.t")
            counts[side] = list(cursor.fetchone())
    receipt = {"requested_rows_per_side": TOTAL, "actual": counts,
               "passed": all(result == [TOTAL, 0, TOTAL - 1] for result in counts.values())}
    path = Path(os.environ["OUT_DIR"]) / "ddl_wait" / "loader-counts.json"
    path.write_text(json.dumps(receipt, indent=2) + "\n")
    print("ddl_wait full Python workload:", json.dumps(receipt), flush=True)
    if not receipt["passed"]:
        raise RuntimeError("fixture did not load the complete row range on each side")


if __name__ == "__main__":
    main()
