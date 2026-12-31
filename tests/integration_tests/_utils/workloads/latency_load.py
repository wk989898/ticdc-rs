"""Compare full-transaction visibility with multiple writers and uneven batches."""
from concurrent.futures import ThreadPoolExecutor
import json
from queue import Empty, Queue
from threading import Barrier
import time

from latency import MODES, compare_modes, report
from sql import connect, rows


WARMUP = 10
WRITERS = 4
ROUNDS = 30
KEYS = WRITERS * ROUNDS
COLUMNS = "tx INT, item INT, payload VARCHAR(128), PRIMARY KEY(tx, item) CLUSTERED"


def measure(case, label, start, size):
    # Wait for both feeds to be serving before starting the burst.
    with connect("127.0.0.1", 4000) as up, connect("127.0.0.1", 3306) as down:
        for tx in range(-start - WARMUP, -start):
            up.begin()
            for table in MODES:
                rows(up, f"INSERT INTO latency.{table} VALUES (%s,0,'warmup')", (tx,))
            up.commit()
            query = ("SELECT EXISTS(SELECT 1 FROM latency.fast WHERE tx=%s),"
                     "EXISTS(SELECT 1 FROM latency.bulk WHERE tx=%s)")
            case.wait_for(3000, lambda: all(rows(down, query, (tx, tx))[0]), interval=0.01)

    barrier = Barrier(WRITERS)
    commits = Queue()

    def write(worker):
        with connect("127.0.0.1", 4000) as up:
            barrier.wait(timeout=15)
            for i in range(ROUNDS):
                tx = start + i * WRITERS + worker
                payload = ",".join(f"({tx},{j},REPEAT('x',96))" for j in range(size(i)))
                up.begin()
                for table in MODES:
                    rows(up, f"INSERT INTO latency.{table} VALUES {payload}")
                up.commit()
                commits.put((tx, time.monotonic_ns()))
                time.sleep(0.025)

    pending = {}
    partial = {table: set() for table in MODES}
    times = {t: {} for t in MODES}
    # One query snapshot for both modes. A later commit may be delivered
    # before an earlier one, so a MAX(id) watermark would be misleading.
    with connect("127.0.0.1", 3306) as down, ThreadPoolExecutor(WRITERS) as pool:
        writers = [pool.submit(write, i) for i in range(WRITERS)]
        while any(len(t) < KEYS for t in times.values()):
            for future in writers:
                if future.done():
                    future.result()
            try:
                while True:
                    tx, stamp = commits.get_nowait()
                    pending[tx] = stamp
            except Empty:
                pass
            if pending:
                ids = ",".join(map(str, pending))
                query = " UNION ALL ".join(
                    f"SELECT '{t}',tx,count(*) FROM latency.{t} WHERE tx IN ({ids}) GROUP BY tx"
                    for t in MODES)
                visible = rows(down, query)
                now = time.monotonic_ns()
                for table, tx, count in visible:
                    expected = size((tx - start) // WRITERS)
                    assert 0 < count <= expected, (label, table, tx, count, expected)
                    if count == expected:
                        times[table].setdefault(tx, (now - pending[tx]) / 1e6)
                    else:
                        # Go can expose part of a transaction across workers.
                        # Only the complete row count stops either timer.
                        partial[table].add(tx)
                for tx in list(pending):
                    if all(tx in obs for obs in times.values()):
                        del pending[tx]
                    elif now - pending[tx] > 60_000_000_000:
                        raise AssertionError((label, tx, visible))
            time.sleep(0.005)
    for table in MODES:
        assert sorted(times[table]) == list(range(start, start + KEYS))
        print("Partial visibility", label, table, len(partial[table]), flush=True)
        if label == "rust":
            # This case keeps the full primary key in a single SQL lane.
            assert not partial[table], sorted(partial[table])
    (case.work / f"{label}-transactions.json").write_text(json.dumps(times))
    report(case, label, {t: [obs[k] for k in sorted(obs)] for t, obs in times.items()})


def run(case, size):
    def workload(case, label, start):
        measure(case, label, start, size)

    compare_modes(case, COLUMNS, workload, KEYS)
    with connect("127.0.0.1", 3306) as down:
        expected = [(tx, item, "x" * 96) for tx in range(1, 2 * KEYS + 1)
                    for item in range(size(((tx - 1) % KEYS) // WRITERS))]
        for table in MODES:
            actual = rows(down, f"SELECT tx,item,payload FROM latency.{table} WHERE tx > 0 ORDER BY tx,item")
            assert list(actual) == expected, (table, len(actual), len(expected))
            warmup = rows(down, f"SELECT count(*) FROM latency.{table} WHERE tx < 0")[0][0]
            assert warmup == 2 * WARMUP
            print("Verified load rows", table, len(actual), flush=True)
    case.finish()
