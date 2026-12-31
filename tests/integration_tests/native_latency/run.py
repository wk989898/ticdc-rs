"""Measure commit acknowledgement to both SQL sinks becoming visible on one cluster."""
import json
import time

from harness import Case
from latency import MODES, compare_modes, report
from sql import connect, rows


SAMPLES = 120
WARMUP = 10


def measure(case, label, start_id):
    times = {table: [] for table in MODES}
    commits = {}
    with connect("127.0.0.1", 4000) as up, connect("127.0.0.1", 3306) as down:
        for index in range(WARMUP + SAMPLES):
            key = index + start_id
            up.begin()
            for table in MODES:
                rows(up, f"INSERT INTO latency.{table} VALUES (%s)", (key,))
            up.commit()
            start = time.monotonic_ns()
            commits[key] = time.time_ns()
            seen = set()
            while len(seen) < len(MODES):
                visible = rows(down, "SELECT EXISTS(SELECT 1 FROM latency.fast WHERE id=%s),"
                                     "EXISTS(SELECT 1 FROM latency.bulk WHERE id=%s)", (key, key))[0]
                ms = (time.monotonic_ns() - start) / 1e6
                if ms > 30000:
                    raise AssertionError(f"{label}: {key} has not reached both targets, {visible}")
                for table, present in zip(MODES, visible):
                    if present and table not in seen:
                        seen.add(table)
                        if index >= WARMUP:
                            times[table].append(ms)
                if len(seen) != len(MODES):
                    time.sleep(0.005)
            # Vary the phase of the next commit relative to periodic work.
            time.sleep(((index * 13) % 31) / 1000)
    assert all(len(s) == SAMPLES for s in times.values())
    report(case, label, times)
    (case.work / f"{label}-commits.json").write_text(json.dumps(commits))


with Case(__file__) as case:
    compare_modes(case, "id INT PRIMARY KEY", measure, SAMPLES + WARMUP)
    with connect("127.0.0.1", 3306) as down:
        for table in MODES:
            assert rows(down, f"SELECT count(*) FROM latency.{table}")[0][0] == 2 * (SAMPLES + WARMUP)
    case.finish()
