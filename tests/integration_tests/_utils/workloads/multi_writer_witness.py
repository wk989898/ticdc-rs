#!/usr/bin/env python3
"""Observe the MySQL multi-changefeed fixture at its failure boundaries."""

import json
import os
from pathlib import Path
import subprocess
import sys
import time
from urllib.request import urlopen


def status(port, path):
    with urlopen(f"http://127.0.0.1:{port}{path}", timeout=4) as response:
        return json.load(response)


def captures(ports):
    pids = {str(port): status(port, "/api/v2/status")["pid"] for port in ports}
    listing = status(8300, "/api/v2/captures")
    addresses = {entry["address"] for entry in listing["items"]}
    if listing["total"] != len(ports) or addresses != {f"127.0.0.1:{port}" for port in ports}:
        raise RuntimeError("unexpected capture membership")
    if len(set(pids.values())) != len(ports):
        raise RuntimeError("multiple addresses reported the same capture process")
    return pids


def active_start(pid):
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    except FileNotFoundError:
        return None
    return None if fields[0] in {"X", "Z"} else fields[19]


def row_counts():
    sql = " UNION ALL ".join(f"SELECT {index}, COUNT(*) FROM test{index}.t{index}" for index in range(1, 7))
    rows = subprocess.check_output(
        ["mysql", "--connect-timeout=3", "-h", os.environ["UP_TIDB_HOST"], "-P",
         os.environ["UP_TIDB_PORT"], "-uroot", "-NB", "-e", sql],
        text=True, timeout=10,
    ).splitlines()
    counts = {int(index): int(count) for index, count in (row.split("\t") for row in rows)}
    if set(counts) != set(range(1, 7)):
        raise RuntimeError("missing source row counts")
    return [counts[index] for index in range(1, 7)]


def main():
    phase, folder, killed = sys.argv[1:]
    path = Path(folder) / "multi-writer-continuity.json"
    pid = int(killed)
    if phase == "before-kill":
        pids = captures((8300, 8301, 8302))
        start = active_start(pid)
        if pids["8301"] != pid or start is None:
            raise RuntimeError("kill target differs from the running capture at port 8301")
        result = dict(killed_pid=pid, killed_start=start, before_kill=pids)
    else:
        result = json.loads(path.read_text())
        if result["killed_pid"] != pid:
            raise RuntimeError("kill target changed between observations")
        if phase == "after-exit":
            deadline = time.monotonic() + 10
            while active_start(pid) == result["killed_start"]:
                if time.monotonic() >= deadline:
                    raise TimeoutError("killed capture did not exit")
                time.sleep(0.1)
            result["rows_after_exit"] = row_counts()
        elif phase == "before-stop":
            if active_start(pid) == result["killed_start"]:
                raise RuntimeError("killed capture is still running")
            result["surviving"] = captures((8300, 8302))
            result["rows_before_stop"] = row_counts()
        else:
            raise ValueError(f"unknown phase: {phase}")
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(result) + "\n")
    temporary.replace(path)


if __name__ == "__main__":
    main()
