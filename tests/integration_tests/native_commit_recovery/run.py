"""Crash Go at a durable checkpoint, then Rust between downstream COMMIT and publication."""
import base64
import json
import os
import signal

from harness import Case
from native_server import metadata, native_server, request
from sql import connect, rows


SERVER = "http://127.0.0.1:8300"
NAME = "commit-recovery"
FEEDS = SERVER + "/api/v2/changefeeds"
FEED = f"{FEEDS}/{NAME}"
FREEZE = "ticdc-rs/coordinator/CoordinatorDontUpdateChangefeedCheckpoint=return(true)"


def reached(ts):
    detail = request(FEED)
    assert detail["state"] != "failed", detail
    return detail["checkpoint_ts"] >= ts


def versions(case, handle):
    addr = f"http://{case.env['DOWN_TIDB_HOST']}:{case.env['DOWN_TIDB_STATUS']}"
    writes = request(f"{addr}/mvcc/key/recovery/items/{handle}")["value"]["info"]["writes"]
    return sorted(write["commit_ts"] for write in writes)


def pd_records(case, prefix):
    assert prefix.endswith(b"/")
    reply = request(case.env["PD"] + "/v3/kv/range", "POST", {
        "key": base64.b64encode(prefix).decode(),
        "range_end": base64.b64encode(prefix[:-1] + b"0").decode(),
    })
    return reply.get("kvs", [])


def coordinator_checkpoint(case):
    # This isolated cluster has one feed. Its coordinator record and catalog
    # have distinct keys, both separate from the original Go status key.
    records = pd_records(case, b"/tidb/ticdc-rs/default/checkpoints/")
    # The catalog can be a compressed binary snapshot. Coordinator progress
    # is a JSON object and must be present before killing the owner.
    values = (base64.b64decode(kv["value"]) for kv in records)
    records = [json.loads(value) for value in values if value.startswith(b"{")]
    checkpoints = [r["checkpoint"] for r in records if "identity" in r and "checkpoint" in r]
    assert len(checkpoints) <= 1, checkpoints
    return checkpoints[0] if checkpoints else 0


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    for side in ("UP", "DOWN"):
        case.sql("CREATE DATABASE recovery; CREATE TABLE recovery.items"
                 "(id INT PRIMARY KEY CLUSTERED, v INT, code INT UNIQUE)", side)
    start = int(case.timestamp())
    captures = b"/tidb/cdc/default/__cdc_meta__/capture/"
    with native_server(case, SERVER) as go:
        request(FEEDS, "POST", {
            "changefeed_id": NAME, "start_ts": start, "sink_uri": case.env["DOWNSTREAM"] + "/",
            "replica_config": {"filter": {"rules": ["recovery.items"]}, "performance_mode": "low-latency"},
        })
        case.sql("INSERT INTO recovery.items VALUES (1,10,1),(2,20,2),(3,30,3)")
        baseline = int(case.timestamp())
        case.wait_for(60, lambda: reached(baseline), interval=1)
        case.wait_for(60, lambda: metadata(case, "status", NAME)["checkpoint-ts"] >= baseline, interval=1)
        assert pd_records(case, captures)
        go.kill()
        assert go.wait(timeout=10) == -signal.SIGKILL

    gid = metadata(case, "info", NAME)["id"]["id"]
    saved = metadata(case, "status", NAME)["checkpoint-ts"]
    assert saved >= baseline, (saved, baseline)
    # A sink-only sentinel detects even a successful replay of acknowledged history.
    case.sql("UPDATE recovery.items SET v=99 WHERE id=1", "DOWN")
    sentinel = versions(case, 1)
    assert sentinel
    before = int(case.timestamp())
    assert saved < before
    case.sql("BEGIN; UPDATE recovery.items SET v=v+1 WHERE id=2; DELETE FROM recovery.items WHERE id=3; "
             "INSERT INTO recovery.items VALUES (4,40,3); COMMIT")
    # Adoption must not run alongside a live native capture. Let PD expire
    # the abandoned lease on its own, without deleting any keys.
    case.wait_for(90, lambda: not pd_records(case, captures), interval=1)
    print("Native owner killed, capture expired", saved, gid, flush=True)
    case.server("--failpoint", FREEZE, "--logsuffix", "frozen")
    with connect("127.0.0.1", 3306) as down:
        def contents():
            return rows(down, "SELECT * FROM recovery.items WHERE id<1000 ORDER BY id")

        def large_inserts():
            return rows(down, "SELECT * FROM recovery.items WHERE id>=1000 ORDER BY id")

        # Observe COMMIT through an independent connection, without asking the
        # coordinator to advance. The INSERT reuses the deleted unique key.
        case.wait_for(90, lambda: contents() == ((1, 99, 1), (2, 21, 2), (4, 40, 3)), interval=1)
        # Each source transaction needs four full 256-row statements and
        # one trailing row. Observe both transactions before losing the owner.
        batch = 1025
        expected = tuple((i, 2 * i, i) for i in range(1000, 1000 + 2 * batch))
        with connect("127.0.0.1", 4000) as up:
            for offset in (0, batch):
                values = ",".join(f"({i},{v},{code})" for i, v, code in expected[offset:offset + batch])
                rows(up, "INSERT INTO recovery.items VALUES " + values)
        case.wait_for(90, lambda: large_inserts() == expected, interval=1)
        assert request(FEED)["checkpoint_ts"] == saved
        case.wait_for(10, lambda: coordinator_checkpoint(case) == saved, interval=0.2)
        assert metadata(case, "info", NAME)["id"]["id"] == gid
        handles = [4, 1000, 2024, 2025, 3049]
        committed = {key: versions(case, key) for key in handles}
        assert all(len(v) == 1 for v in committed.values()), committed
        assert committed[1000] == committed[2024] and committed[2025] == committed[3049], committed
        owner = request(SERVER + "/api/v2/status")
        assert owner["is_owner"] and owner["pid"] > 1, owner
        os.kill(owner["pid"], signal.SIGKILL)
        case.wait_for(50, lambda: case.call("lsof", "-ti", "tcp:8300", "-sTCP:LISTEN",
                                            check=False) == 1, interval=0.1)
        assert metadata(case, "status", NAME)["checkpoint-ts"] == saved
        assert coordinator_checkpoint(case) == saved
        print("Unpublished SQL commit", gid, saved, before, committed, flush=True)

        # Retain row 4 unmodified so an idempotent physical replay is observable.
        case.sql("BEGIN; UPDATE recovery.items SET v=v+10 WHERE id=2; "
                 "INSERT INTO recovery.items VALUES (5,50,5); COMMIT")
        goal = int(case.timestamp())
        case.server("--logsuffix", "restarted")
        case.wait_for(90, lambda: reached(goal), interval=1)
        case.wait_for(30, lambda: coordinator_checkpoint(case) >= goal, interval=1)
        assert metadata(case, "info", NAME)["id"]["id"] == gid
        assert contents() == ((1, 99, 1), (2, 31, 2), (4, 40, 3), (5, 50, 5)), contents()
        assert large_inserts() == expected
        assert versions(case, 1) == sentinel
        recovered = {key: versions(case, key) for key in handles}
        assert recovered == committed, (committed, recovered)
        print("Recovered SQL commit", goal, contents(), "large rows", len(expected), "MVCC versions", recovered,
              "durable checkpoint", coordinator_checkpoint(case), flush=True)
    case.finish()
