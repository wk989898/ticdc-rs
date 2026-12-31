"""Exercise ordered SQL delivery across three captures and an Owner crash."""

import json
import os
import signal
import time
from urllib.request import urlopen

from cdc_api import Client
from harness import Case
from sql import cdc_tables, connect, endpoint


FEED = "/changefeeds/ordered"
DB = "ordered_transactions"


def query(connection, sql, args=None):
    with connection.cursor() as cursor:
        cursor.execute(sql, args)
        return cursor.fetchall()


def commit(up, *updates):
    up.begin()
    for table, value in updates:
        query(up, f"UPDATE {DB}.{table} SET n=%s WHERE id=1", (value,))
    up.commit()
    start = time.monotonic()
    ts = int(json.loads(query(up, "SELECT @@tidb_last_txn_info")[0][0])["commit_ts"])
    return ts, start


def lock(gate, table):
    query(gate, "BEGIN PESSIMISTIC")
    query(gate, f"SELECT id FROM {DB}.{table} WHERE id=1 FOR UPDATE")


def wait_for(description, probe, timeout=90, interval=0.1):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = probe()
        if result:
            return result
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {description}")


def caught_up(client, ts):
    def ready():
        info = client.request("GET", FEED)
        assert info["state"] != "failed", info
        return info["checkpoint_ts"] >= ts

    wait_for(f"checkpoint >= {ts}", ready)


def subscriptions(capture):
    with urlopen(f"http://{capture['address']}/api/rust/source/subscriptions", timeout=5) as response:
        return json.load(response)


def blocked(down, captures, table, end_ts, commits):
    def applying():
        for capture in captures:
            with urlopen(f"http://{capture['address']}/api/rust/dispatchers", timeout=5) as response:
                items = json.load(response)["items"]
            for item in items:
                if item["state"] != "applying" or item["ts"] != end_ts or item["commits"] != commits:
                    continue
                rows = query(down, "SELECT INFO FROM information_schema.processlist WHERE ID=%s",
                             (item["session_id"],))
                if rows and f"`{DB}`.`{table}`" in (rows[0][0] or ""):
                    return item

    item = wait_for(f"{commits}-commit window blocked on {table}", applying)
    print(f"Blocked on {table} with dispatcher {item}", flush=True)
    return item


def exercise(case, up, down, first, second):
    for connection in (up, down):
        query(connection, f"CREATE DATABASE {DB}")
        for table in "abcd":
            query(connection, f"CREATE TABLE {DB}.{table}(id INT PRIMARY KEY, n INT)")
            query(connection, f"INSERT INTO {DB}.{table} VALUES (1,0)")
    for port in (8300, 8301, 8302):
        case.server("--logsuffix", str(port), "--addr", f"127.0.0.1:{port}")
    client = Client()
    case.wait_for(60, lambda: len(client.request("GET", "/captures")["items"]) == 3, interval=0.5)
    captures = client.request("GET", "/captures")["items"]
    for capture in captures:
        assert subscriptions(capture)["node_store"]["sorter_txn"], "build with --features sorter-txn"
    owner = next(node for node in captures if node["is_owner"])
    workers = [node for node in captures if not node["is_owner"]]
    client = Client(owner["address"])
    client.request("POST", "/changefeeds", {
        "changefeed_id": "ordered",
        "start_ts": int(case.timestamp()),
        "sink_uri": ("mysql://normal:123456@127.0.0.1:3306/?worker-count=8&max-txn-row=1"
                     "&multi-stmt-enable=false&tidb-txn-mode=pessimistic"),
        "replica_config": {"filter": {"rules": [DB + ".*"]}},
    })
    caught_up(client, int(case.timestamp()))
    ids = dict(query(up, "SELECT table_name,tidb_table_id FROM information_schema.tables "
                     "WHERE table_schema=%s", (DB,)))
    for table, worker in zip("ab", workers):
        client.request("POST", FEED + "/move_table", {}, tableID=ids[table], targetNodeID=worker["id"], wait="true")
    caught_up(client, int(case.timestamp()))

    # Accumulate a single batch. T1 spans both workers, T2 blocks on C,
    # and T3 could overtake T2 if independent tables were still parallel.
    client.request("POST", FEED + "/pause", {})
    wait_for("paused feed", lambda: client.request("GET", FEED)["state"] == "stopped")
    lock(first, "b")
    lock(second, "c")
    t1, _ = commit(up, ("a", 1), ("b", 1))
    t2, _ = commit(up, ("c", 2))
    t3, _ = commit(up, ("d", 3))
    t4, _ = commit(up, ("c", 4), ("d", 4))
    assert t1 < t2 < t3 < t4
    # Resume can reuse idle producers immediately. A partial window would
    # block on B before the dispatcher could include the remaining commits.
    wait_for("retained producers resolved through T4", lambda: all(
        producer["resolved"] >= t4
        for capture in captures
        for producer in subscriptions(capture)["shared_producers"]
    ))
    client.request("POST", FEED + "/resume", {})
    batch = blocked(down, captures, "b", t4, 4)
    assert batch["transaction_writer"] == 0, batch
    expected = min(node["id"] for node in captures)
    assert batch["capture"] == expected and set(batch["tables"]) == set(ids.values()), batch

    def snapshot():
        # Read the four business tables at a single downstream snapshot.
        columns = ",".join(f"(SELECT n FROM {DB}.{table} WHERE id=1)" for table in "abcd")
        return query(down, f"SELECT {columns}")[0]

    def check_blocked_checkpoint():
        info = client.request("GET", FEED)
        assert info["checkpoint_ts"] < t1, info

    initial = snapshot()
    assert initial == (0, 0, 0, 0), initial
    check_blocked_checkpoint()
    first.rollback()
    assert blocked(down, captures, "c", t4, 4)["session_id"] == batch["session_id"]
    assert snapshot() == (1, 1, 0, 0)
    check_blocked_checkpoint()

    # Lose the Owner while the ordered window is still in flight.
    status = client.request("GET", "/status")
    assert status["is_owner"], status
    os.kill(status["pid"], signal.SIGKILL)

    def elected():
        for worker in workers:
            candidate = Client(worker["address"])
            if candidate.request("GET", "/status")["is_owner"]:
                return candidate

    client = wait_for("new Owner", elected)
    wait_for("expired Owner lease", lambda: len(client.request("GET", "/captures")["items"]) == 2)
    # T1 reached COMMIT, but the dispatcher could not acknowledge the
    # window while T2 was blocked. A new owner must replay the whole window.
    suffix = blocked(down, workers, "c", t4, 4)
    assert suffix["checkpoint"] < t1 and set(suffix["tables"]) == set(ids.values()), suffix
    assert snapshot() == (1, 1, 0, 0)
    check_blocked_checkpoint()

    # Reuse the two locks to observe each intermediate commit before T4
    # overwrites both values. A final table comparison alone would miss this.
    lock(first, "d")
    second.rollback()
    assert blocked(down, workers, "d", t4, 4)["session_id"] == suffix["session_id"]
    assert snapshot() == (1, 1, 2, 0)
    lock(second, "c")
    first.rollback()
    assert blocked(down, workers, "c", t4, 4)["session_id"] == suffix["session_id"]
    assert snapshot() == (1, 1, 2, 3)
    second.rollback()
    caught_up(client, t4)
    final = snapshot()
    assert final == (1, 1, 4, 4), final

    # A and B continue to advance while C and D are idle. Record visibility
    # latency without tying correctness to a particular TiKV min-ts interval.
    previous = 1
    for n in range(5, 15):
        ts, start = commit(up, ("a", n), ("b", n))

        def visible():
            row = snapshot()
            assert row in ((previous, previous, 4, 4), (n, n, 4, 4)), row
            return row[0] == n

        wait_for(f"atomic visibility of {ts}", visible, interval=0.01)
        print(f"Ordered commit {ts} visible after {(time.monotonic() - start) * 1000:.1f} ms", flush=True)
        previous = n
    caught_up(client, ts)
    metadata = cdc_tables(down)
    assert metadata <= {"ddl_ts_v1"}, metadata


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    with (connect(*endpoint("UP")) as up, connect(*endpoint("DOWN")) as down,
          connect(*endpoint("DOWN")) as first, connect(*endpoint("DOWN")) as second):
        exercise(case, up, down, first, second)
    case.finish()
