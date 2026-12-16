#!/usr/bin/env python3
"""Check cross-table atomicity and ordered commits with two downstream row locks.

Use a TiDB/TiKV source at PORT_OFFSET and a private shared_sql_target.
Set SERVER_MYSQL=1 and MYSQL_IMAGE for a MySQL target.
"""
import json
import os
import signal
import subprocess
import urllib.error
import urllib.request
import uuid
from pathlib import Path

import control_test as c
import shared_sql_target as target

binary = Path(os.environ.get("ORDERED_BINARY", c.root / "target/debug/ticdc-rs")).resolve()
db = "ordered_" + uuid.uuid4().hex[:12]
feed = "/api/v2/changefeeds/main"


def request(path, body=None, port=c.port):
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}",
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=45) as response:
            return json.loads(response.read() or b"{}")
    except urllib.error.HTTPError as error:
        raise AssertionError((path, error.code, error.read(), c.run)) from error


def checkpoint():
    info = request(feed)
    assert info["state"] != "failed", (info, c.run)
    return info["checkpoint_ts"]


def caught_up():
    point = int(c.sql("BEGIN; SELECT @@tidb_current_ts; ROLLBACK"))
    c.wait(lambda: checkpoint() >= point, "ordered feed catches up")


def lock(table):
    log = (c.run / f"lock-{table}.log").open("w+")
    begin = "BEGIN" if c.is_mysql else "BEGIN PESSIMISTIC"
    proc = subprocess.Popen(
        ["mysql", "--unbuffered", "--protocol=tcp", "-h127.0.0.1", f"-P{c.down_port}",
         "-uroot", "-NB", "-e", f"SELECT CONNECTION_ID(); {begin}; "
         f"SELECT id FROM {db}.{table} WHERE id=1 FOR UPDATE; SELECT SLEEP(180)"],
        env=dict(os.environ, MYSQL_PWD="ticdc-rs-demo" if c.is_mysql else ""),
        stdout=log, stderr=log,
    )
    c.locks.append((proc, log))

    def held():
        assert proc.poll() is None, log.name
        log.seek(0)
        return len(log.readlines()) == 2

    c.wait(held, "hold downstream row lock")
    log.seek(0)
    connection = int(log.readline())
    c.lock_connections.append(connection)
    return connection, proc


def unlock(handle):
    connection, proc = handle
    c.sql(f"KILL {'CONNECTION' if c.is_mysql else 'TIDB'} {connection}", True)
    c.lock_connections.remove(connection)
    proc.wait(timeout=15)


def commit(statements):
    info = c.sql(f"BEGIN; {statements}; COMMIT; SELECT @@tidb_last_txn_info")
    return int(json.loads(info)["commit_ts"])


def blocked(end, table, commits, tables, port=c.port):
    observed = {}
    def applying():
        checkpoint()
        for item in request("/api/rust/dispatchers", port=port)["items"]:
            if item["ts"] == end and item["state"] == "applying":
                assert item["commits"] == commits and len(item["tables"]) == tables, item
                observed.update(item)
                query = c.sql(f"SELECT INFO FROM information_schema.processlist "
                              f"WHERE ID={item['session_id']}", True)
                return f"`{db}`.`{table}`" in query
        return False

    c.wait(applying, f"ordered batch ending at {end} blocked on {table}")
    return observed["session_id"]


def values():
    return c.sql("SELECT " + ",".join(f"(SELECT n FROM {db}.{t} WHERE id=1)" for t in "abcd"), True)


def check_mysql_binlog():
    # Cross two 256-commit window boundaries. Capture every upstream commit
    # TSO and the two row values visible at the corresponding SQL checkpoint.
    request(feed + "/pause", {})
    c.wait(lambda: request(feed)["state"] == "stopped", "pause for multi-window backlog")
    numbers = range(10, 530)
    statements = "".join(
        f"BEGIN; UPDATE {db}.a SET n={n}; UPDATE {db}.b SET n={n}; "
        "COMMIT; SELECT @@tidb_last_txn_info;"
        for n in numbers
    )
    commits = [int(json.loads(line)["commit_ts"])
               for line in c.sql(statements, timeout=90).splitlines()]
    assert len(commits) == len(numbers) and commits == sorted(set(commits))
    c.sql(f"CREATE TABLE {db}.audit(id BIGINT PRIMARY KEY AUTO_INCREMENT, "
          f"ts BIGINT UNSIGNED, a INT, b INT); "
          f"CREATE TRIGGER tidb_cdc.{db} AFTER UPDATE ON tidb_cdc.checkpoints FOR EACH ROW "
          f"INSERT INTO {db}.audit(ts,a,b) SELECT NEW.ts,a.n,b.n "
          f"FROM {db}.a a JOIN {db}.b b USING(id) "
          f"WHERE NEW.feed='{c.key('main')}' AND a.id=1", True)
    try:
        name, pos, *_ = c.sql("SHOW BINARY LOGS", True).splitlines()[-1].split()
        request(feed + "/resume", {})
        caught_up()
        observed = c.sql(f"SELECT ts,a,b FROM {db}.audit ORDER BY id", True)
        stamps = set(commits)
        rows = [tuple(map(int, line.split())) for line in observed.splitlines()]
        assert [row for row in rows if row[0] in stamps] == [
            (ts, n, n) for ts, n in zip(commits, numbers)
        ]

        # The private MySQL target uses row-based binlogging. A trigger alone
        # cannot tell whether multiple checkpoints shared a single COMMIT.
        events = c.sql(f"SHOW BINLOG EVENTS IN '{name}' FROM {pos}", True)
        business = {db + ".a", db + ".b"}
        tables = set()
        count = 0
        for line in events.splitlines():
            if "\tTable_map\t" in line:
                tables.add(line.rsplit("(", 1)[-1].removesuffix(")"))
            elif "\tXid\t" in line:
                if tables & business:
                    assert business <= tables and "tidb_cdc.checkpoints" in tables, tables
                    count += 1
                tables.clear()
        assert count == len(commits), count
        print(f"PASS {count} ordered cross-table MySQL binlog transactions", flush=True)
    finally:
        c.sql(f"DROP TRIGGER IF EXISTS tidb_cdc.{db}", True)


def check_target_schema_change():
    # A is valid at the first commit. Block the second commit on another
    # table, so an out-of-band ALTER of A can finish before the third commit.
    request(feed + "/pause", {})
    c.wait(lambda: request(feed)["state"] == "stopped", "pause before target ALTER")
    gate = lock("d")
    commit(f"UPDATE {db}.a SET n=530")
    second = commit(f"UPDATE {db}.d SET n=530")
    third = commit(f"UPDATE {db}.a SET n=531")
    request(feed + "/resume", {})
    ports = [int(v["address"].rsplit(":", 1)[1]) for v in request("/api/v2/captures")["items"]]

    def executing():
        return any(item["state"] == "applying" and item["ts"] == third
                   and item["commits"] == 3
                   for port in ports for item in request("/api/rust/dispatchers", port=port)["items"])

    c.wait(executing, "three-commit window executing")
    c.wait(lambda: c.sql(f"SELECT n FROM {db}.a WHERE id=1", True) == "530",
           "first commit visible before target ALTER")
    c.sql(f"SET lock_wait_timeout=5; ALTER TABLE {db}.a ADD COLUMN unexpected INT", True)
    unlock(gate)
    c.wait(lambda: request(feed)["state"] == "failed", "schema drift rejects third commit")
    info = request(feed)
    assert "column count mismatch" in str(info), info
    assert values() == "530\t529\t2\t530", values()
    durable = int(c.sql(f"SELECT ts FROM tidb_cdc.checkpoints WHERE feed='{c.key('main')}'", True))
    assert second <= durable < third
    print("PASS ordered target schema change inside a window", flush=True)


def check_remote_lease(witness):
    # Build the subscriptions with all three members. Joining an active feed
    # asynchronously retires its assignment and invalidates the reuse witness.
    request(feed + "/pause", {})
    c.wait(lambda: request(feed)["state"] == "stopped", "pause before adding workers")
    workers = {}
    for port in (c.port + 1, c.port + 2):
        log = (c.run / f"worker-{port}.log").open("w")
        proc = subprocess.Popen(
            [str(binary), "server", "--listen", f"127.0.0.1:{port}",
             "--data-dir", str(c.run / str(port)), "--cluster-id", c.cdc_cluster],
            env=c.base, stdout=log, stderr=log,
        )
        c.servers.append((proc, log))
        workers[port] = proc

    def captures():
        return request("/api/v2/captures")["items"]

    c.wait(lambda: len(captures()) == 3, "three captures registered")
    request(feed + "/resume", {})
    caught_up()
    maintainer = c.info("main")["maintainer_addr"]
    remote = next(v for v in captures() if not v["is_owner"] and v["address"] != maintainer)
    port = int(remote["address"].rsplit(":", 1)[1])
    proc = workers[port]
    table = int(c.sql(f"SELECT tidb_table_id FROM information_schema.tables "
                      f"WHERE table_schema='{db}' AND table_name='a'"))
    request(feed + f"/move_table?tableID={table}&targetNodeID={remote['id']}&wait=true", {})
    caught_up()
    commit(f"UPDATE {db}.a SET n=7")
    caught_up()
    before = c.sql(witness, True)
    gate = lock("b")
    ts = commit(f"UPDATE {db}.a SET n=8; UPDATE {db}.b SET n=8")
    session = blocked(ts, "b", 1, 2, port)
    current = c.sql(witness, True)
    assert before.startswith(f"{session}\t") and current == before, (before, current, session)

    # Keep both TCP connections alive while the executor loses its lease.
    proc.send_signal(signal.SIGSTOP)
    try:
        c.wait(lambda: remote["id"] not in {v["id"] for v in captures()}, "executor lease expires")
        c.wait(lambda: c.sql(f"SELECT COUNT(*) FROM information_schema.processlist "
                             f"WHERE ID={session}", True) == "0",
               "fence suspended executor before MySQL lock timeout", attempts=200)
        assert values() == "7\t4\t2\t4" and checkpoint() < ts
        unlock(gate)
        caught_up()
        assert values() == "8\t8\t2\t4"
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGCONT)
    c.wait(lambda: proc.poll() is not None, "expired executor exits")
    commit(f"UPDATE {db}.a SET n=9; UPDATE {db}.b SET n=9")
    caught_up()
    assert values() == "9\t9\t2\t4"
    print("PASS ordered remote executor lease expiry and recovery", flush=True)


try:
    os.chdir(c.run)
    target.start()
    setup = f"CREATE DATABASE {db};" + "".join(
        f"CREATE TABLE {db}.{t}(id INT PRIMARY KEY,n INT); INSERT INTO {db}.{t} VALUES(1,0);"
        for t in "abcd"
    )
    c.sql(setup)
    c.sql(setup, True)
    server = c.launch(binary=binary)
    c.settle_preflight_visibility()
    uri = c.base["DOWNSTREAM"] + "?worker-count=8&max-txn-row=1&multi-stmt-enable=false"
    if not c.is_mysql:
        # The lock must block the DML itself so processlist identifies the table.
        uri += "&tidb-txn-mode=pessimistic"
    request("/api/v2/changefeeds", {
        "changefeed_id": "main",
        "start_ts": int(c.sql("BEGIN; SELECT @@tidb_current_ts; ROLLBACK")),
        "replica_config": {"filter": {"rules": [db + ".*"]}, "sink": {"transaction_atomicity": "ordered"}},
        "sink_uri": uri,
    })
    caught_up()
    request(feed + "/pause", {})
    c.wait(lambda: request(feed)["state"] == "stopped", "pause before building backlog")
    first, second = lock("b"), lock("c")
    t1 = commit(f"UPDATE {db}.a SET n=1; UPDATE {db}.b SET n=1")
    t2 = commit(f"UPDATE {db}.c SET n=2")
    t3 = commit(f"INSERT INTO {db}.c VALUES(2,3)")
    t4 = commit(f"UPDATE {db}.d SET n=4")
    assert t1 < t2 < t3 < t4
    request(feed + "/resume", {})
    blocked(t4, "b", 4, 4)
    assert values() == "0\t0\t0\t0" and checkpoint() < t1
    c.stop(server, crash=True)
    server = c.launch(binary=binary)
    session = blocked(t4, "b", 4, 4)
    assert values() == "0\t0\t0\t0" and checkpoint() < t1
    unlock(first)
    assert blocked(t4, "c", 4, 4) == session
    assert values() == "1\t1\t0\t0"
    assert c.sql(f"SELECT COUNT(*) FROM {db}.c", True) == "1"
    assert t1 <= int(c.sql(f"SELECT ts FROM tidb_cdc.checkpoints WHERE feed='{c.key('main')}'", True)) < t2
    # Crash inside the same RPC after its first SQL commit. Recovery must
    # send only the uncommitted suffix and leave the first commit intact.
    c.stop(server, crash=True)
    server = c.launch(binary=binary)
    blocked(t4, "c", 3, 2)
    assert values() == "1\t1\t0\t0"
    unlock(second)
    caught_up()
    assert values() == "1\t1\t2\t4"
    assert c.sql(f"SELECT n FROM {db}.c WHERE id=2", True) == "3"
    # Separate windows routed to the same primary reuse the fenced SQL
    # session. Checking the token also detects a fresh claim on the same socket.
    role = f"{c.key('main')}/dispatcher"
    witness = f"SELECT session_id,epoch,HEX(token) FROM tidb_cdc.worker_connections WHERE feed='{role}'"
    commit(f"UPDATE {db}.a SET n=5")
    caught_up()
    held = c.sql(witness, True)
    assert held and len(held.splitlines()) == 1, held
    commit(f"UPDATE {db}.a SET n=6")
    caught_up()
    assert c.sql(witness, True) == held
    assert values() == "6\t1\t2\t4"
    c.sql(f"ALTER TABLE {db}.a ADD COLUMN extra INT DEFAULT 0")
    commit(f"UPDATE {db}.a SET extra=4; UPDATE {db}.b SET n=4")
    caught_up()
    assert c.sql(f"SELECT a.extra,b.n FROM {db}.a JOIN {db}.b USING(id)", True) == "4\t4"
    print(f"PASS {c.label} ordered transactions, restart and DDL", flush=True)
    if c.is_mysql:
        check_remote_lease(witness)
        check_mysql_binlog()
        check_target_schema_change()
finally:
    c.cleanup()
    c.sql(f"DROP DATABASE IF EXISTS {db}")
