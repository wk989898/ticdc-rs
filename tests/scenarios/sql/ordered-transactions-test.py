#!/usr/bin/env python3
"""Check cross-table atomicity and ordered commits with two downstream row locks.

Use a TiDB/TiKV source at PORT_OFFSET and a private shared_sql_target.
Use ORDERED_BINARY for the sorter-txn build. Set TABLE_BINARY to a default
build to also check mixed captures and incompatible restart checkpoints.
Set ORDERED_SINGLE_DISPATCHER=1 with sorter-txn to test one dispatcher with 16 workers.
Set SERVER_MYSQL=1 and MYSQL_IMAGE for a MySQL target.
"""
import json
import os
import re
import signal
import subprocess
import urllib.error
import urllib.request
import uuid
from pathlib import Path

import control_test as c
import shared_sql_target as target

binary = Path(os.environ.get("ORDERED_BINARY", c.root / "target/debug/ticdc-rs")).resolve()
table_binary = Path(os.environ["TABLE_BINARY"]).resolve() if "TABLE_BINARY" in os.environ else None
single = os.environ.get("ORDERED_SINGLE_DISPATCHER") == "1"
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


def lock(table, schema=db):
    log = (c.run / f"lock-{table}.log").open("w+")
    begin = "BEGIN" if c.is_mysql else "BEGIN PESSIMISTIC"
    proc = subprocess.Popen(
        ["mysql", "--unbuffered", "--protocol=tcp", "-h127.0.0.1", f"-P{c.down_port}",
         "-uroot", "-NB", "-e", f"SELECT CONNECTION_ID(); {begin}; "
         f"SELECT id FROM {schema}.{table} WHERE id=1 FOR UPDATE; SELECT SLEEP(180)"],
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


def prepared(stamps, ports=(c.port,)):
    # Repeated keys in this window require cross-range serialization.
    def ready():
        items = sorted((item for port in ports
                        for item in request("/api/rust/dispatchers", port=port)["items"]
                        if "transaction_writer" in item), key=lambda item: item["ts"])
        if len(items) != len(stamps):
            return False
        assert [item["ts"] for item in items] == stamps, items
        assert [item["checkpoint"] for item in items[1:]] == stamps[:-1], items
        assert len({item["transaction_writer"] for item in items}) == len(stamps), items
        assert len({item["capture"] for item in items}) >= min(2, len(ports)), items
        assert all(item["state"] == "receiving" for item in items[1:]), items
        return items[0]["state"] == "applying"

    c.wait(ready, "parallel transaction preparation behind a locked commit")


def parallel_locks(first_session):
    # Two distinct DML statements wait on b and c. A third SQL transaction
    # has written d and is waiting for its commit turn, invisible to readers.
    roles = f"'{c.key('main')}/dispatcher/parallel/%'"

    def concurrent():
        states = c.sql(
            "SELECT p.id, COALESCE(p.info,''), t.trx_rows_modified "
            "FROM information_schema.processlist p "
            "JOIN information_schema.innodb_trx t ON t.trx_mysql_thread_id=p.id "
            "JOIN tidb_cdc.worker_connections w ON w.session_id=p.id "
            f"WHERE w.feed LIKE {roles}", True)
        rows = [line.split("\t") for line in states.splitlines()]
        active = {table: int(sid) for sid, sql, _ in rows for table in 'bc'
                  if f"`{db}`.`{table}`" in sql}
        if len(active) < 2 or not any(not sql and int(n) for _, sql, n in rows):
            return False
        assert active['b'] == first_session and active['c'] != first_session
        print(f"PASS concurrent DML sessions {active}, later DML uncommitted", flush=True)
        return True

    c.wait(concurrent, "independent transactions execute before the first COMMIT", attempts=150)


def check_parallel_retry():
    # Lose a live writer after its successor has actually changed a row.
    # Both transactions must roll back before serial reconciliation.
    request(feed + "/pause", {})
    c.wait(lambda: request(feed)["state"] == "stopped", "pause before SQL session loss")
    gate = lock("b")
    first = commit(f"UPDATE {db}.a SET n=11; UPDATE {db}.b SET n=11")
    commit(f"UPDATE {db}.d SET n=12")
    commit(f"UPDATE {db}.d SET n=13")
    last = commit(f"UPDATE {db}.a SET n=14; UPDATE {db}.b SET n=14")
    name, pos, *_ = c.sql("SHOW BINARY LOGS", True).splitlines()[-1].split()
    wait_for_backlog(last, (c.port,))
    request(feed + "/resume", {})
    session = blocked(last, "b", 4, 3)
    c.wait(lambda: int(c.sql(
        "SELECT COUNT(*) FROM information_schema.innodb_trx t "
        "JOIN tidb_cdc.worker_connections w ON w.session_id=t.trx_mysql_thread_id "
        f"WHERE w.feed LIKE '{c.key('main')}/dispatcher/parallel/%' "
        f"AND t.trx_mysql_thread_id<>{session} AND t.trx_rows_modified>0", True)) == 1,
        "second DML executed behind blocked predecessor", attempts=150)
    assert values() == "1\t1\t2\t4" and checkpoint() < first
    c.sql(f"KILL CONNECTION {session}", True)
    c.wait(lambda: int(c.sql(
        "SELECT COUNT(*) FROM information_schema.innodb_trx t "
        "JOIN tidb_cdc.worker_connections w ON w.session_id=t.trx_mysql_thread_id "
        f"WHERE w.feed LIKE '{c.key('main')}/dispatcher/parallel/%' "
        f"AND t.trx_query LIKE '%`{db}`.`b`%' AND t.trx_mysql_thread_id<>{session}", True)) == 1,
        "replacement writer replays the outstanding prefix")
    assert values() == "1\t1\t2\t4" and checkpoint() < first
    unlock(gate)
    caught_up()
    assert values() == "14\t14\t2\t13"
    for table in "abcd":
        query = f"SELECT * FROM {db}.{table} ORDER BY id"
        assert c.sql(query) == c.sql(query, True), table
    # Verify transaction boundaries, including the two successive d updates.
    assert binlog_transactions(name, pos, "abd") == [{"a", "b"}, {"d"}, {"d"}, {"a", "b"}]
    commit(f"UPDATE {db}.a SET n=1; UPDATE {db}.b SET n=1; UPDATE {db}.d SET n=4")
    caught_up()
    print("PASS parallel SQL session loss, same-key dependencies and replay", flush=True)


def check_mixed_keys():
    # Within one four-transaction range, the key move must wait for the insert.
    # The last transaction needs both the released old key and the new key.
    request(feed + "/pause", {})
    c.wait(lambda: request(feed)["state"] == "stopped", "pause before key moves")
    commit(f"INSERT INTO {db}.a VALUES(10,1); INSERT INTO {db}.b VALUES(10,1)")
    commit(f"INSERT INTO {db}.c VALUES(10,2)")
    commit(f"UPDATE {db}.a SET id=11,n=3 WHERE id=10; DELETE FROM {db}.b WHERE id=10")
    commit(f"INSERT INTO {db}.a VALUES(10,4); UPDATE {db}.a SET n=4 WHERE id=11; "
           f"INSERT INTO {db}.b VALUES(10,4); DELETE FROM {db}.c WHERE id=10")
    name, pos, *_ = c.sql("SHOW BINARY LOGS", True).splitlines()[-1].split()
    request(feed + "/resume", {})
    caught_up()
    assert binlog_transactions(name, pos, "abc") == [
        {"a", "b"}, {"c"}, {"a", "b"}, {"a", "b", "c"}]
    for table in "abc":
        query = f"SELECT * FROM {db}.{table} ORDER BY id"
        assert c.sql(query) == c.sql(query, True), table
    commit(f"DELETE FROM {db}.a WHERE id>=10; DELETE FROM {db}.b WHERE id>=10")
    caught_up()
    print("PASS primary key move, delete, reuse and cross-table order", flush=True)


def check_trigger_fallback():
    # A downstream trigger introduces a read dependency absent from the
    # upstream write set. It must see the earlier change to a.
    request(feed + "/pause", {})
    c.wait(lambda: request(feed)["state"] == "stopped", "pause before trigger test")
    c.sql(f"CREATE TABLE {db}.observed(n INT); "
          f"CREATE TRIGGER {db}.observe_a AFTER INSERT ON {db}.d FOR EACH ROW "
          f"INSERT INTO {db}.observed SELECT n FROM {db}.a WHERE id=1", True)
    try:
        gate = lock("b")
        commit(f"UPDATE {db}.a SET n=21; UPDATE {db}.b SET n=21")
        second = commit(f"INSERT INTO {db}.c VALUES(10,22)")
        for i in range(11, 16):
            commit(f"INSERT INTO {db}.c VALUES({i},{i})")
        last = commit(f"INSERT INTO {db}.d VALUES(10,22)")
        wait_for_backlog(last, (c.port,))
        request(feed + "/resume", {})
        # The trigger on the last transaction must see a committed prefix
        # both within a single range and across four disjoint ranges.
        if single:
            blocked(last, "b", 8, 4)
        else:
            blocked(second, "b", 2, 3)
        assert not c.sql(f"SELECT n FROM {db}.observed", True)
        unlock(gate)
        caught_up()
        assert c.sql(f"SELECT n FROM {db}.observed", True) == "21"
        commit(f"UPDATE {db}.a SET n=1; UPDATE {db}.b SET n=1; "
               f"DELETE FROM {db}.c WHERE id BETWEEN 10 AND 15; DELETE FROM {db}.d WHERE id=10")
        caught_up()
    finally:
        c.sql(f"DROP TRIGGER IF EXISTS {db}.observe_a; DROP TABLE {db}.observed", True)
    print("PASS downstream trigger observes the committed prefix", flush=True)


def values():
    return c.sql("SELECT " + ",".join(f"(SELECT n FROM {db}.{t} WHERE id=1)" for t in "abcd"), True)


def binlog_transactions(name, pos, business):
    events = c.sql(f"SHOW BINLOG EVENTS IN '{name}' FROM {pos}", True)
    tables = set()
    transactions = []
    for line in events.splitlines():
        if "\tTable_map\t" in line:
            tables.add(line.rsplit("(", 1)[-1].removesuffix(")"))
        elif "\tXid\t" in line:
            changed = {t for t in business if db + "." + t in tables}
            if changed:
                assert "tidb_cdc.checkpoints" not in tables, tables
                transactions.append(changed)
            tables.clear()
    return transactions


def wait_for_backlog(end, ports):
    # A paused feed can reattach to an idle producer immediately. Give each
    # retained producer the complete window before measuring SQL parallelism.
    def ready():
        return all(producer["resolved"] >= end
                   for port in ports
                   for producer in request("/api/rust/source/subscriptions", port=port)["shared_producers"])

    c.wait(ready, "retained source ranges resolved through the test window")


def check_dispatcher_overlap(server, ports):
    # Block T1 and T5. They are on lanes 0 and 4 of one dispatcher, or
    # the leaders of the first two ranges. The remaining 14 SQL transactions
    # must execute while all writes are still invisible to other sessions.
    dispatchers = 1 if single else 4
    width = 16 // dispatchers
    request(feed + "/pause", {})
    c.wait(lambda: request(feed)["state"] == "stopped", "pause before disjoint ranges")
    initial = values()
    first, second = lock("b"), lock("c")
    sql = [
        f"UPDATE {db}.a SET n=71 WHERE id=1; UPDATE {db}.b SET n=71 WHERE id=1",
        f"INSERT INTO {db}.d VALUES(12,72)",
        f"INSERT INTO {db}.b VALUES(15,73)",
        f"INSERT INTO {db}.a(id,n) VALUES(14,74)",
        f"UPDATE {db}.c SET n=75 WHERE id=1",
        f"INSERT INTO {db}.d VALUES(16,76)",
        f"INSERT INTO {db}.c VALUES(17,77)",
        f"INSERT INTO {db}.b VALUES(18,78); INSERT INTO {db}.c VALUES(18,78)",
    ]
    sql.extend(f"INSERT INTO {db}.d VALUES({i},{60 + i})" for i in range(19, 27))
    # A 17th transaction makes the ranges 4/4/4/5. T14 inserts id=24,
    # so only the last dispatcher has a dependency. The same 16 sessions
    # must stage even while the first two ranges are blocked.
    repeated = not single and len(ports) > 1
    if repeated:
        sql.append(f"UPDATE {db}.d SET n=107 WHERE id=24")
    stamps = [commit(statement) for statement in sql]
    assert stamps == sorted(set(stamps))
    wait_for_backlog(stamps[-1], ports)
    name, pos, *_ = c.sql("SHOW BINARY LOGS", True).splitlines()[-1].split()
    request(feed + "/resume", {})

    def active():
        items = sorted((item for port in ports
                        for item in request("/api/rust/dispatchers", port=port)["items"]
                        if "transaction_writer" in item), key=lambda item: item["ts"])
        if len(items) != dispatchers or not all(i["state"] == "applying" for i in items):
            return False
        ends = [stamps[i * len(stamps) // dispatchers - 1] for i in range(1, dispatchers + 1)]
        assert [i["ts"] for i in items] == ends, items
        assert {i["transaction_writer"] for i in items} == set(range(dispatchers))
        assert len({i["capture"] for i in items}) == min(len(ports), dispatchers)
        if not all(i.get("transaction_lane_budget") == width for i in items):
            return False
        sessions = c.sql(
            "SELECT t.trx_mysql_thread_id,t.trx_rows_modified,t.trx_state,"
            "SUBSTRING_INDEX(w.feed,'/',-1) "
            "FROM information_schema.innodb_trx t "
            "JOIN tidb_cdc.worker_connections w ON w.session_id=t.trx_mysql_thread_id "
            f"WHERE w.feed LIKE '{c.key('main')}/dispatcher/parallel/%'", True)
        rows = [line.split("\t") for line in sessions.splitlines()]
        if len(rows) != 16 or sum(state == 'LOCK WAIT' for _, _, state, _ in rows) != 2:
            return False
        if any(int(n) == 0 for _, n, state, _ in rows if state != 'LOCK WAIT'):
            return False
        assert len({sid for sid, _, _, _ in rows}) == 16
        assert {int(role) for _, _, _, role in rows} == {
            writer + lane * 4 for writer in range(dispatchers) for lane in range(width)}
        waiting = {int(sid): int(role) for sid, _, state, role in rows if state == 'LOCK WAIT'}
        if single:
            assert waiting[items[0]["session_id"]] == 0 and set(waiting.values()) == {0, 16}
        else:
            assert set(waiting) == {i["session_id"] for i in items[:2]}, (items, rows)
        print(f"PASS {dispatchers} x {width} on {len(ports)} capture(s), "
              "16 concurrent SQL transactions with 2 locked and 14 staged", flush=True)
        return True

    def inserts():
        return c.sql("SELECT " + ",".join(
            f"(SELECT COUNT(*) FROM {db}.{t} WHERE id>=12)" for t in "abcd"), True)

    c.wait(active, "16 concurrent SQL transactions", attempts=200)
    assert values() == initial and inserts() == "0\t0\t0\t0" and checkpoint() < stamps[0]
    if len(ports) == 1:
        c.stop(server, crash=True)
        server = c.launch(binary=binary)
        c.wait(active, "fenced dispatcher restart with a blocked predecessor", attempts=200)
        assert values() == initial and inserts() == "0\t0\t0\t0" and checkpoint() < stamps[0]
    unlock(first)
    c.wait(lambda: inserts() == "1\t1\t0\t1", "only T1 through T4 can commit")
    assert checkpoint() < stamps[4]
    assert values().split() == ["71", "71", *initial.split()[2:]]
    assert inserts() == "1\t1\t0\t1"
    unlock(second)
    caught_up()
    assert binlog_transactions(name, pos, "abcd") == [
        set(part) for part in ("ab", "d", "b", "a", "c", "d", "c", "bc")] + [{"d"}] * (9 if repeated else 8)
    if repeated:
        assert c.sql(f"SELECT n FROM {db}.d WHERE id=24", True) == "107"
        print("PASS repeated key in the last range preserves cross-dispatcher overlap", flush=True)
    for table in "abcd":
        query = f"SELECT * FROM {db}.{table} ORDER BY id"
        assert c.sql(query) == c.sql(query, True), table
    restore = [f"UPDATE {db}.{t} SET n={n} WHERE id=1" for t, n in zip("abcd", initial.split())]
    commit("; ".join(restore + [f"DELETE FROM {db}.{t} WHERE id>=12" for t in "abcd"]))
    caught_up()
    assert values() == initial
    print("PASS disjoint ranges commit in source order with identical rows", flush=True)
    return server


def dml_binlog(name, pos):
    log = subprocess.check_output([
        "mysqlbinlog", "--read-from-remote-server", "-uroot", "-h127.0.0.1",
        f"-P{c.down_port}", "--base64-output=decode-rows", "-v",
        f"--start-position={pos}", name,
    ], env=dict(os.environ, MYSQL_PWD="ticdc-rs-demo"))
    for table in (b"checkpoints", b"span_checkpoints", b"dml_commits", b"synced_status"):
        assert b"`tidb_cdc`.`" + table + b"`" not in log, table
    return log


def check_shared_readers(source, slow):
    # Pin the first commit in the default reader. A second reader can
    # join at that commit even after the producer has published past it.
    target_db = source + "_reader"
    table_id = int(c.sql(f"SELECT tidb_table_id FROM information_schema.tables "
                         f"WHERE table_schema='{source}' AND table_name='t'"))
    c.sql(f"CREATE DATABASE {target_db}; CREATE TABLE {target_db}.t LIKE {source}.t; "
          f"INSERT INTO {target_db}.t SELECT * FROM {source}.t", True)

    def producers():
        return [p for p in request("/api/rust/source/subscriptions")["shared_producers"]
                if any(span["table_id"] == table_id for span in p["spans"])]

    gate = lock("t", source)
    fast = "/api/v2/changefeeds/reader"
    try:
        start = commit(f"UPDATE {source}.t SET n=100 WHERE id=1")
        c.wait(lambda: any(p["pinned_intervals"] and p["resolved"] >= start for p in producers()),
               "default reader holds the first interval")
        c.sql(f"UPDATE {target_db}.t SET n=100 WHERE id=1", True)
        request("/api/v2/changefeeds", {
            "changefeed_id": "reader",
            "start_ts": start,
            "replica_config": {
                "filter": {"rules": [source + ".*"]},
                "sink": {"dispatchers": [{
                    "matcher": [source + ".*"], "target-schema": target_db, "target-table": "{table}",
                }]},
            },
            "sink_uri": c.base["DOWNSTREAM"] + "?worker-count=16",
        })
        c.wait(lambda: request(fast)["checkpoint_ts"] > start, "second reader initialized")
        shared = producers()
        assert len(shared) == 1 and len(shared[0]["subscribers"]) == 2, shared
        end = commit(f"UPDATE {source}.t SET n=101 WHERE id=1")
        c.wait(lambda: request(fast)["checkpoint_ts"] >= end, "second reader advances independently")
        assert request(slow)["checkpoint_ts"] < start
        assert c.sql(f"SELECT n FROM {source}.t WHERE id=1", True) == "2"
        assert c.sql(f"SELECT n FROM {target_db}.t WHERE id=1", True) == "101"
    finally:
        unlock(gate)
    c.wait(lambda: request(slow)["checkpoint_ts"] >= end, "default reader catches up")
    c.wait(lambda: all(not p["pinned_intervals"] for p in producers()), "release both readers")
    query = "SELECT * FROM {}.t ORDER BY id"
    assert c.sql(query.format(source)) == c.sql(query.format(source), True) == c.sql(query.format(target_db), True)
    request(fast + "/pause", {})
    c.wait(lambda: request(fast)["state"] == "stopped", "pause second reader")
    print("PASS independent table-mode readers on one raw source", flush=True)


def check_default_progress():
    # Exercise the default scheduler independently of ordered mode. Leave the
    # SQL barrier at creation while the Coordinator passes an idle interval.
    source = db + "_default"
    ddl = f"CREATE DATABASE {source}; CREATE TABLE {source}.t(id INT PRIMARY KEY, n INT)"
    c.sql(ddl)
    c.sql(ddl, True)
    path = "/api/v2/changefeeds/postflush"
    start = int(c.sql("BEGIN; SELECT @@tidb_current_ts; ROLLBACK"))
    request("/api/v2/changefeeds", {
        "changefeed_id": "postflush",
        "start_ts": start,
        "replica_config": {"filter": {"rules": [source + ".*"]}},
        "sink_uri": c.base["DOWNSTREAM"] + "?worker-count=16",
    })
    c.wait(lambda: request(path)["checkpoint_ts"] > start, "default feed ready")
    name, pos, *_ = c.sql("SHOW BINARY LOGS", True).splitlines()[-1].split()
    c.sql("".join(f"INSERT INTO {source}.t VALUES({n},0);" for n in range(32)))
    c.sql(f"UPDATE {source}.t SET n=id+1; DELETE FROM {source}.t WHERE id=2")
    end = int(c.sql("BEGIN; SELECT @@tidb_current_ts; ROLLBACK"))
    c.wait(lambda: request(path)["checkpoint_ts"] >= end, "default feed confirmed")
    query = f"SELECT * FROM {source}.t ORDER BY id"
    assert c.sql(query) == c.sql(query, True)
    assert f"`{source}`.`t`".encode() in dml_binlog(name, pos)
    check_shared_readers(source, path)
    request(path + "/pause", {})
    c.wait(lambda: request(path)["state"] == "stopped", "pause default feed")
    print("PASS default DML and idle progress without SQL checkpoints", flush=True)


def check_single_table_commits():
    # The legacy single-table API bypasses catalog dispatch. Queue updates to
    # the same key so compaction across commits would be visible in the binlog.
    table = db + ".legacy"
    c.sql(f"CREATE TABLE {table}(id INT PRIMARY KEY, n INT); INSERT INTO {table} VALUES(1,0)")
    c.api("POST", body={"changefeed_id": "legacy", "table": table}, expected=201)
    c.wait(lambda: c.info("legacy")["snapshot_done"], "legacy snapshot")
    c.api("POST", "/legacy/pause")
    c.wait(lambda: c.info("legacy")["state"] == "stopped", "legacy feed paused")
    count = 32
    c.sql("".join(f"UPDATE {table} SET n={n} WHERE id=1;" for n in range(1, count + 1)))
    end = int(c.sql("BEGIN; SELECT @@tidb_current_ts; ROLLBACK"))
    name, pos, *_ = c.sql("SHOW BINARY LOGS", True).splitlines()[-1].split()
    c.api("POST", "/legacy/resume")
    c.wait(lambda: c.info("legacy")["checkpoint_tso"] >= end, "legacy ordered backlog")
    assert c.sql(f"SELECT n FROM {table}", True) == str(count)
    commits = binlog_transactions(name, pos, ["legacy"])
    assert commits == [{"legacy"}] * count, commits
    c.api("DELETE", "/legacy")
    c.sql(f"DROP TABLE {table}")
    c.sql(f"DROP TABLE {table}", True)
    print(f"PASS {count} distinct SQL commits through the single-table API", flush=True)


def check_mysql_binlog():
    # Cross two 256-commit window boundaries. Capture every upstream commit
    # TSO and verify its unique pair of row values in the MySQL binlog.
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
    name, pos, *_ = c.sql("SHOW BINARY LOGS", True).splitlines()[-1].split()
    request(feed + "/resume", {})
    caught_up()
    transactions = binlog_transactions(name, pos, "ab")
    assert transactions == [{"a", "b"}] * len(commits), len(transactions)
    # Include the idle resolved interval. A separate SQL checkpoint transaction
    # per window would escape the business-transaction check above.
    # mysqlbinlog also prints binary session tokens. Parse the ASCII row
    # headers directly, without decoding arbitrary bytes as UTF-8.
    log = dml_binlog(name, pos)
    # Safe-mode replay can encode REPLACE as either INSERT or UPDATE.
    pattern = re.compile(
        rb"### (?:INSERT INTO|UPDATE) `" + db.encode() + rb"`\.`([ab])`\n"
        rb"(?:### WHERE\n(?:###   @.*\n)+)?### SET\n###   @1=1\n###   @2=(\d+)")
    pairs = [sorted(pattern.findall(chunk)) for chunk in log.split(b"COMMIT/*!*/;")]
    assert [pair for pair in pairs if pair] == [
        [(b"a", str(n).encode()), (b"b", str(n).encode())] for n in numbers
    ]
    print(f"PASS {len(commits)} ordered MySQL commits without SQL checkpoints", flush=True)


def check_target_schema_change():
    # Lock a different table during the second commit so the target definition
    # validated by the first commit can change before the third.
    request(feed + "/pause", {})
    c.wait(lambda: request(feed)["state"] == "stopped", "pause before target ALTER")
    gate = lock("d")

    def update(n):
        sql = f"UPDATE {db}.a SET n={n}"
        sql += f"; UPDATE {db}.b SET n={n}"
        return commit(sql)

    update(530)
    second = commit(f"UPDATE {db}.d SET n=530")
    # Depend on the second commit to keep the third from pinning b early.
    third = commit(f"UPDATE {db}.a SET n=531; UPDATE {db}.b SET n=531; "
                    f"UPDATE {db}.d SET n=531")
    if not single:
        # Put the three commits on the same dispatcher, then queue three
        # other ranges that must not pass the failing third commit.
        later = [commit(f"UPDATE {db}.c SET n={n} WHERE id=1") for n in range(532, 541)]
    ports = [int(v["address"].rsplit(":", 1)[1]) for v in request("/api/v2/captures")["items"]]
    wait_for_backlog(later[-1] if not single else third, ports)
    request(feed + "/resume", {})

    def executing():
        return any(item["state"] == "applying" and item["ts"] == third
                   and item["commits"] == 3
                   for port in ports for item in request("/api/rust/dispatchers", port=port)["items"])

    if not single:
        prepared([third, *later[2::3]], ports)
    else:
        c.wait(executing, "three-commit window executing")
    c.wait(lambda: c.sql(f"SELECT n FROM {db}.a WHERE id=1", True) == "530",
           "first commit visible before target ALTER")
    # Change a previously validated definition while the predecessor is blocked.
    changed = "b"
    c.sql(f"SET lock_wait_timeout=5; ALTER TABLE {db}.{changed} ADD COLUMN unexpected INT", True)
    unlock(gate)
    c.wait(lambda: request(feed)["state"] == "failed", "schema drift rejects third commit")
    info = request(feed)
    assert "column count mismatch" in str(info), info
    assert values() == "530\t530\t2\t530", values()
    assert info["checkpoint_ts"] < third
    print("PASS ordered target schema change inside a window", flush=True)


def add_workers():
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
    return workers, captures


def check_remote_lease(workers, captures):
    # Small windows rotate transaction writers. Block a complete cross-table
    # commit on an executor that owns neither the coordinator nor the maintainer.
    maintainer = c.info("main")["maintainer_addr"]
    remote = next(v for v in captures() if not v["is_owner"] and v["address"] != maintainer)
    port = int(remote["address"].rsplit(":", 1)[1])
    proc = workers[port]
    for n in range(7, 11):
        initial = values()
        gate = lock("b")
        ts = commit(f"UPDATE {db}.a SET n={n}; UPDATE {db}.b SET n={n}")

        def writer():
            return next((item for at in (c.port, *workers)
                         for item in request("/api/rust/dispatchers", port=at)["items"]
                         if item["ts"] == ts and item["state"] == "applying"), None)

        c.wait(writer, "blocked transaction writer")
        if writer()["capture"] == remote["id"]:
            break
        unlock(gate)
        caught_up()
    else:
        raise AssertionError("short transaction windows did not rotate to the remote executor")
    session = blocked(ts, "b", 1, 2, port)
    proc.send_signal(signal.SIGSTOP)
    try:
        c.wait(lambda: remote["id"] not in {v["id"] for v in captures()}, "executor lease expires")
        c.wait(lambda: c.sql(f"SELECT COUNT(*) FROM information_schema.processlist "
                             f"WHERE ID={session}", True) == "0",
               "fence suspended executor before MySQL lock timeout", attempts=200)
        assert values() == initial and checkpoint() < ts
        unlock(gate)
        caught_up()
        assert values().split()[:2] == [str(n), str(n)]
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGCONT)
    c.wait(lambda: proc.poll() is not None, "expired executor exits")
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
    if c.is_mysql and table_binary:
        table = dict(directory=c.run / "table-state", cluster_id=c.cdc_cluster + "-table")
        server = c.launch(**table, binary=table_binary)
        c.settle_preflight_visibility()
        assert request("/api/rust/source/subscriptions")["node_store"]["sorter_txn"] is False
        check_default_progress()
        c.stop(server)
        c.launch(**table, binary=binary, expect_success=False)
        assert "requires a binary built without the sorter-txn feature" in Path(c.servers[-1][1].name).read_text()
        print("PASS table checkpoints cannot silently switch to ordered mode", flush=True)
    server = c.launch(binary=binary)
    c.settle_preflight_visibility()
    assert request("/api/rust/source/subscriptions")["node_store"]["sorter_txn"] is True
    if table_binary:
        c.launch(binary=table_binary, at=c.port + 1, directory=c.run / "wrong-mode",
                 expect_success=False)
        assert "same sorter-txn build feature" in Path(c.servers[-1][1].name).read_text()
        print("PASS incompatible capture rejected before registration", flush=True)
    if c.is_mysql:
        check_single_table_commits()
    workers = 16 if c.is_mysql else 8
    uri = c.base["DOWNSTREAM"] + f"?worker-count={workers}&max-txn-row=1"
    if single:
        uri += "&transaction-dispatcher-count=1"
    if not c.is_mysql:
        uri += "&multi-stmt-enable=false"
    if not c.is_mysql:
        # The lock must block the DML itself so processlist identifies the table.
        uri += "&tidb-txn-mode=pessimistic"
    request("/api/v2/changefeeds", {
        "changefeed_id": "main",
        "start_ts": int(c.sql("BEGIN; SELECT @@tidb_current_ts; ROLLBACK")),
        "replica_config": {"filter": {"rules": [db + ".*"]}},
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
    wait_for_backlog(t4, (c.port,))
    request(feed + "/resume", {})
    batch = (t4, "b", 4, 4)
    session = blocked(*batch)
    subscriptions = request("/api/rust/source/subscriptions")
    store = subscriptions["node_store"]
    assert store["local_source_rows"] > 0, store
    assert any(item.get("local_reader") for item in subscriptions["items"]), subscriptions
    assert any(p["pinned_intervals"] for p in subscriptions["shared_producers"]), subscriptions
    assert store["local_dispatches"] > 0 and store["active_namespaces"] > 1, store
    state = c.run / "state"
    engines = list(state.rglob("rocksdb/*/CURRENT")) + list(state.rglob("events.redb"))
    assert store["db_count"] == (4 if store["backend"] == "rocksdb" else 1), store
    assert len(engines) == store["db_count"], engines
    assert all(path.is_relative_to(state / "event-store") for path in engines), engines
    print("PASS local ordered dispatch reads the capture's shared event store", flush=True)
    if c.is_mysql:
        parallel_locks(session)
    assert values() == "0\t0\t0\t0" and checkpoint() < t1
    c.stop(server, crash=True)
    server = c.launch(binary=binary)
    session = blocked(*batch)
    assert values() == "0\t0\t0\t0" and checkpoint() < t1
    if c.is_mysql:
        parallel_locks(session)
    unlock(first)
    if c.is_mysql:
        c.wait(lambda: values() == "1\t1\t0\t0", "first transaction visible atomically")
    else:
        assert blocked(t4, "c", 4, 4) == session
    assert values() == "1\t1\t0\t0"
    assert c.sql(f"SELECT COUNT(*) FROM {db}.c", True) == "1"
    assert checkpoint() < t2
    # A crash after a partial window may replay the already visible first
    # commit. The Coordinator must never skip the blocked transaction.
    c.stop(server, crash=True)
    server = c.launch(binary=binary)
    if c.is_mysql:
        # T2 may now be on an auxiliary connection while T1 replays.
        c.wait(lambda: int(c.sql(
            "SELECT COUNT(*) FROM information_schema.innodb_trx "
            f"WHERE trx_state='LOCK WAIT' AND trx_query LIKE '%`{db}`.`c`%'", True)) == 1,
            "restarted writer reaches the blocked transaction")
    else:
        blocked(t4, "c", 4, 4)
    assert checkpoint() < t2
    assert values() == "1\t1\t0\t0"
    unlock(second)
    caught_up()
    assert values() == "1\t1\t2\t4"
    assert c.sql(f"SELECT n FROM {db}.c WHERE id=2", True) == "3"
    if c.is_mysql:
        check_parallel_retry()
        check_mixed_keys()
        check_trigger_fallback()
        server = check_dispatcher_overlap(server, (c.port,))
    for value in (5, 6):
        commit(f"UPDATE {db}.a SET n={value}")
        caught_up()
    assert values() == "6\t1\t2\t4"
    c.sql(f"ALTER TABLE {db}.a ADD COLUMN extra INT DEFAULT 0")
    commit(f"UPDATE {db}.a SET extra=4; UPDATE {db}.b SET n=4")
    caught_up()
    assert c.sql(f"SELECT a.extra,b.n FROM {db}.a JOIN {db}.b USING(id)", True) == "4\t4"
    print(f"PASS {c.label} ordered transactions, restart and DDL", flush=True)
    if c.is_mysql:
        workers, captures = add_workers()
        request(feed + "/resume", {})
        caught_up()
        server = check_dispatcher_overlap(server, (c.port, *workers))
        if not single:
            check_remote_lease(workers, captures)
        check_mysql_binlog()
        check_target_schema_change()
finally:
    c.cleanup()
    c.sql(f"DROP DATABASE IF EXISTS {db}")
