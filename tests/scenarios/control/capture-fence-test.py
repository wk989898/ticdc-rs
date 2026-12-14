#!/usr/bin/env python3
"""Fence a live capture with warm SQL bindings and an uncommitted transaction."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time
import urllib.error
import urllib.request

import control_test as c
import shared_sql_target as target

binary = Path(os.environ['CAPTURE_FENCE_BINARY']).resolve()
digest = hashlib.sha256(binary.read_bytes()).hexdigest()
scope = 'fence_' + hashlib.sha256(c.run.name.encode()).hexdigest()[:12]
trace = c.run / 'protocol.jsonl'
checks, resources = [], []
receipt = dict(completed=False, checks=checks, backend=c.label,
               binary=str(binary), binary_sha256=digest)


def request(method, path, body=None, at=c.port):
    req = urllib.request.Request(f'http://127.0.0.1:{at}/api/v2/' + path,
        method=method, data=None if body is None else json.dumps(body).encode(),
        headers={'Content-Type': 'application/json'})
    try:
        response = urllib.request.urlopen(req, timeout=30)
    except urllib.error.HTTPError as error:
        response = error
    raw = response.read()
    value = json.loads(raw) if raw else {}
    assert response.code == 200, (path, response.code, value, c.run)
    return value


def events():
    return [json.loads(line) for line in trace.read_text().splitlines()]


def caught():
    point = int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))

    def ready():
        value = request('GET', 'changefeeds/main')
        assert value['state'] == 'normal', (value, c.run)
        return value['checkpoint_ts'] >= point

    c.wait(ready, 'capture fence source checkpoint', attempts=1800)
    for query in [f'SELECT * FROM {scope}.a ORDER BY id',
                  f'SELECT v,COUNT(*) FROM {scope}.w GROUP BY v ORDER BY v']:
        assert c.sql(query) == c.sql(query, True), (query, c.run)


def deliver(first):
    start = len(events())
    c.sql(f'BEGIN;INSERT INTO {scope}.a VALUES({first},{first});'
          f'INSERT INTO {scope}.w VALUES({first}),({first});COMMIT')
    caught()
    rows = [e for e in events()[start:] if scope in e.get('sql', '')
            and re.match(r'^(REPLACE INTO|INSERT INTO|UPDATE|DELETE FROM)\s+`' + scope + r'`\.', e['sql'])]
    prepares = [e for e in rows if e['kind'] == 'prepare']
    executes = [e for e in rows if e['kind'] == 'execute']
    assert executes and not any(e['kind'] == 'query' for e in rows), (rows, c.run)
    return dict(prepares=len(prepares), execute_ids=sorted({e['server_id'] for e in executes}),
                prepared_ids=sorted({e['server_id'] for e in prepares}))


def move(table, capture):
    request('POST', f'changefeeds/main/move_table?tableID={table}&targetNodeID={capture}&wait=true', {})


def check(message):
    checks.append(message)
    print('PASS:', c.label, 'capture fence', message, flush=True)


try:
    target.start()
    log = open(c.run / 'proxy.log', 'w')
    proxy = subprocess.Popen(['python3', str(c.root / 'tests/scenarios/support/sql_commit_proxy.py'),
        str(17100 + c.offset), str(c.down_port), str(c.run / 'commit-arm'), str(trace)],
        env=dict(c.base, SQL_PROXY_TRACE='1'), stdout=log, stderr=log)
    resources.append((proxy, log))
    c.wait(trace.exists, 'capture fence wire observer')
    ddl = f'CREATE DATABASE {scope};CREATE TABLE {scope}.a(id INT PRIMARY KEY,n INT);CREATE TABLE {scope}.w(v INT)'
    c.sql(ddl)
    c.sql(ddl, True)
    first = c.launch(binary=binary)
    log = open(c.run / 'server-1.log', 'w')
    second = subprocess.Popen([str(binary), 'server', '--listen', f'127.0.0.1:{c.port+1}',
        '--data-dir', str(c.run / 'second'), '--cluster-id', c.cdc_cluster], env=c.base, stdout=log, stderr=log)
    c.servers.append((second, log))

    def two_captures():
        assert second.poll() is None, c.run
        return len(request('GET', 'captures')['items']) == 2

    c.wait(two_captures, 'two live capture registrations')
    captures = request('GET', 'captures')['items']
    target_id = next(v['id'] for v in captures if v['address'].endswith(':' + str(c.port+1)))
    first_id = next(v['id'] for v in captures if v['address'].endswith(':' + str(c.port)))
    uri = re.sub(r':\d+$', ':' + str(17100 + c.offset), c.base['DOWNSTREAM'])
    uri += '?worker-count=1&safe-mode=true&multi-stmt-enable=false&cache-prep-stmts=true&batch-dml-enable=false'
    ids = {name: int(c.sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{scope}' AND table_name='{name}'"))
           for name in ['a', 'w']}
    request('POST', 'changefeeds', dict(changefeed_id='main', sink_uri=uri,
        start_ts=int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK')),
        replica_config=dict(force_replicate=True, filter=dict(rules=[scope + '.*']))))
    for table in ids.values():
        move(table, target_id)
    caught()
    initial = deliver(1)
    warm = deliver(2)
    assert len(initial['prepared_ids']) == 2 and len(initial['execute_ids']) == 1, initial
    assert warm['prepares'] == 0 and warm['execute_ids'] == initial['execute_ids'], (initial, warm)
    receipt['warm_pool'] = dict(initial=initial, subsequent=warm)
    check('successive dispatcher requests reuse both physical bindings and issue no new Prepare')
    for capture in [first_id, target_id]:
        for table in ids.values():
            move(table, capture)
    moved_back = deliver(3)
    assert moved_back['prepares'] == 0 and moved_back['execute_ids'] == initial['execute_ids'], moved_back
    receipt['move_round_trip'] = moved_back
    check('table migration out and back retains the native shared manager pool and its bindings')

    env = dict(os.environ, MYSQL_PWD='ticdc-rs-demo' if c.is_mysql else '')
    log = open(c.run / 'blocker.log', 'w+')
    begin = 'BEGIN' if c.is_mysql else "SET tidb_txn_mode='pessimistic';BEGIN"
    blocker = subprocess.Popen(['mysql', '--unbuffered', '--protocol=tcp', '-h127.0.0.1',
        f'-P{c.down_port}', '-uroot', '-NB', '-e',
        f'SELECT CONNECTION_ID();{begin};SELECT n FROM {scope}.a WHERE id=1 FOR UPDATE;SELECT SLEEP(180)'],
        env=env, stdout=log, stderr=log)
    c.locks.append((blocker, log))

    def locked():
        assert blocker.poll() is None, c.run
        log.seek(0)
        return len(log.read().splitlines()) >= 2

    c.wait(locked, 'real target row lock')
    log.seek(0)
    lock_id = int(log.readline())
    c.lock_connections.append(lock_id)
    blocked_start = len(events())
    point = json.loads(c.sql(f'BEGIN;UPDATE {scope}.a SET n=n+10 WHERE id=1;'
        f'INSERT INTO {scope}.w VALUES(4),(4);COMMIT;SELECT @@tidb_last_txn_info'))['commit_ts']
    data_id = initial['execute_ids'][0]
    processlist = 'processlist' if c.is_mysql else 'cluster_processlist'
    c.wait(lambda: any(e['kind'] == 'execute' and e.get('server_id') == data_id and scope in e.get('sql', '') for e in events()[blocked_start:])
        and c.sql(f"SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={data_id} AND INFO LIKE '%{scope}%'", True) == '1',
        'warm capture data connection is blocked in real DML')
    assert c.sql(f'SELECT n FROM {scope}.a WHERE id=1', True) == '1'
    assert c.sql(f'SELECT COUNT(*) FROM {scope}.w WHERE v=4', True) == '0'
    assert int(c.metadata('main')) < int(point)
    key = f'/tidb/cdc/{c.cdc_cluster}/__cdc_meta__/capture/{target_id}'
    kv = c.etcd_request('range', dict(key=c.encoded(key)))['kvs'][0]
    lease = int(kv['lease'])
    started = time.monotonic()
    req = urllib.request.Request(c.base['PD'] + '/v3/lease/revoke',
        data=json.dumps(dict(ID=str(lease))).encode(), headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(req, timeout=5) as response:
        assert response.status == 200
    c.wait(lambda: second.poll() is not None, 'revoked capture terminates during blocked DML', attempts=150)
    assert second.returncode != 0
    c.wait(lambda: set(initial['prepared_ids']) <= {
        e['server_id'] for e in events() if e['kind'] == 'closed'},
        'both prepared sockets close after capture fencing', attempts=150)
    # Closing a TCP socket does not synchronously interrupt a server-side lock
    # wait. The replacement claims the SQL role and fences the old witness
    # before replay; observe that separately while the row remains locked.
    socket_closed_at = time.monotonic() - started
    pending = [session for session in initial['prepared_ids'] if
        c.sql(f'SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={session}', True) != '0']
    c.wait(lambda: all(c.sql(
        f'SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={session}', True) == '0'
        for session in initial['prepared_ids']),
        'replacement fences the disconnected SQL transaction before replay', attempts=150)
    messages = (c.run / 'server-1.log').read_text()
    required = ['local fence triggered', 'dispatcher orchestrator local fence triggered',
                'stopping dispatcher manager write path', 'server closed']
    assert all(name in messages for name in required), messages[-6000:]
    assert messages.index('server closed') > messages.index('stopping dispatcher manager write path')
    receipt['revocation'] = dict(capture=target_id, pid=second.pid, lease=lease,
        blocked_session=data_id, all_prepared_sessions_closed=initial['prepared_ids'],
        sockets_closed_seconds=socket_closed_at, server_sessions_pending_at_socket_close=pending,
        elapsed_seconds=time.monotonic()-started, exit_code=second.returncode,
        source_commit=int(point), checkpoint_before_unblock=int(c.metadata('main')))
    check('lease revocation cancels blocked DML and drains the active and idle prepared sessions before server exit')
    c.sql(f'KILL {"CONNECTION" if c.is_mysql else "TIDB"} {lock_id}', True)
    c.lock_connections.remove(lock_id)
    blocker.wait(timeout=10)
    caught()
    assert c.sql(f'SELECT COUNT(*) FROM {scope}.w WHERE v=4', True) == '2'
    request('DELETE', 'changefeeds/main')
    c.stop(first)
    check('the remaining capture replays the uncommitted range once, preserving duplicate rows and the atomic checkpoint')
    receipt['completed'] = True
finally:
    c.cleanup()
    for proc, log in reversed(resources):
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=15)
        log.close()
    target.stop()
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest() == digest,
        owned_processes_stopped=all(p.poll() is not None for p, _ in c.servers + resources + c.locks)
            and target.proc is None and target.cid is None)
    if trace.exists():
        receipt['protocol_trace'] = dict(path=str(trace), sha256=hashlib.sha256(trace.read_bytes()).hexdigest())
    (c.run / 'verification.json').write_text(json.dumps(receipt, indent=2) + '\n')
    print('Receipt:', c.run / 'verification.json', flush=True)
