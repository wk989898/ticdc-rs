#!/usr/bin/env python3
"""Trace actual DDL, job metadata and DML across separate persistent pools."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import urllib.error
import urllib.request

import control_test as c
import shared_sql_target as target

binary = Path(os.environ['SQL_CONTROL_BINARY']).resolve()
digest = hashlib.sha256(binary.read_bytes()).hexdigest()
expected = int(os.environ.get('SQL_CONTROL_EXPECT_CAPACITY', '4'))
assert expected in [1, 4]
scope = 'ctl_' + hashlib.sha256(c.run.name.encode()).hexdigest()[:12]
trace = c.run / 'protocol.jsonl'
checks, resources = [], []
receipt = dict(completed=False, checks=checks, backend=c.label,
    binary=str(binary), binary_sha256=digest, expected_capacity=expected)
c.base['TICDC_RS_FAILPOINTS'] = 'ticdc-rs/sql/MySQLSinkForceSingleConnection=return(true)' if expected == 1 else ''


def request(method, path, body=None):
    req = urllib.request.Request(f'http://127.0.0.1:{c.port}/api/v2/' + path,
        method=method, data=None if body is None else json.dumps(body).encode(),
        headers={'Content-Type': 'application/json'})
    try:
        response = urllib.request.urlopen(req, timeout=45)
    except urllib.error.HTTPError as error:
        response = error
    value = json.load(response)
    assert response.code == 200, (path, response.code, value, c.run)
    return value


def caught():
    point = int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    def ready():
        value = request('GET', 'changefeeds/main')
        assert value['state'] == 'normal', (value, c.run)
        return value['checkpoint_ts'] >= point
    c.wait(ready, 'control pool source barrier', attempts=1800)
    for query in [f'SELECT * FROM {scope}.t ORDER BY id',
                  f'SELECT v,COUNT(*) FROM {scope}.w GROUP BY v ORDER BY v']:
        assert c.sql(query) == c.sql(query, True), (query, c.run)


def events():
    return [json.loads(line) for line in trace.read_text().splitlines()]


def alter(column, value):
    start = len(events())
    c.sql(f'ALTER TABLE {scope}.t ADD COLUMN {column} INT DEFAULT {value}')
    caught()
    rows = events()[start:]
    ddl = [e for e in rows if e['kind'] == 'query' and e.get('sql', '').startswith('/*ticdc-rs:')
        and 'ALTER TABLE' in e['sql'] and scope in e['sql']]
    assert len(ddl) == 1, (ddl, c.run)
    server = ddl[0]['server_id']
    metadata = [e for e in rows if e['kind'] == 'query' and re.match(
        r'^(INSERT INTO tidb_cdc\.ddl_jobs|UPDATE tidb_cdc\.ddl_jobs SET (submitted|done))', e.get('sql', ''))]
    if not c.is_mysql:
        assert len(metadata) >= 3 and {e['server_id'] for e in metadata} == {server}, (metadata, ddl, c.run)
    assert not any(e['kind'] == 'prepare' and e['server_id'] == server for e in rows)
    return dict(column=column, server_id=server, query=ddl[0]['sql'], job_metadata_writes=len(metadata))


def check(text):
    checks.append(text)
    print('PASS:', c.label, 'control DDL', text, flush=True)


try:
    target.start()
    log = open(c.run / 'proxy.log', 'w')
    proxy = subprocess.Popen(['python3', str(c.root / 'tests/scenarios/support/sql_commit_proxy.py'),
        str(17100 + c.offset), str(c.down_port), str(c.run / 'commit-arm'), str(trace)],
        env=dict(c.base, SQL_PROXY_TRACE='1'), stdout=log, stderr=log)
    resources.append((proxy, log))
    c.wait(trace.exists, 'DDL wire observer')
    ddl = f'CREATE DATABASE {scope};CREATE TABLE {scope}.t(id INT PRIMARY KEY,n INT);CREATE TABLE {scope}.w(v INT)'
    c.sql(ddl)
    c.sql(ddl, True)
    server = c.launch(binary=binary)
    uri = re.sub(r':\d+$', ':' + str(17100 + c.offset), c.base['DOWNSTREAM'])
    uri += '?worker-count=1&cache-prep-stmts=true&multi-stmt-enable=false&batch-dml-enable=false&safe-mode=true'
    request('POST', 'changefeeds', dict(changefeed_id='main', sink_uri=uri,
        start_ts=int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK')),
        replica_config=dict(force_replicate=True, filter=dict(rules=[scope + '.*']))))
    c.sql(f'BEGIN;INSERT INTO {scope}.t VALUES(1,10);INSERT INTO {scope}.w VALUES(1),(1);COMMIT')
    caught()
    data_ids = {e['server_id'] for e in events() if e['kind'] == 'prepare' and scope in e.get('sql', '')}
    assert len(data_ids) == 2, (data_ids, c.run)
    first, second = alter('c', 7), alter('d', 8)
    assert first['server_id'] == second['server_id'] and first['server_id'] not in data_ids, (first, second, data_ids)
    receipt['initial'] = dict(data_prepared_sessions=sorted(data_ids), ddl=[first, second])
    check('successive real DDL requests reuse one control session distinct from both DML prepared sessions')
    check('DDL admission and job metadata use ordinary queries on the leased control connection with no Prepare')
    messages = '\n'.join(Path(log.name).read_text() for _, log in c.servers)
    capacities = list(map(int, re.findall(r'SQL control pool initialized capacity=(\d+)', messages)))
    assert capacities and set(capacities) == {expected}, (capacities, c.run)
    receipt['runtime_capacities'] = capacities
    check('the running dispatcher constructs the independent native control capacity without narrowing worker-plus-one DML')
    witnesses = c.sql("SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE CAST(feed AS CHAR) LIKE '%/ddl/%' AND IS_USED_LOCK(CONCAT('ticdc-rs-session:',LEFT(SHA2(token,256),40))) IS NOT NULL", True)
    assert witnesses == '0', (witnesses, c.run)
    check('successful pooled DDL releases each role witness before its socket returns idle')
    processlist = 'processlist' if c.is_mysql else 'cluster_processlist'
    assert c.sql(f'SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID IN (' + ','.join(map(str, data_ids)) + ')', True) == '2', (data_ids, c.run)
    start = len(events())
    c.sql(f'BEGIN;UPDATE {scope}.t SET n=n+1 WHERE id=1;INSERT INTO {scope}.w VALUES(2),(2);COMMIT')
    caught()
    weak_prepares = [e for e in events()[start:] if e['kind']=='prepare' and f'`{scope}`.`w`' in e.get('sql','')]
    assert not weak_prepares, (weak_prepares, c.run)
    receipt['data_bindings_survive_ddl'] = dict(server_ids=sorted(data_ids), weak_table_new_prepares=0)
    check('successful DDL returns the data connection, retaining both physical bindings and unchanged weak-table statements')
    c.sql(f'KILL {"CONNECTION" if c.is_mysql else "TIDB"} {first["server_id"]}', True)
    reconnected = alter('k', 6)
    assert reconnected['server_id'] != first['server_id'], (first, reconnected)
    receipt['reconnected'] = reconnected
    retry_messages = '\n'.join(Path(log.name).read_text() for _, log in c.servers)
    receipt['idle_kill_catalog_retries'] = [line for line in retry_messages.splitlines() if 'catalog retry' in line and 'durable checkpoint' in line]
    assert re.findall(r'SQL control pool initialized capacity=(\d+)', retry_messages) == [str(expected)], retry_messages[-6000:]
    check('a killed idle control socket is replaced while exactly one user DDL executes and committed rows remain exact')
    c.sql(f'BEGIN;UPDATE {scope}.t SET n=n+1 WHERE id=1;INSERT INTO {scope}.w VALUES(3),(3);COMMIT')
    caught()
    prepared_ids = {e['server_id'] for e in events() if e['kind']=='prepare' and scope in e.get('sql','')}
    live_data_ids = {server_id for server_id in prepared_ids if c.sql(f'SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={server_id}',True)=='1'}
    assert len(live_data_ids)==2,(live_data_ids,c.run)
    receipt['data_sessions_before_pause'] = sorted(live_data_ids)
    request('POST', 'changefeeds/main/pause', {})
    retired = live_data_ids | {first['server_id'], reconnected['server_id']}
    c.wait(lambda: c.sql(f'SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID IN (' + ','.join(map(str, retired)) + ')', True) == '0',
        'retired data and control sessions close')
    check('pausing retires the manager data and control pools and closes their actual SQL sessions')
    request('POST', 'changefeeds/main/resume', {})
    resumed = alter('e', 9)
    assert resumed['server_id'] not in retired, (resumed, retired)
    c.sql(f'BEGIN;UPDATE {scope}.t SET n=n+1 WHERE id=1;INSERT INTO {scope}.w VALUES(4),(4);COMMIT')
    caught()
    assert c.sql(f'SELECT COUNT(*) FROM {scope}.w WHERE v=4', True) == '2'
    receipt['resumed'] = resumed
    check('resume uses a new manager control session and retains exact keyless rows and checkpoints')
    request('DELETE', 'changefeeds/main')
    c.stop(server)
    check('feed removal and server shutdown drain both independent pools')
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
        owned_processes_stopped=all(p.poll() is not None for p, _ in c.servers + resources)
            and target.proc is None and target.cid is None)
    if trace.exists():
        receipt['protocol_trace'] = dict(path=str(trace), sha256=hashlib.sha256(trace.read_bytes()).hexdigest())
    (c.run / 'verification.json').write_text(json.dumps(receipt, indent=2) + '\n')
    print('Receipt:', c.run / 'verification.json', flush=True)
