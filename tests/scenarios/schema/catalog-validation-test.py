#!/usr/bin/env python3
"""Keep full catalog checks on SQL reconnect and worker reopen after DDL growth."""
import hashlib
from control_test import *

checks = []
binary = root / 'target/debug/ticdc-rs'
binary_hash = hashlib.sha256(binary.read_bytes()).hexdigest()
receipt = dict(completed=False, checks=checks, target_backend=label)
db = 'cv_' + re.sub('[^A-Za-z0-9]', '_', run.name)
names = ['a', 'b']


def check(text):
    checks.append(text)
    print('PASS:', label, 'catalog validation', text, flush=True)


def caught():
    barrier = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))

    def ready():
        value = info('main')
        assert value['state'] != 'failed', value
        return value['snapshot_done'] and value['checkpoint_tso'] >= barrier

    wait(ready, 'catalog checkpoint', attempts=1200)
    for name in names:
        query = f'SELECT * FROM {db}.{name} ORDER BY id'
        assert sql(query) == sql(query, True), (query, run)


def session():
    return int(metadata('main', 'session_id', 'worker_sessions'))


def update(value):
    return int(sql(f'UPDATE {db}.a SET n={value} WHERE id=1;'
                   "SELECT JSON_EXTRACT(@@tidb_last_txn_info,'$.commit_ts')"))


def rejected(commit_ts, old_value, history_rows):
    wait(lambda: info('main')['state'] == 'failed', 'target schema rejection', attempts=1200)
    value = info('main')
    assert 'catalog target schema' in str(value) and 'column count mismatch' in str(value), value
    assert value['checkpoint_tso'] < commit_ts, (value, commit_ts)
    assert sql(f'SELECT n FROM {db}.a WHERE id=1', True) == str(old_value)
    assert metadata('main', 'COUNT(*)', 'pending_ddl') == '0'
    assert metadata('main', 'COUNT(*)', 'schema_history') == history_rows
    receipt.setdefault('rejections', []).append(dict(
        commit_ts=commit_ts, feed=value, history_rows=history_rows))


try:
    print('Catalog validation artifacts:', run, flush=True)
    sql(f'CREATE DATABASE {db};' + ''.join(
        f'CREATE TABLE {db}.{name}(id INT PRIMARY KEY,n INT);'
        f'INSERT INTO {db}.{name} VALUES(1,10);' for name in names))
    launch()
    api('POST', body=dict(changefeed_id='main', filter=dict(rules=[db + '.*'])), expected=201)
    caught()
    baseline = info('main')['rows_copied']
    assert baseline == 2, info('main')
    initial_session = session()
    check('initial catalog snapshot copies both existing rows and reaches a real source TSO')

    sql(f'CREATE TABLE {db}.c(id INT PRIMARY KEY,n INT);INSERT INTO {db}.c VALUES(1,30);'
        f'ALTER TABLE {db}.a ADD extra INT DEFAULT 7')
    names.append('c')
    caught()
    assert info('main')['rows_copied'] == baseline
    assert session() == initial_session, (session(), initial_session)
    receipt['session_before_reconnect'] = initial_session
    check('CREATE rebuilds subscriptions on the same owned SQL session; ALTER results match without recopying the snapshot')

    history_rows = metadata('main', 'COUNT(*)', 'schema_history')
    sql(f'ALTER TABLE {db}.b ADD unexpected INT', True)
    sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {initial_session}', True)
    commit_ts = update(99)
    rejected(commit_ts, 10, history_rows)
    assert session() != initial_session
    receipt['session_after_reconnect'] = session()
    check('SQL reconnect detects drift in an unrelated table before later DML or schema history can advance')

    sql(f'ALTER TABLE {db}.b DROP COLUMN unexpected', True)
    api('POST', '/main/resume')
    caught()
    assert info('main')['rows_copied'] == baseline
    check('repair and resume apply the retained source update while preserving the completed snapshot')

    api('POST', '/main/pause')
    sql(f'ALTER TABLE {db}.b ADD unexpected INT', True)
    commit_ts = update(123)
    api('POST', '/main/resume')
    rejected(commit_ts, 99, history_rows)
    sql(f'ALTER TABLE {db}.b DROP COLUMN unexpected', True)
    api('POST', '/main/resume')
    caught()
    assert info('main')['rows_copied'] == baseline
    check('a newly opened worker also validates the full catalog; a second repair resumes from the retained checkpoint')

    sql(f'ALTER TABLE {db}.b ADD g INT AS(n+1) VIRTUAL;'
        f'ALTER TABLE {db}.c ADD g INT AS(n+1) VIRTUAL')
    caught()
    sql(f'RENAME TABLE {db}.b TO {db}.tmp,{db}.c TO {db}.b,{db}.tmp TO {db}.c')
    caught()
    sql(f'DROP TABLE {db}.b,{db}.c;'
        f'CREATE TABLE {db}.b(id INT PRIMARY KEY,n INT,g INT AS(n+1) VIRTUAL);'
        f'INSERT INTO {db}.b(id,n) VALUES(2,222)')
    names.remove('c')
    caught()
    assert sql(f'SELECT id,n,g FROM {db}.b', True) == '2\t222\t223'
    assert info('main')['rows_copied'] == baseline
    check('cyclic RENAME followed by DROP and same-name CREATE validates fresh generated-column and TTL metadata without retaining the old table identity')
    api('DELETE', '/main')
    receipt['completed'] = True
finally:
    cleanup()
    receipt.update(binary_sha256=binary_hash,
                   binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest() == binary_hash,
                   owned_processes_stopped=all(proc.poll() is not None for proc, _ in servers))
    (run / 'verification.json').write_text(json.dumps(receipt, indent=2) + '\n')
    print('Receipt:', run / 'verification.json', flush=True)
