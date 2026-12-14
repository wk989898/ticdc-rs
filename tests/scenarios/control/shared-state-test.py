#!/usr/bin/env python3
"""Real PD/etcd and SQL recovery across independent controller directories.

The previous process is dead before takeover. This does not certify suspended
old-worker fencing, automatic standby election, or distributed scheduling.
"""
import hashlib
from control_test import *

checks = []
receipt = dict(completed=False, checks=checks, scope='single active controller; dead predecessor')
binary_hash = hashlib.sha256((root / 'target/debug/ticdc-rs').read_bytes()).hexdigest()

def check(text):
    checks.append(text)
    print('PASS: shared metadata', text, flush=True)

def saved(directory=run / 'state'):
    return json.loads((directory / 'changefeeds.json').read_text())

def remote(directory=run / 'state'):
    path, record = shared_record(directory)
    assert int(record.get('lease', 0)) == 0, record
    return path, record, json.loads(base64.b64decode(record['value']))

def put(path, value):
    return etcd_request('put', dict(key=encoded(path), value=encoded(value)))

def request(method, path, at, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(f'http://127.0.0.1:{at}/api/rust/changefeeds'+path,
        data=data, method=method, headers={'Content-Type':'application/json'})
    try:
        response = urllib.request.urlopen(req, timeout=15)
    except urllib.error.HTTPError as error:
        response = error
    value = json.load(response)
    assert response.code in [500, 503], (response.code, value, run)
    return value

def caught(at, columns='id,n'):
    barrier = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        value = api('GET', '/main', at=at)
        assert value['state'] == 'normal', value
        return value['snapshot_done'] and value['checkpoint_tso'] >= barrier
    wait(ready, 'cross-directory checkpoint catches up')
    query = f'SELECT {columns} FROM {table} ORDER BY id'
    assert sql(query) == sql(query, True), run

def failed(proc):
    assert proc.wait(timeout=15) == 1, (proc.returncode, run)

try:
    table, paused = f'test.{stem}_main', f'test.{stem}_paused'
    sql(f'CREATE TABLE {table}(id INT PRIMARY KEY,n INT); INSERT INTO {table} VALUES(1,10); '
        f'CREATE TABLE {paused}(id INT PRIMARY KEY,n INT); INSERT INTO {paused} VALUES(1,20)')
    server = launch()
    api('POST', body=dict(changefeed_id='main',table=table), expected=201)
    api('POST', body=dict(changefeed_id='paused',table=paused,pause=True), expected=201)
    caught(port)
    original = saved()
    identity = original['controller_id']
    checkpoint = api('GET', '/main')['checkpoint_tso']
    paused_checkpoint = api('GET', '/paused')['checkpoint_tso']
    path, record, value = remote()
    assert value == original and int(record['mod_revision']) > 0
    check('etcd stores the complete durable manifest without a lease, matching the fsynced cache')

    stop(server, crash=True)
    sql(f'ALTER TABLE {table} ADD extra INT DEFAULT 3; UPDATE {table} SET n=n+1; '
        f'INSERT INTO {table} VALUES(2,20,4)')
    second = run / 'second'
    server = launch(directory=second, at=port+1)
    assert saved(second)['controller_id'] == identity
    assert api('GET', '/paused', at=port+1)['checkpoint_tso'] == paused_checkpoint
    assert api('GET', '/paused', at=port+1)['state'] == 'stopped'
    caught(port+1, 'id,n,extra')
    assert api('GET', '/main', at=port+1)['checkpoint_tso'] > checkpoint
    check('after kill -9 a fresh directory restores the same feed namespace, paused baseline, DDL and SQL progress')

    api('DELETE', '/paused', at=port+1)
    api('POST', '/main/pause', at=port+1)
    checkpoint = api('GET', '/main', at=port+1)['checkpoint_tso']
    stop(server)
    # Deliberately invalid local JSON must not shadow authoritative shared state.
    (run / 'state/changefeeds.json').write_text('{stale and invalid cache')
    sql(f'UPDATE {table} SET n=n+10')
    server = launch()
    assert saved()['controller_id'] == identity and 'paused' not in saved()['feeds']
    value = api('GET', '/main')
    assert value['state'] == 'stopped' and value['checkpoint_tso'] == checkpoint
    assert sql(f'SELECT SUM(n) FROM {table}', True) != sql(f'SELECT SUM(n) FROM {table}')
    check('returning old directories cannot resurrect deleted tasks or replace a pause; corrupt local caches are rebuilt')
    api('POST', '/main/resume')
    caught(port, 'id,n,extra')
    check('a restored paused task resumes from its original SQL checkpoint without repeating its snapshot')

    # Emulate a pre-shared-state installation using only its durable local file.
    stop(server)
    path, _, before = remote()
    result = etcd_request('deleterange', {'key':encoded(path)})
    assert int(result['deleted']) == 1
    server = launch()
    assert remote()[2]['controller_id'] == identity and saved()['feeds'] == before['feeds']
    caught(port, 'id,n,extra')
    check('a legacy local manifest is imported only when the shared manifest is absent')

    # A concurrent administrative write changes only the revision. The old
    # controller must fail CAS even when its owner lease is still healthy.
    path, old_record, before = remote()
    put(path, json.dumps(before))
    external_revision = shared_record()[1]['mod_revision']
    assert external_revision != old_record['mod_revision']
    request('POST', '/main/pause', port)
    failed(server)
    assert shared_record()[1]['mod_revision'] == external_revision and remote()[2] == before
    check('a stale manifest revision fences the controller and cannot overwrite a concurrent committed value')

    server = launch(directory=second, at=port+1)
    caught(port+1, 'id,n,extra')
    (second / 'changefeeds.tmp').mkdir()
    request('POST', '/main/pause', port+1)
    failed(server)
    assert saved(second)['feeds']['main']['state'] == 'normal'
    assert remote(second)[2]['feeds']['main']['state'] == 'stopped'
    third = run / 'third'
    server = launch(directory=third, at=port+2)
    assert saved(third)['controller_id'] == identity
    assert api('GET', '/main', at=port+2)['state'] == 'stopped'
    check('an etcd commit followed by a real cache write failure stops the process; another directory recovers the committed pause')

    owner_prefix = f'/tidb/cdc/{cdc_cluster}/__cdc_meta__/owner'
    owners = etcd_request('range',dict(key=encoded(owner_prefix),
        range_end=encoded(owner_prefix[:-1]+chr(ord(owner_prefix[-1])+1))))['kvs']
    assert len(owners) == 1
    owner_key = base64.b64decode(owners[0]['key']).decode()
    path, record, before = remote(third)
    put(owner_key, 'foreign-owner')
    request('POST', '/main/resume', port+2)
    failed(server)
    assert remote(third)[2] == before and shared_record(third)[1]['mod_revision'] == record['mod_revision']
    assert base64.b64decode(etcd_request('range',{'key':encoded(owner_key)})['kvs'][0]['value']) == b'foreign-owner'
    etcd_request('deleterange',{'key':encoded(owner_key)})
    check('owner-value replacement prevents metadata commits and cleanup preserves the foreign owner record')

    # A valid cache cannot hide corrupt shared state, including wrong bindings.
    put(path, '{bad authoritative JSON')
    launch(directory=third, at=port+2, expect_success=False)
    assert base64.b64decode(shared_record(third)[1]['value']) == b'{bad authoritative JSON'
    check('invalid shared JSON aborts startup without falling back to or publishing the local cache')
    wrong = json.loads(json.dumps(before))
    wrong['binding']['downstream'] = 'mysql://wrong-host:4001/'
    put(path, json.dumps(wrong))
    launch(directory=third, at=port+2, expect_success=False)
    assert remote(third)[2] == wrong
    check('shared manifests undergo endpoint and source binding validation before any worker starts')

    put(path, json.dumps(before))
    server = launch(directory=third, at=port+2)
    etcd_request('deleterange',{'key':encoded(path)})
    request('POST', '/main/resume', port+2)
    failed(server)
    assert not etcd_request('range',{'key':encoded(path)}).get('kvs')
    check('deleting the shared manifest fences its old revision instead of silently recreating stale state')
    put(path, json.dumps(before))
    server = launch(directory=third, at=port+2)
    api('POST', '/main/resume', at=port+2)
    caught(port+2, 'id,n,extra')
    api('DELETE', '/main', at=port+2)
    assert remote(third)[2]['feeds'] == {}
    stop(server)
    check('recovery completes SQL delivery and removal persists an empty authoritative manifest')
    receipt['completed'] = True
except BaseException as error:
    receipt['error'] = repr(error)
    raise
finally:
    cleanup()
    receipt.update(binary_sha256=binary_hash,
        binary_unchanged=binary_hash == hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest(),
        controller_exit_codes=[p.poll() for p,_ in servers],
        owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
