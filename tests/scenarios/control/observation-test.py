#!/usr/bin/env python3
"""Live v8.5.8 control-plane observations and durable SQL/redo frontiers."""
from control_test import *
import datetime


def request(method, path, expected=200, at=port, timeout=10):
    req = urllib.request.Request(f'http://127.0.0.1:{at}{path}', method=method)
    try:
        response = urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as error:
        response = error
    result = json.load(response)
    assert response.code == expected, (method, path, response.code, result, run)
    return result


def status(id, at=port):
    return request('GET', f'/api/rust/changefeeds/{id}/status', at=at)


def capture(at=port):
    result = request('GET', '/api/v2/captures', at=at)
    assert result['total'] == 1 and len(result['items']) == 1, result
    item = result['items'][0]
    assert set(item) == {'id', 'is_owner', 'address', 'cluster_id'}, item
    assert item['is_owner'] and item['cluster_id'] == cdc_cluster, item
    assert item['address'] == f'127.0.0.1:{at}', item
    return item


def tso():
    result = request('POST', '/api/v2/tso')
    assert set(result) == {'timestamp', 'logic_time'}, result
    physical, logical = result['timestamp'], result['logic_time']
    assert type(physical) is int and type(logical) is int
    assert 0 <= logical < 1 << 18
    assert abs(time.time() * 1000 - physical) < 30000, result
    return physical << 18 | logical


def checkpoint(id):
    result = status(id)
    assert result['resolved_ts'] == result['checkpoint_ts'], result
    return result['checkpoint_ts']


def row_lock(table):
    log = open(run / f'row-lock-{len(locks)}.log', 'w+')
    env = dict(os.environ, MYSQL_PWD='ticdc-rs-demo' if is_mysql else '')
    proc = subprocess.Popen(['mysql', '--unbuffered', '--protocol=tcp', '-h127.0.0.1',
        f'-P{down_port}', '-uroot', '-NB', '-e', f'SELECT CONNECTION_ID(); BEGIN; '
        f'SELECT n FROM {table} WHERE id=1 FOR UPDATE; SELECT SLEEP(120); ROLLBACK'],
        env=env, stdout=log, stderr=log)
    locks.append((proc, log))
    def locked():
        log.seek(0)
        value = log.readline().strip()
        return value.isdigit() and sql(f'SELECT COUNT(*) FROM information_schema.'
            f'{"processlist" if is_mysql else "cluster_processlist"} WHERE ID={value} '
            "AND INFO='SELECT SLEEP(120)'", True) == '1'
    wait(locked, 'observation row lock')
    log.seek(0)
    connection = int(log.readline())
    lock_connections.append(connection)
    return connection, proc


def release(connection, proc):
    sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {connection}', True)
    lock_connections.remove(connection)
    proc.wait(timeout=15)


try:
    table = f'test.{stem}_observe'
    redo_table = f'test.{stem}_observe_redo'
    sql(f'CREATE TABLE {table}(id INT PRIMARY KEY CLUSTERED,n INT); '
        f'INSERT INTO {table} VALUES(1,10); '
        f'CREATE TABLE {redo_table}(id INT PRIMARY KEY CLUSTERED,n INT); '
        f'INSERT INTO {redo_table} VALUES(1,20)')
    server = launch()
    current_capture=capture()
    assert request('GET', '/api/v2/health') == {}
    original_capture = capture()
    manifest = json.loads((run / 'state/changefeeds.json').read_text())
    assert original_capture['id'] != manifest['controller_id']
    # SQL acquires a TSO independently through TiDB's PD client. This brackets
    # the HTTP allocation and would reject a wall-clock-only pseudo timestamp.
    before = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    values = [tso() for _ in range(12)]
    after = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    assert before < values[0] and values[-1] < after
    assert all(a < b for a, b in zip(values, values[1:])), values
    passed('observations expose node liveness, native process identity, a stable progress namespace and real PD TSO allocation')

    request('GET', '/api/rust/changefeeds/missing/status', expected=404)
    request('GET', '/api/rust/changefeeds/missing/status?keyspace=other', expected=400)
    api('POST', body=dict(changefeed_id='observe', table=table, pause=True), expected=201)
    initial = status('observe')
    assert set(initial) == {'state', 'checkpoint_ts', 'resolved_ts'}
    assert initial['state'] == 'stopped' and initial['checkpoint_ts'] == int(metadata('observe'))
    sql(f'UPDATE {table} SET n=n+1')
    assert status('observe') == initial
    api('POST', '/observe/resume', {})
    equal('observe', table)
    api('POST', '/observe/pause')
    cp = int(metadata('observe'))
    assert status('observe') == dict(state='stopped', checkpoint_ts=cp, resolved_ts=cp)
    passed('observations report committed SQL progress across stopped and running states')

    sql(f'ALTER TABLE {table} MODIFY n VARCHAR(30)', True)
    api('POST', '/observe/resume', {})
    wait(lambda: info('observe')['state'] == 'failed', 'observation schema drift failure')
    failed = status('observe')
    assert failed['state'] == 'failed' and failed['checkpoint_ts'] == cp, failed
    error = failed['last_error']
    assert set(error) == {'time', 'addr', 'code', 'message'}
    assert error['addr'] == f'127.0.0.1:{port}' and error['message'] == info('observe')['error']
    assert error['code'] == 'CDC:ErrRustWorkerFailed' and error['message']
    assert datetime.datetime.fromisoformat(error['time']).timestamp() * 1000 > cp >> 18
    stop(server, crash=True)
    server = launch(at=port+1)
    assert status('observe', at=port+1) == failed
    restarted = capture(at=port+1)
    assert restarted['id'] != original_capture['id'] and restarted['address'] != error['addr']
    assert json.loads((run / 'state/changefeeds.json').read_text())['controller_id']==manifest['controller_id']
    stop(server)
    server = launch()
    current_capture=capture()
    sql(f'ALTER TABLE {table} MODIFY n INT', True)
    api('POST', '/observe/resume', {})
    equal('observe', table)
    assert status('observe')['state'] == 'normal' and 'last_error' not in status('observe')
    passed('observations preserve original failure time and address after kill -9 and clear them on resume')

    # Pause holds the lifecycle mutex while a source transaction waits on SQL.
    connection, lock = row_lock(table)
    sql(f'UPDATE {table} SET n=n+1')
    processlist = 'processlist' if is_mysql else 'cluster_processlist'
    wait(lambda: sql(f'SELECT COUNT(*) FROM information_schema.{processlist} '
        f"WHERE INFO LIKE '%{stem}_observe%' AND (INFO LIKE 'DELETE%' OR INFO LIKE 'REPLACE%' "
        "OR INFO LIKE 'INSERT%')", True) != '0', 'worker blocked on SQL row lock')
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(api, 'POST', '/observe/pause')
        wait(lambda: desired('observe', 'stopped'), 'durable pause before SQL drain')
        assert not pending.done()
        assert request('GET', '/api/v2/health', timeout=2) == {}
        assert capture()['id'] == current_capture['id']
        assert tso() > values[-1]
        assert not pending.done()
        release(connection, lock)
        pending.result(timeout=30)
    assert status('observe')['state'] == 'stopped'
    passed('observations stay responsive while pause holds the controller mutex on blocked SQL')

    storage = (run / 'redo').as_uri()
    api('POST', body=dict(changefeed_id='observe-redo', table=redo_table,
        replica_config=dict(consistent=dict(level='eventual', storage=storage))), expected=201)
    wait(lambda: info('observe-redo')['snapshot_done'], 'redo observation snapshot')
    archive_id = info('observe-redo')['archive_id']
    delivered_barrier = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def applied():
        if sql("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='tidb_cdc' "
               "AND table_name='redo_checkpoints'", True) == '0':
            assert checkpoint('observe-redo') == 0
            return False
        saved = sql(f"SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id='{archive_id}'", True)
        return bool(saved) and int(saved) >= delivered_barrier and checkpoint('observe-redo') >= delivered_barrier
    wait(applied, 'redo status SQL witness')
    assert sql(f'SELECT n FROM {redo_table} WHERE id=1', True) == '20'
    connection, lock = row_lock(redo_table)
    sql(f'UPDATE {redo_table} SET n=n+5')
    barrier = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    wait(lambda: info('observe-redo')['resolved_tso'] >= barrier, 'archive ahead of blocked delivery')
    saved = int(sql(f"SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id='{archive_id}'", True))
    assert checkpoint('observe-redo') == saved < barrier
    actual = sql(f'SELECT n FROM {redo_table} WHERE id=1', True)
    assert actual == '20', (actual, saved, barrier, run)
    release(connection, lock)
    wait(lambda: checkpoint('observe-redo') >= barrier, 'redo SQL delivery catches up')
    api('POST', '/observe-redo/pause')
    committed = checkpoint('observe-redo')
    stop(server, crash=True)
    server = launch()
    current_capture=capture()
    assert status('observe-redo') == dict(state='stopped', checkpoint_ts=committed, resolved_ts=committed)
    assert committed == int(sql(f"SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id='{archive_id}'", True))
    passed('observations use the committed redo SQL witness during delivery lag and after restart')

    invalid = f'test.{stem}_observe_init'
    sql(f'CREATE TABLE {invalid}(id INT,n INT); INSERT INTO {invalid} VALUES(1,9)')
    sql(f'CREATE TABLE {invalid}(id INT PRIMARY KEY,n VARCHAR(30))', True)
    api('POST', body=dict(changefeed_id='observe-init', table=invalid), expected=400)
    init_failed = status('observe-init')
    assert init_failed['state'] == 'failed' and init_failed['last_error']['message']
    assert init_failed['checkpoint_ts'] == (info('observe-init')['checkpoint_tso'] or 0)
    assert init_failed['resolved_ts'] == init_failed['checkpoint_ts']
    passed('observations expose initialization failure with zero progress before a baseline exists')

    # A v1 manifest written before failure timestamps were introduced must not
    # acquire a fabricated "failure happened at restart" timestamp on upgrade.
    stop(server, crash=True)
    manifest_path = run / 'state/changefeeds.json'
    legacy = json.loads(manifest_path.read_text())
    del legacy['feeds']['observe-init']['last_error']
    replace_manifest(legacy)
    server = launch()
    current_capture=capture()
    legacy_status = status('observe-init')
    assert legacy_status['state'] == 'failed' and 'last_error' not in legacy_status
    assert info('observe-init')['error'] == init_failed['last_error']['message']
    sql(f'ALTER TABLE {invalid} ADD PRIMARY KEY(id)')
    sql(f'ALTER TABLE {invalid} MODIFY n INT', True)
    api('POST', '/observe-init/resume', {})
    equal('observe-init', invalid)
    assert 'last_error' not in status('observe-init')
    api('DELETE', '/observe-init')
    passed('observations read legacy failed manifests without inventing failure times and resume after repair')

    api('DELETE', '/observe-redo')
    api('DELETE', '/observe')
    request('GET', '/api/rust/changefeeds/observe/status', expected=404)
    assert request('GET', '/api/v2/health') == {} and capture()['id'] == current_capture['id']
    passed('observations remove feed status with durable deletion and keep the current capture identity')
finally:
    cleanup()
