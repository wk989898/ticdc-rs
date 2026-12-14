#!/usr/bin/env python3
"""Start real workers from a past TSO after schema changes, then recover them."""
from control_test import *

db = 'historical_' + run.name.replace('.', '_').replace('-', '_')
evidence = dict(cases=[], checks=[])


def check(message):
    text = f'PASS: {label} historical start {message}'
    evidence['checks'].append(text)
    print(text, flush=True)


def tso():
    return int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))


def persisted():
    return json.loads((run / 'state/changefeeds.json').read_text())['feeds']


def schema(id):
    return json.loads(sql(f"SELECT schema_json FROM tidb_cdc.checkpoints WHERE feed='{key(id)}'", True))


try:
    print('Historical start artifacts: ' + str(run), flush=True)
    sql(f'''CREATE DATABASE {db};
      CREATE TABLE {db}.single(id INT PRIMARY KEY,n INT); INSERT INTO {db}.single VALUES(1,10);
      CREATE TABLE {db}.multi_a(id INT PRIMARY KEY,n INT); INSERT INTO {db}.multi_a VALUES(1,20);
      CREATE TABLE {db}.multi_b(id INT PRIMARY KEY,n INT); INSERT INTO {db}.multi_b VALUES(1,30);
      CREATE TABLE {db}.redo_a(id INT PRIMARY KEY,n INT); INSERT INTO {db}.redo_a VALUES(1,40);
      CREATE TABLE {db}.redo_b(id INT PRIMARY KEY,n INT); INSERT INTO {db}.redo_b VALUES(1,50);
      CREATE TABLE {db}.delta(id INT PRIMARY KEY,n INT); INSERT INTO {db}.delta VALUES(1,60);
      CREATE TABLE {db}.cli_start(id INT PRIMARY KEY,n INT);
      CREATE TABLE {db}.zero_start(id INT PRIMARY KEY,n INT);''')
    start = tso()
    with urllib.request.urlopen(base['STATUS'] + '/schema/' + db, timeout=5) as response:
        originals = {t['name']['O']: t['id'] for t in json.load(response)}
    sql(f'''RENAME TABLE {db}.single TO {db}.single_new;
      ALTER TABLE {db}.single_new ADD COLUMN extra INT DEFAULT 7;
      UPDATE {db}.single_new SET n=11; INSERT INTO {db}.single_new VALUES(2,12,8);
      TRUNCATE TABLE {db}.multi_a; INSERT INTO {db}.multi_a VALUES(2,21);
      RENAME TABLE {db}.multi_b TO {db}.multi_new; UPDATE {db}.multi_new SET n=31;
      DROP TABLE {db}.redo_b;
      CREATE TABLE {db}.redo_created(id INT PRIMARY KEY,n INT); INSERT INTO {db}.redo_created VALUES(2,51);
      UPDATE {db}.redo_a SET n=41;
      CREATE TABLE {db}.absent(id INT PRIMARY KEY,n INT); INSERT INTO {db}.absent VALUES(1,70);
      INSERT INTO {db}.cli_start VALUES(1,75);
      UPDATE {db}.delta SET n=61;''')
    sql(f'''CREATE DATABASE {db}; CREATE TABLE {db}.delta(id INT PRIMARY KEY,n INT);
      INSERT INTO {db}.delta VALUES(1,60); CREATE TABLE {db}.zero_start(id INT PRIMARY KEY,n INT)''', True)
    server = launch()
    cases = [
        ('single', dict(table=f'{db}.single')),
        ('multi', dict(filter=dict(rules=[f'{db}.multi*']))),
        ('redo', dict(filter=dict(rules=[f'{db}.redo*']), replica_config=dict(consistent=dict(
            level='eventual', storage=(run / 'archives').as_uri(), **{'disk-quota-bytes':64 << 20})))),
        ('absent', dict(table=f'{db}.absent')),
        ('delta', dict(table=f'{db}.delta', snapshot=False)),
    ]
    for id, options in cases:
        value = api('POST', body=dict(changefeed_id=id, start_ts=start, pause=True,
            snapshot_batch_size=1, **options), expected=201)
        assert value['start_ts'] == persisted()[id]['start_ts'] == start
        baseline = value['snapshot_tso'] if id == 'redo' else value['checkpoint_tso']
        assert baseline == start, (id, value, run)
        assert value['rows_copied'] == 0
        if id == 'single':
            saved = schema(id)
            assert saved['id'] == originals['single'] and saved['table_name'] == 'single'
            assert len(saved['cols']) == 2
        if id == 'multi':
            saved = schema(id)
            names = {t['schema']['table_name']: t['schema']['id'] for t in saved['tables']}
            assert names == {n: originals[n] for n in ['multi_a', 'multi_b']}, names
        if id == 'absent':
            assert schema(id)['absent'] is True
        evidence['cases'].append(dict(id=id, initial=value, manifest=persisted()[id]))
    check('persists one requested TSO and the old schema/IDs for single, catalog, redo, absent-table and no-snapshot feeds')

    value = cli('create', 'cli', '--table', f'{db}.cli_start', '--start-ts', str(start), '--paused')
    assert value['start_ts'] == value['checkpoint_tso'] == start
    assert persisted()['cli']['start_ts'] == start

    before = tso()
    value = api('POST', body=dict(changefeed_id='zero', table=f'{db}.zero_start',
        start_ts=0, pause=True, snapshot=False), expected=201)
    after = tso()
    zero = value['start_ts']
    assert before <= zero <= after and value['checkpoint_tso'] == zero
    before_feeds = persisted()
    api('POST', body=dict(changefeed_id='future', table=f'{db}.single_new', start_ts=(1 << 64)-1), expected=400)
    assert persisted() == before_feeds
    check('resolves explicit zero once using PD and rejects a future TSO before persisting a feed')

    stop(server, crash=True)
    server = launch()
    for id in list(persisted()):
        assert info(id)['state'] == 'stopped'
        assert info(id)['start_ts'] == (zero if id == 'zero' else start)
        api('POST', f'/{id}/resume')
    equal('single', f'{db}.single_new', 'id,n,extra')
    equal('multi', f'{db}.multi_a')
    equal('multi', f'{db}.multi_new')
    equal('redo', f'{db}.redo_a')
    equal('redo', f'{db}.redo_created')
    equal('absent', f'{db}.absent')
    equal('delta', f'{db}.delta')
    equal('cli', f'{db}.cli_start')
    assert info('delta')['rows_copied'] == 0
    assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name='redo_b'", True) == '0'
    check('copies the historical snapshot and replays real rename, alter, truncate, drop and create DDL plus later DML')

    checkpoints = {}
    for id in persisted():
        api('POST', f'/{id}/pause')
        checkpoints[id] = info(id)['checkpoint_tso']
        assert checkpoints[id] > (zero if id == 'zero' else start)
    stop(server, crash=True)
    server = launch()
    for id in checkpoints:
        assert info(id)['checkpoint_tso'] == checkpoints[id]
        api('POST', f'/{id}/resume')
    sql(f'UPDATE {db}.single_new SET n=n+100; UPDATE {db}.multi_new SET n=n+100; UPDATE {db}.redo_a SET n=n+100; INSERT INTO {db}.zero_start VALUES(1,80)')
    equal('single', f'{db}.single_new', 'id,n,extra')
    equal('multi', f'{db}.multi_new')
    equal('redo', f'{db}.redo_a')
    equal('zero', f'{db}.zero_start')
    check('restarts from durable progress instead of reinitializing at the saved original start TSO')

    api('POST', '/delta/pause')
    saved = (run / 'state/changefeeds.json').read_bytes()
    value = api('PUT', '/delta', dict(start_ts=start), expected=400)
    assert value['error_code'] == 'CDC:ErrAPIInvalidParam'
    assert (run / 'state/changefeeds.json').read_bytes() == saved
    for raw in [b'{}', b'null', b'{"replica_config":null}']:
        request = urllib.request.Request(f'http://127.0.0.1:{port}/api/rust/changefeeds/delta',
            data=raw, method='PUT', headers={'Content-Type':'application/json'})
        with urllib.request.urlopen(request, timeout=10) as response:
            assert response.code == 200
        assert (run / 'state/changefeeds.json').read_bytes() == saved
    for malformed in [dict(target_ts='bad'), dict(replica_config=dict(memory_quota=-1))]:
        value = api('PUT', '/delta', malformed, expected=400)
        assert value['error_code'] == 'CDC:ErrAPIInvalidParam'
    check('validates native update field types, accepts nil/no-op updates and refuses start_ts mutation without changing persisted state')

    sql(f'CREATE TABLE {db}.unsupported(id INT PRIMARY KEY,v VECTOR(3))')
    rejected_ts = tso()
    api('POST', body=dict(changefeed_id='unsupported', table=f'{db}.unsupported',
        start_ts=rejected_ts, pause=True), expected=400)
    assert info('unsupported')['state'] == 'failed'
    with urllib.request.urlopen(base['PD'] + '/pd/api/v1/gc/safepoint', timeout=5) as response:
        gc = json.load(response)
    assert not gc_points(key('unsupported'),gc['service_gc_safe_points']),gc
    check('releases initialization GC protection when historical metadata cannot be decoded by the data path')

    blocked = run / 'blocked-archive'
    blocked.write_bytes(b'owned regular file blocking archive creation')
    sql(f'CREATE TABLE {db}.archive_only(id INT PRIMARY KEY,n INT)')
    before_gc = {v['service_id'].rsplit(':owner:',1)[0] for v in gc['service_gc_safe_points']}
    api('POST', body=dict(changefeed_id='archive_error', filter=dict(rules=[f'{db}.archive_only']),
        start_ts=tso(), pause=True, replica_config=dict(consistent=dict(level='eventual',
            storage=blocked.as_uri()))), expected=400)
    assert info('archive_error')['state'] == 'failed'
    with urllib.request.urlopen(base['PD'] + '/pd/api/v1/gc/safepoint', timeout=5) as response:
        after_gc = {v['service_id'].rsplit(':owner:',1)[0] for v in json.load(response)['service_gc_safe_points']}
    assert not (after_gc - before_gc), (before_gc, after_gc)
    check('releases the archive-specific GC protection if redo writer creation fails after historical metadata loading')

    for id in list(persisted()):
        api('DELETE', '/' + id)
    evidence['completed'] = True
finally:
    (run / 'verification.json').write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + '\n')
    cleanup()
