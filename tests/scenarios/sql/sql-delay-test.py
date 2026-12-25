#!/usr/bin/env python3
"""Prove managed SQL injections block real delivery and cancel at durable boundaries."""
import hashlib
from control_test import *

enabled = os.environ.get('SQL_DELAY_ENABLED', '1') == '1'
binary = Path(os.environ.get('SQL_DELAY_BINARY', root / 'target/debug/ticdc-rs')).resolve()
digest = hashlib.sha256(binary.read_bytes()).hexdigest()
checks = []
receipt = dict(completed=False, checks=checks, target_backend=label,
               injections_expected=enabled, binary_sha256=digest)
db = 'sd_' + re.sub('[^A-Za-z0-9]', '_', run.name)
ddl_point = 'ticdc-rs/sql/MySQLSinkExecDDLDelay'
dml_point = 'ticdc-rs/sql/MySQLSinkHangLongTime'


def debug(method, name, expr=None):
    body = dict(name=name)
    if expr is not None:
        body['expr'] = expr
    request = urllib.request.Request(f'http://127.0.0.1:{port}/debug/failpoints',
        data=json.dumps(body).encode(), method=method,
        headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(request, timeout=10) as response:
        assert response.status == 200


def check(text):
    checks.append(text)
    print('PASS:', label, 'SQL delay', text, flush=True)


def caught(feed):
    barrier = int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))

    def ready():
        value = info(feed)
        assert value['state'] != 'failed', value
        return value['snapshot_done'] and value['checkpoint_tso'] >= barrier

    wait(ready, feed + ' checkpoint', attempts=1200)


def exists(table):
    return sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name='{table}'", True) == '1'


def logs():
    return '\n'.join(Path(log.name).read_text() for _, log in servers)


def blocked(feed, table, alter=False):
    def ready():
        if alter:
            delivered = sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{db}' AND table_name='{table}' AND column_name='extra'", True) == '1'
        else:
            delivered = exists(table)
        assert not delivered, 'DDL reached target before the required injection: ' + str(run)
        assert info(feed)['state'] != 'failed', info(feed)
        return metadata(feed, 'COUNT(*)', 'pending_ddl') == '1' and ('inject ' + ddl_point) in logs()

    wait(ready, 'real blocked DDL intent', attempts=200)
    ts = int(metadata(feed, 'ts', 'pending_ddl'))
    assert int(metadata(feed)) == ts - 1
    receipt.setdefault('blocked_ddls', []).append(dict(feed=feed, ts=ts, checkpoint=ts-1, table=table))
    return ts


def gc_at(feed, checkpoint):
    with urllib.request.urlopen(base['PD'] + '/pd/api/v1/gc/safepoint', timeout=5) as response:
        points = json.load(response)['service_gc_safe_points']
    return [p for p in points if p['service_id'].startswith('ticdc-rs:' + key(feed) + ':owner:')
            and p['safe_point'] == checkpoint - 1]


def pause(feed):
    started = time.monotonic()
    api('POST', f'/{feed}/pause')
    seconds = time.monotonic() - started
    assert seconds < 15, seconds
    assert info(feed)['state'] == 'stopped', info(feed)
    assert f'changefeed maintainer closed changefeedID={feed}' in logs()
    receipt.setdefault('pauses', []).append(dict(feed=feed, seconds=seconds))


try:
    print('SQL delay artifacts:', run, flush=True)
    # Keep environment parsing independent of API instrumentation, including an
    # invalid value that a production build must ignore.
    base['TICDC_RS_FAILPOINTS'] = '' if enabled else 'invalid environment syntax'
    sql(f'CREATE DATABASE {db};' + ''.join(
        f'CREATE TABLE {db}.{name}(id INT PRIMARY KEY,n INT);INSERT INTO {db}.{name} VALUES(1,10);'
        for name in ['catalog_a', 'catalog_b', 'single']))
    server = launch(binary=binary)
    api('POST', body=dict(changefeed_id='main', filter=dict(rules=[db+'.catalog_*'])), expected=201)
    api('POST', body=dict(changefeed_id='one', table=db+'.single'), expected=201)
    caught('main'); caught('one')
    baselines = {feed: info(feed)['rows_copied'] for feed in ['main', 'one']}
    assert baselines == dict(main=2, one=1), baselines
    check('catalog and single-table workers complete real snapshots before injection')

    debug('POST', ddl_point, 'return("3600")')
    debug('POST', dml_point, 'return(false)')
    sql(f'CREATE TABLE {db}.catalog_new(id INT PRIMARY KEY,n INT)')
    if not enabled:
        sql(f'ALTER TABLE {db}.single ADD extra INT DEFAULT 7;UPDATE {db}.catalog_a SET n=42 WHERE id=1')
        caught('main'); caught('one')
        assert exists('catalog_new') and sql(f'SELECT n FROM {db}.catalog_a', True) == '42'
        assert 'inject ' not in logs()
        check('default build ignores malformed environment and API-enabled DDL/DML delays during real delivery')
    else:
        ts = blocked('main', 'catalog_new')
        wait(lambda: bool(gc_at('main', ts-1)), 'GC pinned at durable DDL checkpoint')
        initial_gc = gc_at('main', ts-1)
        initial = {p['service_id']: p['expired_at'] for p in initial_gc}

        def renewed():
            return any(p['service_id'] in initial and p['expired_at'] > initial[p['service_id']] + 5
                       for p in gc_at('main', ts-1))

        wait(renewed, 'source GC renewal during blocked DDL', attempts=250)
        receipt['ddl_gc'] = dict(before=initial_gc, after=gc_at('main', ts-1))
        assert int(metadata('main')) == ts-1 and not exists('catalog_new')
        check('blocked catalog CREATE has durable intent at T-1 and renews its exact source GC pin without target DDL or checkpoint advance')
        pause('main')
        assert int(metadata('main')) == ts-1 and not exists('catalog_new')
        check('pause cancels the active 3600-second DDL injection and logs closure only after draining')
        debug('DELETE', ddl_point)
        api('POST', '/main/resume')
        caught('main')
        assert exists('catalog_new') and metadata('main', 'COUNT(*)', 'pending_ddl') == '0'
        check('resume executes the retained catalog intent after injection removal')

        debug('POST', ddl_point, 'return("3600")')
        sql(f'ALTER TABLE {db}.single ADD extra INT DEFAULT 7')
        ts = blocked('one', 'single', alter=True)
        pause('one')
        assert int(metadata('one')) == ts-1
        debug('DELETE', ddl_point)
        api('POST', '/one/resume')
        caught('one')
        assert sql(f'SELECT n,extra FROM {db}.single', True) == '10\t7'
        check('single-table ALTER uses the same cancellable intent boundary and resumes with the retained row')

        # return(false) still runs an injection callback that ignores its value.
        before_cp = int(metadata('main'))
        source_ts = int(sql(f'UPDATE {db}.catalog_a SET n=42 WHERE id=1;'
                            "SELECT JSON_EXTRACT(@@tidb_last_txn_info,'$.commit_ts')"))
        wait(lambda: ('inject ' + dml_point) in logs(), 'real DML hang callback')
        assert int(metadata('main')) < source_ts
        assert sql(f'SELECT n FROM {db}.catalog_a', True) == '10'
        pause('main')
        assert int(metadata('main')) < source_ts
        assert sql(f'SELECT n FROM {db}.catalog_a', True) == '10'
        receipt['blocked_dml'] = dict(source_ts=source_ts, before=before_cp, paused=int(metadata('main')))
        debug('DELETE', dml_point)
        api('POST', '/main/resume')
        caught('main')
        assert sql(f'SELECT n FROM {db}.catalog_a', True) == '42'
        check('DML return(false) blocks its real SQL transaction; pause rolls it back and resume delivers the retained update')

        debug('POST', ddl_point, '1*return("1")')
        count = logs().count('inject ' + ddl_point)
        started = time.monotonic()
        sql(f'ALTER TABLE {db}.catalog_a ADD extra INT DEFAULT 7;'
            f'ALTER TABLE {db}.catalog_b ADD extra INT DEFAULT 8')
        caught('main')
        assert time.monotonic() - started >= 1
        assert logs().count('inject ' + ddl_point) == count + 1
        debug('DELETE', ddl_point)
        check('finite DDL delay returns normally and a counted expression is consumed once across successive DDLs')

    for feed in ['main', 'one']:
        assert info(feed)['rows_copied'] == baselines[feed], info(feed)
        api('DELETE', '/' + feed)
    check('all resumes preserve completed snapshots and removal drains both workers')
    receipt['completed'] = True
finally:
    cleanup()
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest() == digest,
                   owned_processes_stopped=all(p.poll() is not None for p, _ in servers))
    (run/'verification.json').write_text(json.dumps(receipt, indent=2)+'\n')
    print('Receipt:', run/'verification.json', flush=True)
