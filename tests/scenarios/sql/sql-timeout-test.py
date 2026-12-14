#!/usr/bin/env python3
"""Real TiKV CDC transactions under socket and child-context deadlines."""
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


binary = Path(os.environ['SQL_TIMEOUT_BINARY']).resolve()
digest = hashlib.sha256(binary.read_bytes()).hexdigest()
scope_prefix = 'timeout_' + hashlib.sha256(c.run.name.encode()).hexdigest()[:12]
control, evidence = c.run / 'control.json', c.run / 'wire.jsonl'
resources, checks, proofs = [], [], []
receipt = dict(completed=False, backend=c.label, binary=str(binary), binary_sha256=digest,
    checks=checks, proofs=proofs)


def request(method, path, body=None):
    req = urllib.request.Request(f'http://127.0.0.1:{c.port}/api/v2/' + path, method=method,
        data=None if body is None else json.dumps(body).encode(), headers={'Content-Type': 'application/json'})
    try:
        response = urllib.request.urlopen(req, timeout=60)
    except urllib.error.HTTPError as error:
        response = error
    raw = response.read()
    value = json.loads(raw) if raw else {}
    assert response.code == 200, (method, path, response.code, value, c.run)
    return value


def entries():
    return [json.loads(line) for line in evidence.read_text().splitlines()]


def check(message):
    checks.append(message)
    print('PASS:', c.label, 'SQL timeouts', message, flush=True)


def barrier():
    return int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))


def caught(feed):
    point = barrier()
    def ready():
        value = request('GET', 'changefeeds/' + feed)
        assert value['state'] != 'failed', (value, c.run)
        return value['checkpoint_ts'] >= point
    c.wait(ready, 'timeout source frontier', attempts=1800)


def pause(feed):
    request('POST', 'changefeeds/' + feed + '/pause')
    c.wait(lambda: request('GET', 'changefeeds/' + feed)['state'] == 'stopped', 'paused timeout feed')


def durable(feed):
    return int(c.metadata(feed))


def source_commit(scope, first):
    value = json.loads(c.sql(f"BEGIN;INSERT INTO {scope}.a VALUES({first},{first}),({first+1},{first+1});"
        f"INSERT INTO {scope}.w VALUES({first},'duplicate'),({first},'duplicate');COMMIT;SELECT @@tidb_last_txn_info"))
    return int(value['commit_ts'])


def equal(scope):
    for query in [f'SELECT * FROM {scope}.a ORDER BY id', f'SELECT v,tag,COUNT(*) FROM {scope}.w GROUP BY v,tag ORDER BY v,tag']:
        expected, actual = c.sql(query), c.sql(query, True)
        assert actual == expected, (query, expected, actual, c.run)


def create(feed, multi=False, read='300ms', write='1s', replica_read='3s'):
    scope = scope_prefix + '_' + feed
    ddl = f'CREATE DATABASE {scope};CREATE TABLE {scope}.a(id INT PRIMARY KEY,v INT);CREATE TABLE {scope}.w(v INT,tag VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin)'
    c.sql(ddl)
    c.sql(ddl, True)
    uri = re.sub(r':\d+$', ':' + str(17100 + c.offset), c.base['DOWNSTREAM'])
    uri += f'?worker-count=1&multi-stmt-enable={str(multi).lower()}&cache-prep-stmts=true&write-timeout={write}&timeout=1s'
    if read is not None:
        uri += '&read-timeout=' + read
    request('POST', 'changefeeds', dict(changefeed_id=feed, sink_uri=uri, start_ts=barrier(),
        replica_config=dict(force_replicate=True, filter=dict(rules=[scope + '.*']),
            sink=dict(mysql_config=dict(read_timeout=replica_read)))))
    caught(feed)
    pause(feed)
    return scope, uri


def arm(scope, mode, commands=(3, 23), delay=1200, prefixes=None, **extra):
    settings = dict(match=scope, mode=mode, once=True, commands=list(commands), delay_ms=delay,
        prefixes=prefixes or ['INSERT INTO', 'REPLACE INTO', 'UPDATE', 'DELETE FROM'])
    settings.update(extra)
    control.write_text(json.dumps(settings))


def fault(start, kind):
    observed = []
    def seen():
        observed[:] = [v for v in entries()[start:] if v['kind'] == kind]
        return bool(observed)
    c.wait(seen, 'actual wire fault ' + kind)
    assert len(observed) == 1, observed
    return observed[0]


def update(feed, uri):
    before = durable(feed)
    command = [str(binary), 'cli', 'changefeed', 'update', '--server', f'http://127.0.0.1:{c.port}',
        '--changefeed-id', feed, '--sink-uri', uri, '--no-confirm']
    output = c.run / ('update-' + feed + '.log')
    with output.open('w') as stream:
        result = subprocess.run(command, env=c.base, stdout=stream, stderr=subprocess.STDOUT, timeout=60)
    assert result.returncode == 0, (output.read_text(), c.run)
    assert durable(feed) == before, 'configuration update moved the SQL checkpoint'
    return dict(command=command, exit_code=result.returncode, log=str(output), checkpoint=before)


try:
    target.start()
    print('SQL timeout artifacts:', c.run, flush=True)
    log = open(c.run / 'proxy.log', 'w')
    proxy = subprocess.Popen(['python3', str(c.root / 'tests/scenarios/support/sql_timeout_proxy.py'), str(17100 + c.offset),
        str(c.down_port), str(control), str(evidence)], stdout=log, stderr=log)
    resources.append((proxy, log))
    c.wait(evidence.exists, 'timeout relay starts')
    server = c.launch(binary=binary)
    for feed, multi in [('readprepared', False), ('readmulti', True)]:
        scope, uri = create(feed, multi)
        point = source_commit(scope, 1)
        start = len(entries())
        arm(scope, 'delay')
        request('POST', 'changefeeds/' + feed + '/resume', {})
        delayed = fault(start, 'response_delay')
        assert durable(feed) < point
        assert c.sql(f'SELECT COUNT(*) FROM {scope}.a', True) == '0'
        caught(feed)
        equal(scope)
        after = entries()[start:]
        attempts = [v for v in after if v['kind'] == 'request' and v['command'] in [3, 23]
            and scope in v['sql'] and v['sql'].startswith(('INSERT INTO', 'REPLACE INTO'))]
        assert len(attempts) >= 2 and not control.exists(), (attempts, c.run)
        proofs.append(dict(kind=feed, source_commit=point, checkpoint=durable(feed), fault=delayed,
            dml_attempts=attempts, uri=uri, replica_read_timeout='3s', duplicate_multiplicity=2))
        request('DELETE', 'changefeeds/' + feed)
        check(feed + ' uses the URI read limit, rolls back unacknowledged DML and retries without duplicate keyless rows')

    for feed, multi in [('commitprepared', False), ('commitmulti', True)]:
        scope, uri = create(feed, multi)
        point = source_commit(scope, 1)
        start = len(entries())
        arm(scope, 'delay_commit')
        request('POST', 'changefeeds/' + feed + '/resume', {})
        delayed = fault(start, 'successful_commit_response_delay')
        assert durable(feed) >= point
        assert c.sql(f'SELECT COUNT(*) FROM {scope}.w', True) == '2'
        caught(feed)
        equal(scope)
        assert len([v for v in entries()[start:] if v['kind'] == 'successful_commit_response_delay']) == 1
        proofs.append(dict(kind=feed, source_commit=point, checkpoint=durable(feed), fault=delayed,
            uri=uri, committed_duplicate_multiplicity=2))
        request('DELETE', 'changefeeds/' + feed)
        check(feed + ' reconciles a real successful COMMIT after its response exceeds the read deadline')

    scope, uri = create('context', write='-4.95s', read='1s')
    point = source_commit(scope, 1)
    start = len(entries())
    arm(scope, 'prepare_delay', commands=(22,), delay=200)
    request('POST', 'changefeeds/context/resume', {})
    delayed = fault(start, 'prepare_delay')
    c.wait(lambda: request('GET', 'changefeeds/context')['state'] == 'failed', 'terminal execution deadline')
    failed = request('GET', 'changefeeds/context')
    assert durable('context') < point
    assert c.sql(f'SELECT COUNT(*) FROM {scope}.a', True) == '0'
    actual_dml = [v for v in entries()[start:] if v['kind'] == 'request' and v['command'] in [3, 23]
        and scope in v['sql'] and v['sql'].startswith(('INSERT INTO', 'REPLACE INTO', 'UPDATE', 'DELETE FROM'))]
    assert not actual_dml, actual_dml
    logs = (c.run / 'server-0.log').read_text()
    assert 'execution context deadline exceeded' in logs
    assert ('execute DMLs with error, retry later; feed=' + c.key('context')) not in logs
    pause('context')
    changed = update('context', uri.replace('write-timeout=-4.95s', 'write-timeout=1s'))
    request('POST', 'changefeeds/context/resume', {})
    caught('context')
    equal(scope)
    proofs.append(dict(kind='expired_context', source_commit=point, fault=delayed, failed_state=failed,
        actual_dml_before_recovery=actual_dml, update=changed, final_checkpoint=durable('context')))
    request('DELETE', 'changefeeds/context')
    check('slow Prepare finishes before a terminal expired-context error; updating the timeout preserves and recovers the backlog')

    scope, uri = create('merge', read='&read-timeout=5ms', replica_read='1s')
    point = source_commit(scope, 1)
    start = len(entries())
    arm(scope, 'delay', delay=400)
    request('POST', 'changefeeds/merge/resume', {})
    first_delay = fault(start, 'response_delay')
    caught('merge')
    equal(scope)
    def merged_attempts(start):
        return [v for v in entries()[start:] if v['kind'] == 'request' and v['command'] in [3, 23]
            and f'`{scope}`.`a`' in v['sql'] and v['sql'].startswith(('INSERT INTO', 'REPLACE INTO'))]
    first_attempts = merged_attempts(start)
    assert len(first_attempts) == 1, first_attempts
    pause('merge')
    changed = update('merge', uri.replace('read-timeout=&read-timeout=5ms', 'read-timeout=100ms'))
    second_point = source_commit(scope, 3)
    start = len(entries())
    arm(scope, 'delay', delay=400)
    request('POST', 'changefeeds/merge/resume', {})
    second_delay = fault(start, 'response_delay')
    caught('merge')
    equal(scope)
    second_attempts = merged_attempts(start)
    assert len(second_attempts) >= 2, second_attempts
    proofs.append(dict(kind='replica_merge_and_paused_update', source_commits=[point, second_point],
        initial_uri=uri, first_fault=first_delay, second_fault=second_delay, update=changed,
        first_attempts=first_attempts, second_attempts=second_attempts, final_checkpoint=durable('merge')))
    request('DELETE', 'changefeeds/merge')
    check('empty first URI timeout retains replica configuration; a paused URI update changes the live deadline without moving the checkpoint')

    scope, uri = create('ddl', read='100ms')
    start = len(entries())
    arm(scope, 'dribble', delay=0, prefixes=['ALTER TABLE'], chunk=1, interval_ms=20)
    c.sql(f'ALTER TABLE {scope}.a ADD c INT DEFAULT 7')
    request('POST', 'changefeeds/ddl/resume', {})
    caught('ddl')
    pieces = [v for v in entries()[start:] if v['kind'] == 'response_fragment']
    assert len(pieces) > 6 and pieces[-1]['at'] - pieces[0]['at'] > .1, (pieces, c.run)
    requests = [v for v in entries()[start:] if v['kind'] == 'request' and scope in v['sql']
        and re.sub(r'^/\*.*?\*/\s*', '', v['sql']).startswith('ALTER TABLE')]
    assert len(requests) == 1, (requests, c.run)
    assert c.sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{scope}' AND table_name='a' AND column_name='c'", True) == '1'
    proofs.append(dict(kind='ddl_progress', uri=uri, packets=pieces, statements=requests, checkpoint=durable('ddl')))
    request('DELETE', 'changefeeds/ddl')
    check('DDL keeps reading a progressing response beyond one read interval without a total query timer or duplicate ALTER')
    c.stop(server)
    receipt['completed'] = True
finally:
    c.cleanup()
    for proc, log in reversed(resources):
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)
        log.close()
    target.stop()
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest() == digest,
        owned_processes_stopped=all(proc.poll() is not None for proc, _ in c.servers + resources)
            and target.proc is None and target.cid is None)
    if evidence.exists():
        receipt['protocol_evidence'] = dict(path=str(evidence), sha256=hashlib.sha256(evidence.read_bytes()).hexdigest())
    (c.run / 'verification.json').write_text(json.dumps(receipt, indent=2) + '\n')
    print('Receipt:', c.run / 'verification.json', flush=True)
