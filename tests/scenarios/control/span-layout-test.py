#!/usr/bin/env python3
"""Durable source span placement over real event-service and SQL delivery.

This qualifies the internal source placement API, not native dispatcher APIs
or independently owned sink dispatchers. An existing real TiKV source is used;
the SQL target is private to this run.
"""
from pathlib import Path
import copy
import hashlib
import json
import os
import urllib.error
import urllib.request
import uuid
import control_test as c
import shared_sql_target as target

source = int(os.environ.get('SPAN_LAYOUT_SOURCE_OFFSET', '0'))
c.up_port = 4000 + source
c.base.update(UPSTREAM=f'mysql://root@127.0.0.1:{c.up_port}',
              PD=f'http://127.0.0.1:{2379+source}', STATUS=f'http://127.0.0.1:{10080+source}')
binary = Path(os.environ['SPAN_LAYOUT_BINARY']).resolve()


def sha(path):
    with Path(path).open('rb') as file:
        return hashlib.file_digest(file, 'sha256').hexdigest()


digest = sha(binary)
db = 'spans_' + hashlib.sha256(c.run.name.encode()).hexdigest()[:12]
checks = []
receipt = dict(completed=False, binary=dict(path=str(binary), sha256=digest),
               driver=dict(path=str(Path(__file__).resolve()), sha256=sha(__file__)), checks=checks,
               scope='durable source ranges, real HTTP event-service and existing catalog SQL sink; native dispatcher scheduling remains incomplete')


def request(method, path, body=None, at=None, expected=200):
    at = c.port if at is None else at
    req = urllib.request.Request(f'http://127.0.0.1:{at}' + path, method=method,
        data=None if body is None else json.dumps(body).encode(), headers={'Content-Type': 'application/json'})
    try:
        response = urllib.request.urlopen(req, timeout=60)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        value = json.load(response)
        assert response.status == expected, (path, response.status, value, c.run)
        return value


def status(at):
    return request('GET', '/api/v2/status', at=at)


def spawn(at, directory):
    log = (c.run / f'server-{len(c.servers)}.log').open('w')
    process = c.subprocess.Popen([str(binary), 'server', '--listen', f'127.0.0.1:{at}',
        '--data-dir', str(directory), '--cluster-id', c.cdc_cluster], env=c.base, stdout=log, stderr=log)
    c.servers.append((process, log))
    def ready():
        assert process.poll() is None, log.name
        try:
            return status(at).get('pid') == process.pid
        except OSError:
            return False
    c.wait(ready, 'span capture starts', attempts=1200)
    return process


def check(message):
    checks.append(message)
    print('PASS: source span layout', message, flush=True)


def now():
    return int(c.sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))


def feed_info():
    return request('GET', '/api/v2/changefeeds/main')


def caught():
    point = now()
    def ready():
        info = feed_info()
        assert info['state'] != 'failed', (info, c.run)
        return info.get('checkpoint_ts', 0) >= point
    c.wait(ready, 'catalog SQL catches span barrier', attempts=1200)
    for query in [f'SELECT id,n FROM {db}.t ORDER BY id', f'SELECT n,COUNT(*) FROM {db}.w GROUP BY n ORDER BY n']:
        assert c.sql(query) == c.sql(query, True), (query, c.run)
    return point


def copied_rows():
    prefix = c.key('main') + '/table/'
    return int(c.sql(f"SELECT COALESCE(SUM(rows_copied),0) FROM tidb_cdc.snapshots WHERE LEFT(feed,{len(prefix)})='{prefix}'", True))


def transaction(n):
    c.sql(f'BEGIN; UPDATE {db}.t SET n=n+1; INSERT INTO {db}.w VALUES({n}),({n}); COMMIT')


def sessions(at):
    return request('GET', '/api/rust/source/subscriptions', at=at)


def plan():
    return request('GET', '/api/rust/changefeeds/main/source-spans')


def put(spans, revision=None, expected=200):
    return request('PUT', '/api/rust/changefeeds/main/source-spans',
                   dict(table_id=table, revision=plan()['revision'] if revision is None else revision, spans=spans), expected=expected)


def installed(expected, addresses, revision, coordinator=None):
    found = []
    def ready():
        found.clear()
        for at in addresses:
            value = sessions(at)
            for session in value['items']:
                if session['feed'] == c.key('main') and session.get('assignment'):
                    found.append(dict(capture=value['capture_id'], at=at, **session))
        actual = {s['assignment']['replica']: s for s in found}
        if len(found) != len(expected) or set(actual) != {r['id'] for r in expected}:
            return False
        return all(actual[r['id']]['span'] == r['span']
                   and actual[r['id']]['capture'] == r['capture']
                   and actual[r['id']]['assignment']['revision'] == revision
                   and (coordinator is None or actual[r['id']]['coordinator'] == coordinator)
                   for r in expected)
    c.wait(ready, 'actual source actors match the durable span plan', attempts=1200)
    return copy.deepcopy(found)


def comparable(raw):
    result = bytearray()
    while len(raw) >= 8:
        result += raw[:8] + b'\xff'
        raw = raw[8:]
    padding = 8 - len(raw)
    return list(result + raw + b'\0' * padding + bytes([255-padding]))


def replica(start, end, capture):
    return dict(id=str(uuid.uuid4()), capture=capture, span=dict(table_id=table, start=list(start), end=list(end)))


try:
    assert not c.is_mysql and os.environ.get('SQL_TARGET_TIKV') == '1'
    target.start()
    setup = f'CREATE DATABASE {db}; CREATE TABLE {db}.t(id INT PRIMARY KEY,n INT); INSERT INTO {db}.t VALUES(1,10),(2,20),(3,30),(4,40); CREATE TABLE {db}.w(n INT); INSERT INTO {db}.w VALUES(7),(7)'
    c.sql(setup)
    c.sql(setup, True)
    first_at = c.port
    second_at = c.port + 1
    third_at = c.port + 2
    first = spawn(first_at, c.run / 'state')
    c.wait(lambda: status(first_at).get('is_owner'), 'initial coordinator elected', attempts=1200)
    uri = c.base['DOWNSTREAM'] + '/?worker-count=2&enable-ddl-ts=false&cache-prep-stmts=false&multi-stmt-enable=false'
    request('POST', '/api/v2/changefeeds', dict(changefeed_id='main', start_ts=now(), sink_uri=uri,
        replica_config=dict(force_replicate=True, filter=dict(rules=[db+'.*']))), expected=200)
    caught()
    copied = copied_rows()
    assert sessions(first_at)['total'] == 0
    owner = sessions(first_at)['capture_id']
    table = int(c.sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='t'"))
    prefix = b't' + (table ^ (1 << 63)).to_bytes(8, 'big') + b'_r'
    start, end = comparable(prefix), comparable(prefix[:-1] + b's')
    middle = comparable(prefix + (3 ^ (1 << 63)).to_bytes(8, 'big'))
    split = [replica(start, middle, owner), replica(middle, end, owner)]
    value = put(split)
    receipt['initial'] = installed(split, [first_at], value['revision'])
    transaction(8)
    caught()
    c.wait(lambda: all(s['rows'] > 0 for s in installed(split, [first_at], value['revision'])), 'both logical streams receive rows')
    assert copied_rows() == copied
    check('a durable layout converts a single-capture local source into two actual bounded HTTP streams without repeating snapshots')

    stable = plan()
    put(split, revision=stable['revision']-1, expected=409)
    invalid = copy.deepcopy(split)
    invalid[0]['span']['end'].append(0)
    put(invalid, expected=400)
    invalid = copy.deepcopy(split)
    invalid[0]['capture'] = 'missing-capture'
    put(invalid, expected=400)
    assert plan() == stable
    check('stale revisions, overlapping ranges and absent target captures are rejected before changing the durable layout')

    second = spawn(second_at, c.run / 'second')
    c.wait(lambda: len(request('GET', '/api/v2/captures')['items']) == 2, 'second source capture joins')
    destination = sessions(second_at)['capture_id']
    before = feed_info()['checkpoint_ts']
    moved = copy.deepcopy(split)
    moved[1]['capture'] = destination
    old_revision = value['revision']
    value = put(moved)
    active = installed(moved, [first_at, second_at], value['revision'])
    assert all(int(s['starts'][str(table)]) >= before for s in active)
    receipt['moved'] = active
    transaction(9)
    caught()
    check('changing one range owner creates the matching stream on its target capture from the acknowledged SQL prefix')

    sample = active[0]
    catalog = json.loads(c.metadata('main', 'schema_json'))
    schema = next(t['schema'] for t in catalog['tables'] if t['schema']['id'] == table)
    body = dict(source=int(c.key('main').split(':')[0]), coordinator=sample['coordinator'], epoch=sample['epoch'],
        capture=sample['capture'], feed=c.key('main'), checkpoint=feed_info()['checkpoint_ts'], old_values=True,
        tables=[schema], sorter=dict(memory_quota_bytes=1<<20, disk_quota_bytes=1<<24),
        span=sample['span'], assignment=sample['assignment'])
    for field, replacement in [('revision', old_revision), ('replica', 'not-assigned')]:
        invalid = copy.deepcopy(body)
        invalid['assignment'][field] = replacement
        request('POST', '/api/rust/source/stream', invalid, at=sample['at'], expected=503)
    invalid = copy.deepcopy(body)
    invalid['span'] = moved[1]['span'] if sample['span'] == moved[0]['span'] else moved[0]['span']
    request('POST', '/api/rust/source/stream', invalid, at=sample['at'], expected=503)
    installed(moved, [first_at, second_at], value['revision'])
    check('the actual event-service rejects stale plan revisions, unknown replicas and a sibling range before allocating a stream')

    saved = plan()
    request('POST', '/api/v2/changefeeds/main/pause', {})
    c.wait(lambda: all(sessions(at)['total'] == 0 for at in [first_at, second_at]), 'pause closes all bounded streams')
    transaction(90)
    assert c.sql(f'SELECT COUNT(*) FROM {db}.w WHERE n=90', True) == '0'
    assert plan() == saved
    request('POST', '/api/v2/changefeeds/main/resume', {})
    installed(moved, [first_at, second_at], value['revision'])
    caught()
    check('pause preserves durable range intent and stops delivery; resume reopens the same range identities and consumes the paused transaction once')

    before = feed_info()['checkpoint_ts']
    merged = [replica(start, end, destination)]
    value = put(merged)
    receipt['merged'] = installed(merged, [first_at, second_at], value['revision'])
    assert int(receipt['merged'][0]['starts'][str(table)]) >= before
    transaction(10)
    caught()
    assert copied_rows() == copied
    check('merging actual source owners replaces both old range identities with one full-range stream and preserves exact weak-key delivery')

    c.stop(first, crash=True)
    c.port = second_at
    c.wait(lambda: status(second_at).get('is_owner'), 'surviving capture becomes coordinator', attempts=1200)
    assert plan()['plan'] == value['plan']
    receipt['owner_recovery'] = installed(merged, [second_at], value['revision'], coordinator=destination)
    transaction(11)
    caught()
    check('coordinator process loss preserves the durable layout and reopens its bounded HTTP stream even with only one capture')

    third = spawn(third_at, c.run / 'third')
    c.wait(lambda: len(request('GET', '/api/v2/captures')['items']) == 2, 'new source-only capture joins')
    remote = copy.deepcopy(merged)
    remote[0]['capture'] = sessions(third_at)['capture_id']
    value = put(remote)
    installed(remote, [second_at, third_at], value['revision'])
    c.stop(third, crash=True)
    transaction(12)
    c.wait(lambda: plan()['revision'] > value['revision'] and plan()['plan']['tables'][str(table)]['spans'][0]['capture'] == destination,
           'lost source owner is durably reassigned', attempts=1800)
    value = plan()
    fallback = value['plan']['tables'][str(table)]['spans']
    assert fallback[0]['id'] == remote[0]['id'] and fallback[0]['span'] == remote[0]['span']
    receipt['source_failover'] = installed(fallback, [second_at], value['revision'], coordinator=destination)
    caught()
    check('source-capture loss commits a new placement revision, retaining span identity and bounds while recovering the missing transaction once')

    feed = c.key('main')
    request('DELETE', '/api/rust/changefeeds/main')
    c.wait(lambda: sessions(second_at)['total'] == 0, 'removal closes bounded source streams')
    address = f'/tidb/ticdc-rs/{c.cdc_cluster}/maintainers/' + hashlib.sha256((feed+'/source-spans').encode()).hexdigest()
    record = c.etcd_request('range', dict(key=c.encoded(address)))['kvs'][0]
    assert json.loads(c.base64.b64decode(record['value'])) == dict(tables={}) and int(record.get('lease', 0)) == 0
    request('POST', '/api/v2/changefeeds', dict(changefeed_id='main', start_ts=now(), sink_uri=uri,
        replica_config=dict(force_replicate=True, filter=dict(rules=[db+'.*']))), expected=200)
    transaction(13)
    caught()
    assert not plan()['plan']['tables'] and sessions(second_at)['total'] == 0
    request('DELETE', '/api/rust/changefeeds/main')
    c.stop(second)
    check('removal clears durable source layout intent; recreating the same feed does not reuse its old ranges or repeat keyless rows')
    receipt['completed'] = True
finally:
    c.cleanup()
    target.stop()
    receipt['binary_unchanged'] = sha(binary) == digest
    receipt['owned_processes_stopped'] = all(p.poll() is not None for p, _ in c.servers) and not target.cluster and target.proc is None and target.cid is None
    (c.run / 'verification.json').write_text(json.dumps(receipt, indent=2) + '\n')
    print('Source layout verification:', c.run / 'verification.json', flush=True)
