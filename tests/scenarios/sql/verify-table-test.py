#!/usr/bin/env python3
"""Validate preflight HTTP responses against a real catalog and local expectations."""
from control_test import *
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading

db = 'VH_Mixed_É_' + run.name.replace('.', '_').replace('-', '_')
evidence = dict(comparisons=[], completed=False)


def post(base_url, route, raw, query=''):
    if not isinstance(raw, bytes):
        raw = json.dumps(raw, ensure_ascii=False).encode()
    request = urllib.request.Request(base_url + '/api/v2/' + route + query,
        data=raw, method='POST', headers={'Content-Type': 'text/plain'})
    try:
        response = urllib.request.urlopen(request, timeout=40)
    except urllib.error.HTTPError as error:
        response = error
    data = response.read()
    return response.code, json.loads(data) if data else None


def compare(name, body, route='verify_table', query='', expected=None, rfc=None):
    a = post(f'http://127.0.0.1:{port}', route, body, query)
    if expected is not None:
        assert a[0] == expected, (name, a, run)
    if rfc is not None:
        assert a[1]['error_code'] == rfc, (name, a, run)
    raw = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False).encode()
    evidence['comparisons'].append(dict(name=name, route=route, query=query,
        request_sha256=hashlib.sha256(raw).hexdigest(), response=a))
    return a[1]


def request(table='pk', **replica):
    return dict(start_ts=ts, sink_uri='kafka://localhost:9092/topic',
        replica_config=dict(filter=dict(rules=[db + '.' + table]),
                            sink=dict(protocol='canal-json'), **replica))


def check(message):
    print(f'PASS: {label} preflight HTTP {message}', flush=True)


try:
    print('Preflight HTTP artifacts: ' + str(run), flush=True)
    sql(f'''CREATE DATABASE `{db}`;
      CREATE TABLE `{db}`.pk(id INT PRIMARY KEY CLUSTERED);
      CREATE TABLE `{db}`.composite(a INT,b INT,PRIMARY KEY(a,b) CLUSTERED);
      CREATE TABLE `{db}`.nonclustered(id INT PRIMARY KEY NONCLUSTERED);
      CREATE TABLE `{db}`.nokey(id INT);
      CREATE TABLE `{db}`.nullable(n INT UNIQUE);
      CREATE TABLE `{db}`.uk(n INT NOT NULL UNIQUE);
      CREATE TABLE `{db}`.mixed_nullable(a INT NOT NULL,b INT,UNIQUE KEY u(a,b));
      CREATE TABLE `{db}`.expr(n INT NOT NULL,UNIQUE KEY only_expr((n+1)));
      CREATE TABLE `{db}`.virtual_key(n INT,g INT AS(n*2) VIRTUAL NOT NULL,UNIQUE KEY u(g));
      CREATE TABLE `{db}`.stored_key(n INT,g INT AS(n*2) STORED NOT NULL,UNIQUE KEY u(g));
      CREATE TABLE `{db}`.vector(id INT PRIMARY KEY,v VECTOR(3));
      CREATE TABLE `{db}`.part(id INT PRIMARY KEY) PARTITION BY RANGE(id)
        (PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE);
      CREATE TABLE `{db}`.global_key(id INT PRIMARY KEY,n INT NOT NULL,UNIQUE KEY u(n) GLOBAL)
        PARTITION BY HASH(id) PARTITIONS 2;
      CREATE TABLE `{db}`.`Σ`(id INT PRIMARY KEY);
      CREATE TABLE `{db}`.`ς`(id INT PRIMARY KEY);
      CREATE TABLE `{db}`.`İ`(id INT PRIMARY KEY);
      CREATE VIEW `{db}`.v AS SELECT id FROM `{db}`.pk;
      CREATE SEQUENCE `{db}`.seq;
      CREATE TABLE `{db}`.nonunique(id INT PRIMARY KEY,n INT,KEY ordinary(n));
      CREATE TABLE `{db}`.alternate(id INT PRIMARY KEY,n INT NOT NULL,UNIQUE KEY alternate_key(n));''')
    server = launch()
    ts = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    with urllib.request.urlopen(base['PD'] + '/pd/api/v1/gc/safepoint', timeout=5) as response:
        evidence['gc_safe_point'] = json.load(response)['gc_safe_point']
    zero_status = settle_preflight_visibility()
    evidence['zero_snapshot_status'] = zero_status
    original = compare('selected real catalog', request('*'), expected=200)
    for route in ['get_all_tables', 'verify_table']:
        compare('future TSO', dict(request('*'), start_ts=(1 << 64)-1), route, expected=200)
        compare('classic query parameters', request('*'), route, '?keyspace=other&unused=x', expected=200)
        for name, raw in [('null root', b'null'), ('null replica', b'{"replica_config":null}'),
                         ('null dispatcher', b'{"replica_config":{"sink":{"dispatchers":[null]}}}'),
                         ('null selector', b'{"replica_config":{"sink":{"column_selectors":[null]}}}')]:
            compare(name, raw, route, expected=500)
        for name, raw in [('trailing JSON', b'{} []'), ('invalid UTF8', b'{"unknown":"\xff"}'),
                         ('large body', b'{"unused":"' + b'x'*100000 + b'"}'),
                         ('case folded key', b'{"REPLICA_CONFIG":{"CaSe_SeNsItIvE":true}}')]:
            compare(name, raw, route, expected=zero_status)
        body = request()
        body['replica_config']['filter']['event_filters'] = [dict(ignore_event=['unsupported'])]
        compare('invalid event RFC', body, route, expected=500, rfc='CDC:ErrInvalidIgnoreEventType')
    check('matches raw binding, nil recovery, large bodies, future TSO and classic query semantics')

    for name, columns in [('keep alternate unique', ['n']), ('drop every unique', ['missing'])]:
        body = request('alternate')
        body['replica_config']['sink']['column_selectors'] = [dict(matcher=[db + '.*'], columns=columns)]
        compare(name, body, expected=200 if name == 'keep alternate unique' else 500)
    body = request('nonunique')
    body['replica_config']['sink']['dispatchers'] = [dict(matcher=[db + '.*'], partition='index-value', index='ordinary')]
    compare('nonunique dispatcher index', body, expected=500, rfc='CDC:ErrDispatcherFailed')
    check('validates a real nonunique dispatcher index and retention of an alternate unique key')

    class SlowStorage(BaseHTTPRequestHandler):
        def do_HEAD(self):
            time.sleep(4)
            self.send_response(404)
            self.end_headers()
        def log_message(self, *args):
            pass
    slow = ThreadingHTTPServer(('127.0.0.1', 0), SlowStorage)
    thread = threading.Thread(target=slow.serve_forever, daemon=True)
    thread.start()
    try:
        body = request()
        body['replica_config']['consistent'] = dict(level='eventual', storage=
            f's3://bucket/prefix?endpoint=http://127.0.0.1:{slow.server_port}&provider=ceph&region=us-east-1&access-key=owned&secret-access-key=owned')
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(compare, 'storage timeout', body, expected=500, rfc='CDC:ErrInvalidReplicaConfig')
            time.sleep(.25)
            started = time.monotonic()
            with urllib.request.urlopen(f'http://127.0.0.1:{port}/api/v2/tso', data=b'', timeout=2) as response:
                assert response.code == 200
            evidence['tso_during_storage_seconds'] = time.monotonic() - started
            assert evidence['tso_during_storage_seconds'] < 2
            pending.result(timeout=15)
    finally:
        slow.shutdown()
        slow.server_close()
        thread.join(timeout=5)
    check('bounds storage checks and serves TSO while verification is waiting on storage')

    evidence['comparison_count'] = len(evidence['comparisons'])
    evidence['original_catalog'] = original
    evidence['completed'] = True
    print(f'Compared {len(evidence["comparisons"])} HTTP responses against local assertions', flush=True)
finally:
    (run / 'comparison.json').write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + '\n')
    try:
        sql(f'DROP DATABASE IF EXISTS `{db}`')
    finally:
        cleanup()
