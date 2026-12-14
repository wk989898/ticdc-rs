#!/usr/bin/env python3
"""Crash recovery of native broker configuration publication and SQL binding.

Needs a real Source, a disposable SQL registry, a broker, and a failpoint build.
The caller owns these services; this driver owns and stops only its captures.
"""
import concurrent.futures
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import urllib.error
import urllib.request
import control_test as c

binary = Path(os.environ['NATIVE_MQ_BINARY']).resolve()
dump = Path(os.environ['NATIVE_MQ_DUMP']).resolve()
kind = os.environ.get('NATIVE_MQ_KIND', 'kafka')
assert kind in ['kafka', 'pulsar']
brokers = os.environ['KAFKA_BROKERS' if kind == 'kafka' else 'PULSAR_BROKER']
db = 'mu_' + hashlib.sha256(c.run.name.encode()).hexdigest()[:12]
topic = db + '_events'
routed = db + '_' + db + '_t'
expression = db + '_{schema}_{table}'
if kind == 'pulsar':
    topic = 'persistent://public/default/' + topic
    routed = 'persistent://public/default/' + routed
    expression = 'persistent://public/default/' + expression
uri = f'{"kafka://" + brokers if kind == "kafka" else brokers}/{topic}?protocol=canal-json&enable-tidb-extension=true&partition-num=3'
checks = []
receipt = dict(completed=False, kind=kind, checks=checks, driver_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(), binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest())
pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)


def api(method, path, body=None, expected=200):
    request = urllib.request.Request(f'http://127.0.0.1:{c.port}/api/v2/{path}', method=method,
        data=None if body is None else json.dumps(body).encode(), headers={'Content-Type': 'application/json'})
    try:
        response = urllib.request.urlopen(request, timeout=45)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        value = json.load(response)
        statuses = expected if isinstance(expected, tuple) else (expected,)
        assert response.code in statuses, (response.code, value, path, c.run)
        return value


def check(text):
    checks.append(text)
    print('PASS: native MQ update', text, flush=True)


def desired():
    _, record = c.shared_record()
    return json.loads(c.base64.b64decode(record['value']))['feeds']['main']


def binding():
    return json.loads(c.sql(f"SELECT config_json FROM tidb_cdc.sink_bindings WHERE feed='{c.key('main')}'", True))


def save_binding(value):
    # Hex encoding keeps fixture JSON out of the SQL parser's escape rules.
    encoded = json.dumps(value).encode().hex()
    c.sql(f"UPDATE tidb_cdc.sink_bindings SET config_json=CONVERT(0x{encoded} USING utf8mb4) WHERE feed='{c.key('main')}'", True)


def replica(partition):
    return dict(filter=dict(rules=[db + '*.*']), sink=dict(dispatchers=[
        dict(matcher=[db + '*.*'], topic=expression, partition=partition, columns=['ID'])]))


def caught():
    point = int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    def ready():
        state = api('GET', 'changefeeds/main')
        assert state['state'] != 'failed', state
        return state['state'] == 'normal' and state['checkpoint_ts'] >= point
    c.wait(ready, 'MQ checkpoint', attempts=1800)
    return point


def start():
    process = c.launch(binary=binary)
    def initialized():
        try:
            return c.api('GET')['items'] is not None
        except (OSError, AssertionError):
            return False
    c.wait(initialized, 'manager initialized')
    return process


def pause():
    api('POST', 'changefeeds/main/pause', {})
    c.wait(lambda: desired()['state'] == 'stopped' and not desired()['draining'], 'feed drained')


def resume_after_restart(expected=200):
    # Owner readiness precedes completion of the per-feed startup fence.
    result = None
    def ready():
        nonlocal result
        result = api('POST', 'changefeeds/main/resume', {}, expected=(expected, 409))
        if result.get('error_code') != 'CDC:Err409':
            return True
        assert result['error_msg'] == 'changefeed lifecycle operation is still draining', result
        return False
    c.wait(ready, 'startup fencing completes before resuming')
    return result


def wait_intent(pending):
    def ready():
        if pending.done():
            raise AssertionError(('update ended before its pause', pending.result()))
        return desired().get('mq_rebind') is not None
    c.wait(ready, 'durable update intent')


def arm(name):
    request = urllib.request.Request(f'http://127.0.0.1:{c.port}/debug/failpoints', method='POST',
        data=json.dumps(dict(name=name, expr='pause')).encode(), headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(request, timeout=10) as response:
        assert response.status == 200


try:
    if kind == 'pulsar':
        for name in [topic, routed]:
            address = os.environ['PULSAR_ADMIN'] + '/admin/v2/persistent/public/default/' + name.rsplit('/', 1)[1] + '/partitions'
            request = urllib.request.Request(address, method='PUT', data=b'3', headers={'Content-Type':'application/json'})
            with urllib.request.urlopen(request, timeout=20) as response:
                assert response.status == 204
    c.sql(f'CREATE DATABASE {db};CREATE TABLE {db}.t(id INT PRIMARY KEY,n INT)')
    process = start()
    api('POST', 'changefeeds', dict(changefeed_id='main', sink_uri=uri, replica_config=replica('table')))
    c.sql(f'INSERT INTO {db}.t VALUES(1,10)')
    caught()
    pause()
    initial = binding()
    receipt['initial_binding'] = initial
    for serial, (stage, rule) in enumerate([('Intent', 'columns'), ('SQL', 'index-value')], 2):
        old = binding()
        arm('ticdc-rs/server/MQBindingAfter' + stage)
        pending = pool.submit(api, 'PUT', 'changefeeds/main', dict(replica_config=replica(rule)))
        wait_intent(pending)
        intent = desired()['mq_rebind']
        assert intent['before'] == old and intent['after'] != old, intent
        if stage == 'Intent':
            assert binding() == old
        else:
            c.wait(lambda: binding() == intent['after'], 'SQL committed before process crash')
        receipt[stage] = dict(intent=intent, observed_binding=binding(), pid=process.pid)
        c.stop(process, crash=True)
        try:
            pending.result(timeout=10)
        except (OSError, TimeoutError, c.http.client.HTTPException):
            pass
        else:
            raise AssertionError('paused update unexpectedly returned success')
        # Source writes while the stopped feed has a pending durable transition.
        c.sql(f'INSERT INTO {db}.t VALUES({serial},{serial * 10})')
        process = start()
        resume_after_restart()
        caught()
        assert binding() == intent['after']
        assert desired().get('mq_rebind') is None
        check(f'crash after {stage} replays the intended binding, clears intent, and delivers subsequent Source writes')
        pause()

    # A newer SQL binding must survive an older persisted intent. Exercise the
    # real API reconciliation with a deliberately conflicting registry row.
    old = binding()
    arm('ticdc-rs/server/MQBindingAfterIntent')
    pending = pool.submit(api, 'PUT', 'changefeeds/main', dict(replica_config=replica('ts')))
    wait_intent(pending)
    intent = desired()['mq_rebind']
    c.stop(process, crash=True)
    try:
        pending.result(timeout=10)
    except (OSError, TimeoutError, c.http.client.HTTPException):
        pass
    newer = copy.deepcopy(intent['after'])
    newer['native_router']['rules'][0]['partition'] = 'table'
    assert newer != old and newer != intent['after']
    save_binding(newer)
    process = start()
    error = resume_after_restart(expected=500)
    assert error['error_code'] == 'CDC:Err500', error
    logs = '\n'.join(p.read_text() for p in c.run.glob('server-*.log'))
    assert 'MQ binding update was superseded or durable configuration changed' in logs
    assert desired()['state'] == 'stopped', desired()
    assert binding() == newer
    assert desired().get('mq_rebind') == intent
    check('reconciliation rejects a superseded binding without overwriting it or clearing the durable intent')
    # Restore the interrupted transaction's legitimate predecessor, then finish.
    save_binding(old)
    api('POST', 'changefeeds/main/resume', {})
    caught()
    assert binding() == intent['after'] and desired().get('mq_rebind') is None
    c.sql(f'ALTER TABLE {db}.t ADD extra INT DEFAULT 7;INSERT INTO {db}.t VALUES(4,40,9);CREATE DATABASE {db}_ddl')
    caught()
    output = subprocess.run([str(dump), brokers, topic + ',' + routed], capture_output=True, text=True, timeout=60)
    assert output.returncode == 0, output.stderr
    (c.run/'broker-records.jsonl').write_text(output.stdout)
    seen = set()
    partitions = set()
    schema_ddl = table_ddl = False
    for line in output.stdout.splitlines():
        item = json.loads(line)
        event = json.loads(c.base64.b64decode(item['value']))
        if event.get('database') == db + '_ddl' and event.get('type') == 'QUERY' and event.get('isDdl'):
            assert event['sql'].startswith('CREATE DATABASE '), event
            assert item['topic'] == topic, item
            schema_ddl = True
        if event.get('database') == db and event.get('table') == 't' and event.get('type') == 'ALTER':
            assert item['topic'] == routed, item
            table_ddl = True
        if event.get('database') == db and event.get('table') == 't' and event.get('type') in ['INSERT', 'UPDATE']:
            assert item['topic'] == routed, item
            seen.update((int(row['id']), int(row['n'])) for row in event['data'])
            partitions.add(item['partition'])
    assert {(1,10), (2,20), (3,30), (4,40)} <= seen, seen
    assert schema_ddl and table_ddl, (schema_ddl, table_ddl)
    assert c.sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}'", True) == '0'
    receipt.update(delivered=sorted(seen), partitions=sorted(partitions))
    check('independent broker consumer observes all four values on the routed topic, table DDL on that topic, and schema DDL on the default topic; registry SQL has no user tables')
    api('DELETE', 'changefeeds/main')
    receipt['completed'] = True
except BaseException as error:
    receipt['error'] = repr(error)
    raise
finally:
    pool.shutdown(wait=True)
    c.cleanup()
    receipt.update(owned_processes_stopped=all(p.poll() is not None for p,_ in c.servers),
        binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest() == receipt['binary_sha256'])
    (c.run/'native-mq-update-verification.json').write_text(json.dumps(receipt, indent=2)+'\n')
    print('NATIVE_MQ_RECEIPT', c.run, receipt['completed'], flush=True)
