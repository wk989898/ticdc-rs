#!/usr/bin/env python3
"""Native debug API over a real controller; ordinary builds keep sites inert."""
from control_test import *
import hashlib

binary = root / 'target/debug/ticdc-rs'
digest = hashlib.sha256(binary.read_bytes()).hexdigest()
checks = []
receipt = dict(completed=False, binary_sha256=digest, checks=checks)

def debug(method, body=None, path='/debug/failpoints', expected=200):
    request = urllib.request.Request(f'http://127.0.0.1:{port}'+path, method=method,
        data=None if body is None else body.encode(), headers={'Content-Type':'application/json'})
    try:
        response = urllib.request.urlopen(request, timeout=10)
    except urllib.error.HTTPError as error:
        response = error
    value = json.load(response)
    assert response.code == expected, (method,path,response.code,value)
    return value

def check(text):
    checks.append(text)
    print(f'PASS: {label} failpoint API {text}',flush=True)

def caught():
    barrier = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        state = info('guard')
        assert state['state'] != 'failed', state
        return state['snapshot_done'] and state['checkpoint_tso'] >= barrier
    wait(ready,'ordinary build checkpoint after admitted CDC events')

try:
    print(f'Failpoint API artifacts: {run}',flush=True)
    base.pop('SINK_URI',None); base.pop('KAFKA_ROUTES_JSON',None)
    # A production build must not parse or execute this environment value.
    base['TICDC_RS_FAILPOINTS'] = 'deliberately invalid environment syntax'
    server = launch()
    fixture = json.loads((root/'tests/fixtures/failpoint-api-native.json').read_text())
    commands = []
    for step in fixture['steps']:
        if step['method'] == 'EVAL':
            continue
        actual = debug(step['method'],step.get('body'),step['path'],step['status'])
        if step['status'] < 400:
            assert actual == step['response'], (step,actual)
        else:
            assert actual.get('error_msg'),(step,actual)
            if 'response' in step:
                assert actual['error_code'] == step['response']['error_code'],(step,actual)
        commands.append(dict(method=step['method'],path=step['path'],status=step['status']))
    (run/'api-commands.json').write_text(json.dumps(commands,indent=2)+'\n')
    assert len(commands) == 39
    check('39 native HTTP cases preserve binding, sorted API-only lists, replacements, idempotent deletion and RFC status codes')

    db = 'failpoint_'+re.sub('[^A-Za-z0-9]','_',run.name)
    sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.t(id INT PRIMARY KEY,a INT); INSERT INTO {db}.t VALUES(0,0)')
    for name,expr in [
        ('ticdc-rs/capture/InjectForceReconnect','return(true)'),
        ('ticdc-rs/collector/FailpointAPITestValue','return("must-not-run-in-ordinary-build")')]:
        debug('POST',json.dumps(dict(name=name,expr=expr)))
    assert 'failpoint api test value' not in (run/'server-0.log').read_text()
    api('POST',body=dict(changefeed_id='guard',filter=dict(rules=[db+'.*'])),expected=201)
    caught()
    for value in range(1,13):
        sql(f'INSERT INTO {db}.t VALUES({value},{value})')
        assert server.poll() is None,run
        time.sleep(1)
    caught()
    query=f'SELECT id,a FROM {db}.t ORDER BY id'
    assert sql(query) == sql(query,True)
    assert sql(f'SELECT COUNT(*) FROM {db}.t',True) == '13'
    logs=(run/'server-0.log').read_text()
    assert 'inject force reconnect' not in logs
    assert 'failpoint api test value' not in logs
    check('ordinary build ignores malformed TICDC_RS_FAILPOINTS and API-enabled injections while real CDC continues for longer than the 10-second reconnect interval')
    api('DELETE','/guard')
    stop(server)
    receipt.update(completed=True,api_cases=len(commands),rows=13,observed_seconds=12,
                   binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==digest,
                   owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
finally:
    cleanup()
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
