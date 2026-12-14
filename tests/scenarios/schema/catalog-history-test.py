#!/usr/bin/env python3
"""Real history loss, default-build isolation and counted GC fault recovery."""
from control_test import *
import hashlib

production = Path(os.environ['HISTORY_PRODUCTION_BINARY']).resolve()
instrumented = Path(os.environ['HISTORY_FAILPOINT_BINARY']).resolve()
fault = 'ticdc-rs/schema/getAllPhysicalTablesGCFastFail=1*return(true)'
fault_environment = dict(base, TICDC_RS_FAILPOINTS=fault)
clean_environment = dict(base, TICDC_RS_FAILPOINTS='')
checks = []
receipt = dict(completed=False, checks=checks)
db = 'history_' + run.name.replace('.', '_').replace('-', '_')

def check(text):
    checks.append(text)
    print('PASS:', label, 'catalog history', text, flush=True)

def request(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(f'http://127.0.0.1:{port}/api/v2' + path,
        data=data, method=method, headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(req, timeout=45) as response:
        return json.load(response)

def state():
    return request('GET', '/changefeeds/main')

def start(binary, environment):
    log = open(run / f'server-{len(servers)}.log', 'w')
    proc = subprocess.Popen([str(binary), 'server', '--listen', f'127.0.0.1:{port}',
        '--data-dir', str(run / 'state')], env=environment, stdout=log, stderr=log)
    servers.append((proc, log))
    def ready():
        assert proc.poll() is None, log.name
        try:
            value = request('GET', '/status')
            return value['is_owner'] and value['pid'] == proc.pid
        except (urllib.error.URLError, TimeoutError):
            return False
    wait(ready, 'history controller startup')
    return proc

def caught():
    value = request('POST', '/tso', {})
    barrier = (value['timestamp'] << 18) | value['logic_time']
    def ready():
        value = state()
        assert value['state'] != 'failed', (value, run)
        return value['state'] == 'normal' and value['checkpoint_ts'] >= barrier
    wait(ready, 'history feed checkpoint')

def resume():
    request('POST', '/changefeeds/main/resume', {'overwrite_checkpoint_ts': request_tso()})
    caught()

def request_tso():
    value = request('POST', '/tso', {})
    return (value['timestamp'] << 18) | value['logic_time']

try:
    sql(f'CREATE DATABASE {db}')
    server = start(production, fault_environment)
    request('POST', '/changefeeds', {'changefeed_id': 'main', 'sink_uri': base['DOWNSTREAM'],
        'replica_config': {'filter': {'rules': [db + '.*']}}})
    sql(f'CREATE TABLE {db}.items(id INT PRIMARY KEY,n INT); INSERT INTO {db}.items VALUES(1,1)')
    caught()
    stop(server)
    server = start(production, fault_environment)
    sql(f'INSERT INTO {db}.items VALUES(2,2)')
    caught()
    assert sql(f'SELECT id,n FROM {db}.items ORDER BY id', True) == '1\t1\n2\t2'
    check('the default binary ignores TICDC_RS_FAILPOINTS through create and cold history recovery')

    stop(server)
    server = start(instrumented, fault_environment)
    wait(lambda: state()['state'] == 'failed', 'one-shot snapshot GC failure')
    error = state()['error']
    assert error['code'] == 'CDC:ErrSnapshotLostByGC' and 'checkpoint-ts 0' in error['message'], (error, run)
    saved = json.loads((run / 'state/changefeeds.json').read_text())
    assert saved['feeds']['main']['last_error']['code'] == error['code']
    stop(server)
    server = start(production, clean_environment)
    assert state()['state'] == 'failed' and state()['error'] == error
    check('a real history range error keeps its native RFC code and persists across a clean restart')

    resume()
    sql(f'INSERT INTO {db}.items VALUES(3,3)')
    caught()
    stop(server)
    server = start(instrumented, fault_environment)
    wait(lambda: state()['state'] == 'failed', 'fresh process resets the count')
    assert state()['error']['code'] == 'CDC:ErrSnapshotLostByGC'
    resume()
    sql(f'INSERT INTO {db}.items VALUES(4,4)')
    caught()
    assert state().get('error') is None
    assert sql(f'SELECT id,n FROM {db}.items ORDER BY id', True) == '1\t1\n2\t2\n3\t3\n4\t4'
    check('a one-shot term resets per process, is consumed once, and the same process resumes at now')

    stop(server)
    checkpoint = int(metadata('main'))
    feed = key('main')
    # Move the retained history floor beyond the persisted checkpoint in this
    # disposable target. No test environment or API-state mutation is involved.
    sql(f"INSERT INTO tidb_cdc.schema_history SELECT feed,{checkpoint + 1},schema_json FROM tidb_cdc.checkpoints WHERE feed='{feed}'; DELETE FROM tidb_cdc.schema_history WHERE feed='{feed}' AND ts<={checkpoint}", True)
    server = start(production, clean_environment)
    wait(lambda: state()['state'] == 'failed', 'actual retained history loss')
    error = state()['error']
    assert error['code'] == 'CDC:ErrSnapshotLostByGC'
    assert f'checkpoint-ts {checkpoint}' in error['message'] and str(checkpoint + 1) in error['message']
    check('the production binary detects actual unavailable history without any failpoint')
    resume()
    sql(f'INSERT INTO {db}.items VALUES(5,5)')
    caught()
    assert sql(f'SELECT id,n FROM {db}.items ORDER BY id', True) == '1\t1\n2\t2\n3\t3\n4\t4\n5\t5'
    check('checkpoint override rebuilds history after loss and resumes real CDC rows')
    request('POST', '/changefeeds/main/pause', {})
    receipt['completed'] = True
finally:
    for proc, log in servers:
        if proc.poll() is None:
            try: stop(proc)
            except (AssertionError, subprocess.TimeoutExpired):
                proc.kill(); proc.wait(timeout=10)
        log.close()
    receipt.update(production_sha256=hashlib.sha256(production.read_bytes()).hexdigest(),
        failpoint_sha256=hashlib.sha256(instrumented.read_bytes()).hexdigest(),
        process_exit_codes=[proc.poll() for proc, _ in servers],
        owned_processes_stopped=all(proc.poll() is not None for proc, _ in servers))
    (run / 'verification.json').write_text(json.dumps(receipt, indent=2) + '\n')
    print('catalog history receipt:', run / 'verification.json', flush=True)
