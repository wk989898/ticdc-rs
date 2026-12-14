#!/usr/bin/env python3
"""Drain a suspended MySQL dispatcher before reading its uncommitted DDL intent."""
import hashlib
from control_test import *

assert is_mysql, 'the transaction gate requires MySQL triggers'
binary = root / 'target/debug/ticdc-rs'
binary_hash = hashlib.sha256(binary.read_bytes()).hexdigest()
checks, suspended = [], set()
receipt = dict(completed=False, checks=checks, scope='dispatcher recovery before uncommitted DDL intent')
db = 'dr_' + re.sub('[^A-Za-z0-9]', '_', run.name)
gate = 'gate_' + db
trigger = 'tr_' + db


def check(text):
    checks.append(text)
    print('PASS: MySQL dispatcher recovery', text, flush=True)


def native(method, path, at=port):
    request = urllib.request.Request(f'http://127.0.0.1:{at}/api/v2/' + path,
                                    data=b'' if method == 'POST' else None, method=method)
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


def spawn(at):
    log = open(run / f'server-{len(servers)}.log', 'w')
    proc = subprocess.Popen([str(binary), 'server', '--listen', f'127.0.0.1:{at}',
        '--data-dir', str(run / str(at)), '--cluster-id', cdc_cluster], env=base, stdout=log, stderr=log)
    servers.append((proc, log))

    def ready():
        assert proc.poll() is None, log.name
        try:
            return native('GET', 'status', at)['pid'] == proc.pid
        except OSError:
            return False

    wait(ready, 'additional capture startup')
    return proc


def caught():
    barrier = int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))

    def ready():
        value = info('main')
        assert value['state'] != 'failed', value
        return value['snapshot_done'] and value['checkpoint_tso'] >= barrier

    wait(ready, 'recovered catalog checkpoint', attempts=1200)
    for name in ['a', 'b']:
        query = f'SELECT * FROM {db}.{name} ORDER BY id'
        assert sql(query) == sql(query, True), (query, run)


def active(at):
    with urllib.request.urlopen(f'http://127.0.0.1:{at}/api/rust/dispatchers', timeout=10) as response:
        return [v for v in json.load(response)['items'] if v['feed'] == key('main') and v['state'] == 'ddl']


try:
    print('Dispatcher recovery artifacts:', run, flush=True)
    sql(f'CREATE DATABASE {db};' + ''.join(
        f'CREATE TABLE {db}.{name}(id INT PRIMARY KEY,n INT);INSERT INTO {db}.{name} VALUES(1,10);'
        for name in ['a', 'b']))
    first = launch()
    processes = {port: first, port+1: spawn(port+1), port+2: spawn(port+2)}
    wait(lambda: len(native('GET', 'captures')['items']) == 3, 'three captures registered')
    api('POST', body=dict(changefeed_id='main', filter=dict(rules=[db+'.*'])), expected=201)
    caught()
    baseline = info('main')['rows_copied']
    maintainer = info('main')['maintainer_addr']
    remote = next(v for v in native('GET', 'captures')['items'] if not v['is_owner'] and v['address'] != maintainer)
    remote_port = int(remote['address'].rsplit(':', 1)[1])
    table = next(v['table_id'] for v in info('main')['tables'] if v['table'] == db+'.a')
    native('POST', f'changefeeds/main/move_table?tableID={table}&targetNodeID={remote["id"]}&wait=true')

    sql(f'CREATE TABLE tidb_cdc.`{gate}`(id INT PRIMARY KEY,n INT);INSERT INTO tidb_cdc.`{gate}` VALUES(1,0);'
        f"CREATE TRIGGER tidb_cdc.`{trigger}` BEFORE INSERT ON tidb_cdc.pending_ddl FOR EACH ROW UPDATE tidb_cdc.`{gate}` SET n=n+1 WHERE id=1 AND NEW.feed='{key('main')}'", True)
    log = open(run / 'gate-lock.log', 'w+')
    blocker = subprocess.Popen(['mysql', '--unbuffered', '--protocol=tcp', '-h127.0.0.1',
        f'-P{down_port}', '-uroot', '-NB', '-e', f'SELECT CONNECTION_ID();BEGIN;'
        f'SELECT n FROM tidb_cdc.`{gate}` WHERE id=1 FOR UPDATE;SELECT SLEEP(180)'],
        env=dict(os.environ, MYSQL_PWD='ticdc-rs-demo'), stdout=log, stderr=log)
    locks.append((blocker, log))

    def locked():
        assert blocker.poll() is None
        log.seek(0)
        lines = log.read().splitlines()
        return len(lines) >= 2 and sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={lines[0]} AND INFO='SELECT SLEEP(180)'", True) == '1'

    wait(locked, 'DDL intent gate held')
    log.seek(0)
    connection = int(log.readline())
    lock_connections.append(connection)
    sql(f'ALTER TABLE {db}.a ADD extra INT DEFAULT 7;UPDATE {db}.a SET n=42 WHERE id=1')

    def intent_waiting():
        values = active(remote_port)
        return values and sql(f"SELECT COUNT(*) FROM information_schema.innodb_trx WHERE trx_mysql_thread_id={values[0]['session_id']} AND trx_state='LOCK WAIT'", True) == '1'

    wait(intent_waiting, 'dispatcher intent transaction blocked before commit')
    old = active(remote_port)[0]
    lock_query = f"SELECT COUNT(*) FROM performance_schema.data_locks WHERE OBJECT_SCHEMA='tidb_cdc' AND OBJECT_NAME='checkpoints' AND LOCK_TYPE='RECORD' AND LOCK_STATUS='GRANTED' AND LOCK_MODE LIKE 'X%' AND ENGINE_TRANSACTION_ID=(SELECT trx_id FROM information_schema.innodb_trx WHERE trx_mysql_thread_id={old['session_id']})"
    assert int(sql(lock_query, True)) > 0
    assert metadata('main', 'COUNT(*)', 'pending_ddl') == '0'
    receipt['blocked_intent'] = dict(session=old, checkpoint_locks=int(sql(lock_query, True)),
        transaction=sql(f"SELECT trx_state,trx_query FROM information_schema.innodb_trx WHERE trx_mysql_thread_id={old['session_id']}", True))
    check('the remote SQL transaction owns the checkpoint X lock while its DDL intent remains invisible behind a real trigger lock')

    proc = processes[remote_port]
    proc.send_signal(signal.SIGSTOP)
    suspended.add(proc)
    wait(lambda: remote['id'] not in {v['id'] for v in native('GET', 'captures')['items']}, 'capture lease expires', attempts=500)
    wait(lambda: sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={old['session_id']}", True) == '0',
         'successor drains uncommitted dispatcher before releasing the intent gate', attempts=500)
    assert blocker.poll() is None and sql(f'SELECT n FROM {db}.a WHERE id=1', True) == '10'
    assert int(metadata('main')) == old['ts']-1
    check('after capture expiry the successor drains the old SQL session before its invisible intent or checkpoint lock can block recovery')

    sql(f'KILL CONNECTION {connection}', True)
    lock_connections.remove(connection)
    blocker.wait(timeout=15)
    caught()
    assert info('main')['rows_copied'] == baseline
    proc.send_signal(signal.SIGCONT)
    suspended.remove(proc)
    wait(lambda: proc.poll() is not None, 'expired capture exits fenced')
    assert proc.returncode != 0
    check('releasing the gate replays DDL and the following row exactly from the retained checkpoint without recopying the snapshot')
    api('DELETE', '/main')
    receipt['completed'] = True
finally:
    for proc in suspended:
        if proc.poll() is None:
            proc.send_signal(signal.SIGCONT)
    cleanup()
    sql(f'DROP TRIGGER IF EXISTS tidb_cdc.`{trigger}`;DROP TABLE IF EXISTS tidb_cdc.`{gate}`', True)
    receipt.update(binary_sha256=binary_hash,
        binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest() == binary_hash,
        owned_processes_stopped=all(proc.poll() is not None for proc, _ in servers))
    (run/'verification.json').write_text(json.dumps(receipt, indent=2)+'\n')
    print('Receipt:', run/'verification.json', flush=True)
