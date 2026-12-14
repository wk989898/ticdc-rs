#!/usr/bin/env python3
"""Automatic coordinator election with real PD/etcd, TiKV CDC and SQL.

Workers stay on the coordinator. This does not certify distributed scheduling,
MQ producer fencing, multi-instance SQL, or suspended local-redo lock takeover.
"""
import hashlib
from control_test import *

checks, suspended = [], set()
receipt = dict(completed=False, checks=checks, scope='automatic FIFO coordinator takeover; SQL sink')
binary_hash = hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest()
db = 'standby_' + re.sub('[^A-Za-z0-9]', '_', run.name)
processlist = 'processlist' if is_mysql else 'cluster_processlist'
pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)


def check(text):
    checks.append(text)
    print('PASS:', label, 'standby', text, flush=True)


def request(method, path, at, body=None, headers=None):
    req = urllib.request.Request(f'http://127.0.0.1:{at}'+path,
        data=None if body is None else json.dumps(body).encode(), method=method,
        headers={'Content-Type':'application/json', **(headers or {})})
    try:
        try:
            response = urllib.request.urlopen(req, timeout=90)
        except urllib.error.HTTPError as error:
            response = error
        return response.code, json.load(response)
    except (OSError, TimeoutError) as error:
        return 0, dict(transport_error=repr(error))


def status(at):
    code, value = request('GET', '/api/v2/status', at)
    return value if code == 200 else {}


def spawn(directory, at):
    log = open(run/f'server-{len(servers)}.log', 'w')
    proc = subprocess.Popen([str(root/'target/debug/ticdc-rs'), 'server', '--listen',
        f'127.0.0.1:{at}', '--data-dir', str(directory), '--cluster-id', cdc_cluster],
        env=base, stdout=log, stderr=log)
    servers.append((proc, log))
    def ready():
        assert proc.poll() is None, (proc.returncode, log.name)
        return status(at).get('pid') == proc.pid
    wait(ready, 'capture local status')
    return proc


def owner(proc, at):
    def ready():
        assert proc.poll() is None, (proc.returncode, run)
        return status(at).get('is_owner') is True
    wait(ready, 'automatic coordinator promotion', attempts=400)


def caught(at, columns='id,n'):
    barrier = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        value = api('GET', '/main', at=at)
        assert value['state'] == 'normal', value
        return value['snapshot_done'] and value['checkpoint_tso'] >= barrier
    wait(ready, 'main checkpoint barrier')
    query = f'SELECT {columns} FROM {db}.main ORDER BY id'
    assert sql(query) == sql(query, True), run


def manifest(directory):
    return json.loads((directory/'changefeeds.json').read_text())


def candidates():
    prefix = f'/tidb/cdc/{cdc_cluster}/__cdc_meta__/owner'
    return sorted(etcd_request('range',dict(key=encoded(prefix),
        range_end=encoded(prefix[:-1]+chr(ord(prefix[-1])+1)))).get('kvs', []),
        key=lambda record:int(record['create_revision']))


def control():
    values = sql(f"SELECT epoch,session_id FROM tidb_cdc.worker_sessions WHERE feed='{key('main')}/control'", True).split('\t')
    assert len(values) == 2, (values, run)
    return dict(epoch=int(values[0]), connection=int(values[1]))


try:
    sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.main(id INT PRIMARY KEY,n INT); '
        f'INSERT INTO {db}.main VALUES(1,10); CREATE TABLE {db}.paused(id INT PRIMARY KEY,n INT); '
        f'INSERT INTO {db}.paused VALUES(1,20)')
    first = launch()
    second_dir, third_dir = run/'second', run/'third'
    second = spawn(second_dir, port+1)
    third = spawn(third_dir, port+2)
    assert status(port)['is_owner'] and not status(port+1)['is_owner'] and not status(port+2)['is_owner']
    records = candidates()
    assert len(records) == 3
    code, captures = request('GET', '/api/v2/captures', port+2)
    assert code == 200 and captures['total'] == 3 and sum(c['is_owner'] for c in captures['items']) == 1, captures
    assert next(c['id'] for c in captures['items'] if c['is_owner']) == base64.b64decode(records[0]['value']).decode()
    assert not (second_dir/'changefeeds.json').exists() and not (third_dir/'changefeeds.json').exists()
    check('three independent directories register captures; only the oldest candidate loads a manager')

    api('POST', body=dict(changefeed_id='main',table=db+'.main'), at=port+2, expected=201)
    api('POST', body=dict(changefeed_id='paused',table=db+'.paused',pause=True), at=port+1, expected=201)
    caught(port+1)
    identity = manifest(run/'state')['controller_id']
    paused_checkpoint = api('GET', '/paused', at=port+2)['checkpoint_tso']
    check('create, query and SQL snapshot flow through both standby APIs to the elected coordinator')

    point = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    body = dict(start_ts=point,replica_config=dict(filter=dict(rules=[db+'.*'])),ignored='x'*150000)
    assert request('POST','/api/v2/get_all_tables',port+1,body) == request('POST','/api/v2/get_all_tables',port,body)
    for value in ['-1', '+1', 'x', '18446744073709551616', '3']:
        assert request('GET','/api/v2/health',port+1,headers={'TiCDC-ForwardTimes':value})[0] == 500
    assert request('GET','/api/v2/health',port+1,headers={'TiCDC-ForwardTimes':'2'}) == (200,{})
    for query in ['?namespace=default', '?namespace=unknown%2Fspace']:
        assert request('GET','/api/v2/changefeeds'+query,port+1) == request('GET','/api/v2/changefeeds'+query,port)
    check('forwarding preserves large native bodies and encoded queries and enforces the native hop limit')

    # Waiting captures must survive the former twenty-second startup deadline.
    time.sleep(21)
    assert second.poll() is None and third.poll() is None and not status(port+1)['is_owner']
    assert len(candidates()) == 3
    check('standby keepalives remain valid beyond the former exclusive-owner startup timeout')

    before = api('GET','/main')['checkpoint_tso']
    stop(first, crash=True)
    sql(f'ALTER TABLE {db}.main ADD extra INT DEFAULT 3; UPDATE {db}.main SET n=n+1; '
        f'INSERT INTO {db}.main VALUES(2,20,4)')
    owner(second,port+1)
    assert not status(port+2)['is_owner']
    assert manifest(second_dir)['controller_id'] == identity
    assert api('GET','/paused',at=port+2)['state'] == 'stopped'
    assert api('GET','/paused',at=port+2)['checkpoint_tso'] == paused_checkpoint
    caught(port+2,'id,n,extra')
    assert api('GET','/main',at=port+1)['checkpoint_tso'] > before
    check('kill -9 promotes the already-running second capture and restores shared identity, paused state, DDL and DML')

    # Block a real reset transaction, suspend its owner, and let the third
    # capture take over while both the old handler and SQL blocker still live.
    api('POST','/main/pause',at=port+2)
    old_checkpoint = metadata('main')
    log = open(run/'checkpoint-blocker.log','w+')
    env = dict(os.environ,MYSQL_PWD='ticdc-rs-demo' if is_mysql else '')
    begin = 'BEGIN' if is_mysql else "SET tidb_txn_mode='pessimistic'; BEGIN"
    query = f"SELECT CONNECTION_ID(); {begin}; SELECT ts FROM tidb_cdc.checkpoints WHERE feed='{key('main')}' FOR UPDATE; SELECT SLEEP(120)"
    blocker = subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}',
        '-uroot','-NB','-e',query],env=env,stdout=log,stderr=log)
    locks.append((blocker,log))
    def locked():
        assert blocker.poll() is None, run
        log.seek(0); lines=log.read().splitlines()
        return len(lines)>=2 and lines[0].isdigit() and lines[1].isdigit() and sql(
            f"SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={lines[0]} AND INFO='SELECT SLEEP(120)'",True)=='1'
    wait(locked,'checkpoint blocker')
    log.seek(0); connection=int(log.readline()); lock_connections.append(connection)
    pending = pool.submit(request,'POST','/api/v2/changefeeds/main/resume',port+2,dict(overwrite_checkpoint_ts=point))
    wait(lambda:manifest(second_dir)['feeds']['main'].get('resume') is not None,'forwarded durable reset')
    plan = manifest(second_dir)['feeds']['main']['resume']
    def blocked():
        value=sql(f'SELECT INFO FROM information_schema.{processlist} WHERE ID={control()["connection"]}',True)
        return 'DELETE FROM tidb_cdc.checkpoints' in value or (not is_mysql and value == 'COMMIT')
    wait(blocked,'old control transaction blocked')
    old = control()
    second.send_signal(signal.SIGSTOP); suspended.add(second)
    def reclaimed():
        new=control()
        return new['epoch'] > old['epoch'] and sql(f'SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={old["connection"]}',True)=='0'
    wait(reclaimed,'automatic promotion drains suspended control connection',attempts=400)
    assert metadata('main') == old_checkpoint
    check('third capture automatically claims a higher SQL epoch and drains the suspended reset before its blocker is released')
    sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {connection}',True)
    lock_connections.remove(connection);blocker.wait(timeout=10)
    owner(third,port+2)
    caught(port+2,'id,n,extra')
    assert manifest(third_dir)['feeds']['main'].get('resume') is None
    assert sql(f"SELECT CAST(token AS CHAR) FROM tidb_cdc.resume_markers WHERE feed='{key('main')}'",True) == plan['token']
    api('POST','/main/pause',at=port+2)
    stable = api('GET','/main',at=port+2)['checkpoint_tso']
    sentinel = key('main')+'/table/standby_proof'
    sql(f"INSERT INTO tidb_cdc.schema_history VALUES('{sentinel}',{stable},'{{}}')",True)
    second.send_signal(signal.SIGCONT);suspended.remove(second)
    assert second.wait(timeout=20) == 1
    code,value = pending.result(timeout=20)
    assert code in [0,500,503], (code,value,run)
    assert api('GET','/main',at=port+2)['checkpoint_tso'] == stable
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.schema_history WHERE feed='{sentinel}'",True) == '1'
    check('the suspended forward target exits fenced; its old request cannot erase successor schema history or checkpoint')

    # A replacement election record with exactly the same value and lease is
    # a new epoch. The old registration must not accept this ABA replacement.
    fourth_dir = run/'fourth'
    fourth = spawn(fourth_dir,port+3)
    record = next(r for r in candidates() if int(r['create_revision']) > control()['epoch'])
    key_bytes = base64.b64decode(record['key'])
    etcd_request('deleterange',dict(key=record['key']))
    etcd_request('put',dict(key=record['key'],value=record['value'],lease=record['lease']))
    replacement = etcd_request('range',dict(key=encoded(key_bytes)))['kvs'][0]
    assert replacement['create_revision'] != record['create_revision']
    assert fourth.wait(timeout=15) == 1
    assert status(port+2)['is_owner']
    etcd_request('deleterange',dict(key=record['key']))
    check('recreating an election key with identical value and lease fences its old capture by create revision')

    # A graceful owner departure releases election immediately for a new
    # already-registered capture, without a manual restart or stale cache.
    fifth_dir = run/'fifth';fifth = spawn(fifth_dir,port+4)
    api('DELETE','/paused',at=port+4)
    stop(third)
    owner(fifth,port+4)
    assert manifest(fifth_dir)['controller_id'] == identity
    assert 'paused' not in manifest(fifth_dir)['feeds']
    assert api('GET','/main',at=port+4)['state'] == 'stopped'
    api('POST','/main/resume',at=port+4)
    sql(f'INSERT INTO {db}.main VALUES(3,30,5)')
    caught(port+4,'id,n,extra')
    api('DELETE','/main',at=port+4)
    stop(fifth)
    check('graceful departure promotes the waiting capture, preserving a forwarded deletion and pause before resume and cleanup')
    receipt['completed'] = True
except BaseException as error:
    receipt['error'] = repr(error)
    raise
finally:
    for proc in suspended:
        if proc.poll() is None:proc.send_signal(signal.SIGCONT)
    cleanup();pool.shutdown(wait=True)
    receipt.update(binary_sha256=binary_hash,binary_unchanged=binary_hash==hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest(),
        controller_exit_codes=[p.poll() for p,_ in servers],owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
