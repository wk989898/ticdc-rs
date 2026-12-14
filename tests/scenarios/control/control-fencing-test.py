#!/usr/bin/env python3
"""Suspend real mutating HTTP handlers and recover through another directory.

SQL-side fencing only; PD GC operations, redo delivery and MQ network writes
require their own epoch handling.
"""
import hashlib
from control_test import *

checks, suspended = [], set()
executor = concurrent.futures.ThreadPoolExecutor(max_workers=2)
receipt = dict(completed=False, checks=checks, scope='control-plane SQL sessions; one downstream instance')
binary_hash = hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest()
db = 'control_' + re.sub('[^A-Za-z0-9]', '_', run.name)
processlist = 'processlist' if is_mysql else 'cluster_processlist'

def check(text):
    checks.append(text)
    print('PASS:', label, 'control fencing', text, flush=True)

def request(method, path, body=None, at=port):
    req = urllib.request.Request(f'http://127.0.0.1:{at}'+path,
        data=None if body is None else json.dumps(body).encode(), method=method,
        headers={'Content-Type':'application/json'})
    try:
        try:
            response = urllib.request.urlopen(req, timeout=90)
        except urllib.error.HTTPError as error:
            response = error
        return response.code, json.load(response)
    except (OSError, TimeoutError) as error:
        return 0, dict(transport_error=repr(error))

def native_resume(feed, point, at):
    code, value = request('POST', f'/api/v2/changefeeds/{feed}/resume',
        dict(overwrite_checkpoint_ts=point), at)
    assert code == 200, (code, value, run)

def tso():
    return int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))

def manifest(directory):
    return json.loads((directory/'changefeeds.json').read_text())

def ownership():
    prefix = f'/tidb/cdc/{cdc_cluster}/__cdc_meta__/owner'
    return etcd_request('range',dict(key=encoded(prefix),range_end=encoded(prefix[:-1]+chr(ord(prefix[-1])+1)))).get('kvs',[])

def control(feed):
    value = sql(f"SELECT epoch,session_id,HEX(token) FROM tidb_cdc.worker_sessions WHERE feed='{key(feed)}/control'",True).split('\t')
    assert len(value) == 3, (feed,value,run)
    return dict(epoch=int(value[0]),id=int(value[1]),token=value[2])

def exists(connection):
    return sql(f'SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={connection}',True) != '0'

def spawn(directory, at):
    log = open(run/f'server-{len(servers)}.log','w')
    p = subprocess.Popen([str(root/'target/debug/ticdc-rs'),'server','--listen',f'127.0.0.1:{at}',
        '--data-dir',str(directory),'--cluster-id',cdc_cluster],env=base,stdout=log,stderr=log)
    servers.append((p,log))
    return p

def ready(p, at):
    def health():
        assert p.poll() is None, (p.returncode,run)
        return request('GET','/api/v2/health',at=at) == (200,{})
    wait(health,'successor HTTP health')

def caught(feed, table, at):
    point = tso()
    def progress():
        value = api('GET','/'+feed,at=at)
        assert value['state'] == 'normal', value
        return value['snapshot_done'] and value['checkpoint_tso'] >= point
    wait(progress,feed+' catches up')
    query = f'SELECT id,n FROM {table} ORDER BY id'
    assert sql(query) == sql(query,True), (feed,run)

def row_lock(feed):
    log = open(run/f'row-lock-{len(locks)}.log','w+')
    env = dict(os.environ,MYSQL_PWD='ticdc-rs-demo' if is_mysql else '')
    begin = 'BEGIN' if is_mysql else "SET tidb_txn_mode='pessimistic'; BEGIN"
    query = f"SELECT CONNECTION_ID(); {begin}; SELECT ts FROM tidb_cdc.checkpoints WHERE feed='{key(feed)}' FOR UPDATE; SELECT SLEEP(120)"
    p = subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}',
        '-uroot','-NB','-e',query],env=env,stdout=log,stderr=log)
    locks.append((p,log))
    def acquired():
        assert p.poll() is None, run
        log.seek(0);lines=log.read().splitlines()
        return len(lines)>=2 and lines[0].isdigit() and lines[1].isdigit() and sql(
            f"SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={lines[0]} AND INFO='SELECT SLEEP(120)'",True)=='1'
    wait(acquired,'checkpoint row lock')
    log.seek(0);connection=int(log.readline());lock_connections.append(connection)
    return connection,p

def release(connection,p):
    sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {connection}',True)
    lock_connections.remove(connection);p.wait(timeout=10)

def blocked(feed):
    state = control(feed)
    value = sql(f'SELECT INFO FROM information_schema.{processlist} WHERE ID={state["id"]}',True)
    return 'DELETE FROM tidb_cdc.checkpoints' in value or (not is_mysql and value == 'COMMIT')

def suspend(p):
    p.send_signal(signal.SIGSTOP);suspended.add(p)
    wait(lambda:not ownership(),'old owner expires',attempts=250)
    assert p.poll() is None

def resume_process(p):
    p.send_signal(signal.SIGCONT);suspended.discard(p)

def wait_fenced(feed, old):
    def reclaimed():
        new = control(feed)
        return new['epoch'] > old['epoch'] and not exists(old['id'])
    wait(reclaimed,'successor drains old control session',attempts=200)

try:
    main, removable = db+'.main', db+'.removable'
    sql(f'CREATE DATABASE {db}; CREATE TABLE {main}(id INT PRIMARY KEY,n INT); '
        f'INSERT INTO {main} VALUES(1,10),(2,20); CREATE TABLE {removable}(id INT PRIMARY KEY,n INT); '
        f'INSERT INTO {removable} VALUES(1,30)')
    first = launch()
    api('POST',body=dict(changefeed_id='main',table=main),expected=201)
    caught('main',main,port);api('POST','/main/pause')
    old_checkpoint = metadata('main')
    blocker,lock = row_lock('main')
    point = tso()
    pending = executor.submit(request,'POST','/api/v2/changefeeds/main/resume',dict(overwrite_checkpoint_ts=point),port)
    wait(lambda:manifest(run/'state')['feeds']['main'].get('resume') is not None,'durable reset intent')
    plan = manifest(run/'state')['feeds']['main']['resume']
    wait(lambda:blocked('main'),'old reset transaction blocks at checkpoint deletion')
    old = control('main')
    if is_mysql:
        rows = sql(f'SELECT trx_rows_modified FROM information_schema.innodb_trx WHERE trx_mysql_thread_id={old["id"]}',True)
        assert int(rows)>0,(rows,run)
        receipt['old_reset_rows_modified'] = int(rows)
    check('checkpoint override is durable while its control transaction has uncommitted SQL work')
    suspend(first)
    second_dir=run/'second';second=spawn(second_dir,port+1)
    wait_fenced('main',old)
    assert metadata('main') == old_checkpoint
    check('takeover revokes and drains the suspended reset connection before releasing its SQL blocker')
    release(blocker,lock);ready(second,port+1)
    caught('main',main,port+1)
    assert sql(f"SELECT CAST(token AS CHAR) FROM tidb_cdc.resume_markers WHERE feed='{key('main')}'",True)==plan['token']
    assert manifest(second_dir)['feeds']['main'].get('resume') is None
    check('a new directory completes the same persisted reset while the old process remains suspended')
    api('POST','/main/pause',at=port+1)
    newer = tso();native_resume('main',newer,port+1);caught('main',main,port+1)
    api('POST','/main/pause',at=port+1)
    stable = api('GET','/main',at=port+1)['checkpoint_tso']
    sentinel=key('main')+'/table/control_fencing_proof'
    sql(f"INSERT INTO tidb_cdc.schema_history VALUES('{sentinel}',{stable},'{{}}')",True)
    new_token=sql(f"SELECT CAST(token AS CHAR) FROM tidb_cdc.resume_markers WHERE feed='{key('main')}'",True)
    assert new_token != plan['token']
    resume_process(first);assert first.wait(timeout=15)==1
    code,value=pending.result(timeout=15);assert code in [0,500,503],(code,value,run)
    assert api('GET','/main',at=port+1)['checkpoint_tso']==stable
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.schema_history WHERE feed='{sentinel}'",True)=='1'
    assert sql(f"SELECT CAST(token AS CHAR) FROM tidb_cdc.resume_markers WHERE feed='{key('main')}'",True)==new_token
    check('resuming the old HTTP handler cannot replace a later reset marker or delete the new schema history')

    api('POST',body=dict(changefeed_id='remove',table=removable),at=port+1,expected=201)
    caught('remove',removable,port+1);api('POST','/remove/pause',at=port+1)
    blocker,lock=row_lock('remove')
    pending=executor.submit(request,'DELETE','/api/rust/changefeeds/remove',None,port+1)
    wait(lambda:manifest(second_dir)['feeds']['remove']['state']=='removing','durable removal')
    wait(lambda:blocked('remove'),'old removal transaction blocks at checkpoint deletion')
    old=control('remove')
    suspend(second)
    third_dir=run/'third';third=spawn(third_dir,port+2)
    wait_fenced('remove',old)
    check('a successor also revokes the suspended removal transaction before retrying cleanup')
    release(blocker,lock);ready(third,port+2)
    wait(lambda:'remove' not in manifest(third_dir)['feeds'],'successor finishes durable removal')
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.checkpoints WHERE feed='{key('remove')}'",True)=='0'
    api('POST',body=dict(changefeed_id='remove',table=removable,snapshot=False),at=port+2,expected=201)
    caught('remove',removable,port+2)
    resume_process(second);assert second.wait(timeout=15)==1
    code,value=pending.result(timeout=15);assert code in [0,500,503],(code,value,run)
    sql(f'INSERT INTO {removable} VALUES(2,40)')
    caught('remove',removable,port+2)
    check('an old removal handler cannot delete a successor task that reuses the same changefeed ID')
    api('DELETE','/remove',at=port+2)
    api('DELETE','/main',at=port+2)
    stop(third)
    check('cleanup leaves user tables intact and removes only the selected feed metadata')
    receipt['completed']=True
except BaseException as error:
    receipt['error']=repr(error)
    raise
finally:
    for p in suspended:
        if p.poll() is None:p.send_signal(signal.SIGCONT)
    cleanup();executor.shutdown(wait=True)
    receipt.update(binary_sha256=binary_hash,binary_unchanged=binary_hash==hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest(),
        controller_exit_codes=[p.poll() for p,_ in servers],owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
