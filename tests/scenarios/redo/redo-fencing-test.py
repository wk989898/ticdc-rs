#!/usr/bin/env python3
"""Fence actual redo data/control SQL connections during S3 owner takeover."""
import hashlib
from control_test import *
from s3_test import Storage

binary=Path(os.environ.get('REDO_FENCING_BINARY',str(root/'target/debug/ticdc-rs')))
binary_hash=hashlib.sha256(binary.read_bytes()).hexdigest()
store=Storage(os.environ['S3_TEST_ENDPOINT'],os.environ['S3_TEST_BUCKET'],os.environ['AWS_ACCESS_KEY_ID'],os.environ['AWS_SECRET_ACCESS_KEY'])
checks,suspended=[],set()
executor=concurrent.futures.ThreadPoolExecutor(max_workers=2)
receipt=dict(completed=False,checks=checks,scope='managed redo data/control SQL; one target instance; independent S3 caches')
db='redo_fence_'+re.sub('[^A-Za-z0-9]','_',run.name)
processlist='processlist' if is_mysql else 'cluster_processlist'
cluster=cdc_cluster+'-epoch'

def check(text):
    checks.append(text);print('PASS:',label,'redo fencing',text,flush=True)

def owner():
    prefix=f'/tidb/cdc/{cluster}/__cdc_meta__/owner'
    return etcd_request('range',dict(key=encoded(prefix),range_end=encoded(prefix[:-1]+chr(ord(prefix[-1])+1))))

def spawn(directory,at,downstream=None):
    env=dict(base,REDO_CACHE_DIR=str(directory/'cache'),SORTER_DIR=str(directory/'sorter'))
    if downstream is not None:env['DOWNSTREAM']=downstream
    log=open(run/f'server-{len(servers)}.log','w')
    p=subprocess.Popen([str(binary),'server','--listen',f'127.0.0.1:{at}','--data-dir',str(directory),'--cluster-id',cluster],env=env,stdout=log,stderr=log)
    servers.append((p,log));return p

def ready(p,at):
    def health():
        assert p.poll() is None,(p.returncode,run)
        try:
            with urllib.request.urlopen(f'http://127.0.0.1:{at}/api/v2/health',timeout=2) as response:return json.load(response)=={}
        except OSError:return False
    wait(health,'redo owner health')

def create(feed,table,at,snapshot=True):
    return api('POST',body=dict(changefeed_id=feed,table=table,snapshot=snapshot,
        replica_config=dict(consistent=dict(level='eventual',storage=store.uri('fencing/'+run.name+'/'+cluster)))),at=at,expected=201)

def caught(feed,table,at):
    point=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def progress():
        state=api('GET','/'+feed,at=at)
        assert state['state']=='normal',state
        return state['snapshot_done'] and state['checkpoint_tso']>=point
    wait(progress,'redo SQL delivery',attempts=1800)
    query=f'SELECT id,n FROM {table} ORDER BY id'
    assert sql(query)==sql(query,True),(query,run)

def exists(connection):
    return sql(f'SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={connection}',True)!='0'

def kill(connection):sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {connection}',True)

def lock_row(table,condition):
    log=open(run/f'row-lock-{len(locks)}.log','w+')
    env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo' if is_mysql else '')
    begin='BEGIN' if is_mysql else "SET tidb_txn_mode='pessimistic'; BEGIN"
    query=f'SELECT CONNECTION_ID(); {begin}; SELECT 1 FROM {table} WHERE {condition} FOR UPDATE; SELECT SLEEP(300)'
    p=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',query],env=env,stdout=log,stderr=log)
    locks.append((p,log))
    def acquired():
        assert p.poll() is None,run
        log.seek(0);lines=log.read().splitlines()
        return len(lines)>=2 and lines[0].isdigit() and lines[1]=='1' and sql(f"SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={lines[0]} AND INFO='SELECT SLEEP(300)'",True)=='1'
    wait(acquired,'redo SQL row blocker')
    log.seek(0);connection=int(log.readline());lock_connections.append(connection)
    return connection,p

def release(blocker):
    connection,p=blocker;kill(connection);lock_connections.remove(connection);p.wait(timeout=10)

def blocked_dml(table):
    name=table.split('.')[1]
    rows=sql(f"SELECT ID FROM information_schema.{processlist} WHERE INFO LIKE '%{name}%' AND (INFO LIKE 'DELETE %' OR INFO LIKE 'REPLACE %' OR INFO LIKE 'INSERT %')",True).splitlines()
    assert len(rows)<=1,(rows,run)
    return int(rows[0]) if rows else None

def session(feed):
    value=sql(f"SELECT epoch,session_id,HEX(token) FROM tidb_cdc.worker_sessions WHERE feed='{feed}'",True).split('\t')
    assert len(value)==3,(feed,value,run)
    return dict(epoch=int(value[0]),id=int(value[1]),token=value[2])

def suspend(p):
    p.send_signal(signal.SIGSTOP);suspended.add(p)
    wait(lambda:not owner().get('kvs'),'redo old owner expires',attempts=250)

def resume_process(p):
    p.send_signal(signal.SIGCONT);suspended.remove(p)

def reclaimed(feed,old):
    def drained():
        value=session(feed)
        return value['epoch']>old['epoch'] and not exists(old['id'])
    wait(drained,'successor revokes the suspended redo SQL session',attempts=200)

def deleting(at):
    try:return api('DELETE','/remove',at=at)
    except (OSError,AssertionError) as error:return dict(error=repr(error))

try:
    print('Redo fencing integration artifacts:',run,flush=True)
    sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.epoch_rows(id INT PRIMARY KEY,n INT); INSERT INTO {db}.epoch_rows VALUES(1,10); '
        f'CREATE TABLE {db}.takeover_rows(id INT PRIMARY KEY,n INT); INSERT INTO {db}.takeover_rows VALUES(1,30); '
        f'CREATE TABLE {db}.remove_rows(id INT PRIMARY KEY,n INT); INSERT INTO {db}.remove_rows VALUES(1,40)')
    first=spawn(run/'epoch',port);ready(first,port)
    initial=create('epoch',db+'.epoch_rows',port);caught('epoch',db+'.epoch_rows',port)
    archive_id=initial['archive_id'];data_key=store.meta(initial['redo']['archive_uri'])['capture']['owner']
    blocker=lock_row(db+'.epoch_rows','id=1')
    sql(f'UPDATE {db}.epoch_rows SET n=20 WHERE id=1')
    wait(lambda:blocked_dml(db+'.epoch_rows') is not None,'accepted redo data mutation')
    old_id=blocked_dml(db+'.epoch_rows')
    authority=owner();epoch=int(authority['kvs'][0]['create_revision']);group=int(authority['header']['cluster_id'])
    # A later SQL epoch must win even if this process still has a PD lease.
    sql('CREATE TABLE IF NOT EXISTS tidb_cdc.worker_sessions (feed VARBINARY(512) PRIMARY KEY,etcd_cluster BIGINT UNSIGNED NOT NULL,epoch BIGINT UNSIGNED NOT NULL,session_id BIGINT UNSIGNED NOT NULL,token BINARY(16) NOT NULL); '
        f"INSERT INTO tidb_cdc.worker_sessions VALUES('{data_key}',{group},{epoch+10000},0,UNHEX(REPEAT('00',16))) ON DUPLICATE KEY UPDATE epoch={epoch+10000},session_id=0,token=UNHEX(REPEAT('00',16))",True)
    receipt['future_epoch']=epoch+10000;receipt['initial_applier_id']=old_id
    kill(old_id);release(blocker)
    def fenced():
        if first.poll() is not None:return True
        actual=sql(f'SELECT n FROM {db}.epoch_rows WHERE id=1',True)
        if actual!='10':
            receipt['wrong_row_after_newer_epoch']=actual
            raise AssertionError(('redo applier continued writing after a newer SQL epoch',actual,run))
        return False
    wait(fenced,'newer redo SQL epoch fences the controller',attempts=200)
    assert first.wait(timeout=10)==1 and sql(f'SELECT n FROM {db}.epoch_rows WHERE id=1',True)=='10'
    check('a newer durable SQL epoch rejects an actual applier reconnect before it can change rows or redo progress')

    cluster=cdc_cluster+'-takeover'
    first=spawn(run/'first',port);ready(first,port)
    initial=create('main',db+'.takeover_rows',port);caught('main',db+'.takeover_rows',port)
    archive_id=initial['archive_id'];data_key=store.meta(initial['redo']['archive_uri'])['capture']['owner']
    blocker=lock_row(db+'.takeover_rows','id=1')
    sql(f'UPDATE {db}.takeover_rows SET n=31 WHERE id=1')
    wait(lambda:blocked_dml(db+'.takeover_rows') is not None,'old redo data transaction waits on SQL')
    old=session(data_key);assert old['id']==blocked_dml(db+'.takeover_rows')
    receipt['old_data_session']=old
    suspend(first)
    second_dir=run/'second';second=spawn(second_dir,port+1)
    reclaimed(data_key,old)
    assert sql(f'SELECT n FROM {db}.takeover_rows WHERE id=1',True)=='30'
    check('takeover revokes the suspended applier and drains its witness while the SQL blocker is still held')
    release(blocker);ready(second,port+1);caught('main',db+'.takeover_rows',port+1)
    assert api('GET','/main',at=port+1)['archive_id']==archive_id
    receipt['new_data_session']=session(data_key)
    resume_process(first);assert first.wait(timeout=15)==1
    sql(f'INSERT INTO {db}.takeover_rows VALUES(2,32)');caught('main',db+'.takeover_rows',port+1)
    check('a different cache resumes the same S3 archive and SQL checkpoint; waking the predecessor cannot resume delivery')

    initial=create('remove',db+'.remove_rows',port+1);caught('remove',db+'.remove_rows',port+1)
    removed_archive=initial['archive_id'];control_key=store.meta(initial['redo']['archive_uri'])['capture']['owner']+'/control'
    api('POST','/remove/pause',at=port+1)
    blocker=lock_row('tidb_cdc.redo_checkpoints',f"id='{removed_archive}'")
    pending=executor.submit(deleting,port+1)
    wait(lambda:json.loads((second_dir/'changefeeds.json').read_text())['feeds']['remove']['state']=='removing','durable redo removal intent')
    def control_blocked():
        value=session(control_key)
        query=sql(f'SELECT INFO FROM information_schema.{processlist} WHERE ID={value["id"]}',True)
        return 'DELETE FROM tidb_cdc.redo_checkpoints' in query or (not is_mysql and query=='COMMIT')
    wait(control_blocked,'accepted redo metadata deletion')
    old=session(control_key);receipt['old_control_session']=old
    suspend(second)
    third_dir=run/'third';third=spawn(third_dir,port+2)
    reclaimed(control_key,old)
    check('startup also revokes a suspended redo removal handler before its metadata blocker is released')
    release(blocker);ready(third,port+2)
    wait(lambda:'remove' not in json.loads((third_dir/'changefeeds.json').read_text())['feeds'],'successor completes redo removal',attempts=1800)
    replacement=create('remove',db+'.remove_rows',port+2,snapshot=False);caught('remove',db+'.remove_rows',port+2)
    assert replacement['archive_id']!=removed_archive
    resume_process(second);assert second.wait(timeout=15)==1;pending.result(timeout=15)
    sql(f'INSERT INTO {db}.remove_rows VALUES(2,41)');caught('remove',db+'.remove_rows',port+2)
    assert api('GET','/remove',at=port+2)['archive_id']==replacement['archive_id']
    check('the recovered removal cannot affect a replacement archive or its delivery after the old handler wakes')
    api('DELETE','/remove',at=port+2);api('DELETE','/main',at=port+2);stop(third)
    check('normal removal drains delivery and metadata while retaining target user rows and S3 archives')

    cluster=cdc_cluster+'-sourceguard'
    source_tables=sql("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='tidb_cdc'")
    sql(f'CREATE TABLE {db}.source_guard_rows(id INT PRIMARY KEY,n INT); INSERT INTO {db}.source_guard_rows VALUES(1,50)')
    guard=spawn(run/'sourceguard',port,base['UPSTREAM']);ready(guard,port)
    create('sourceguard',db+'.source_guard_rows',port)
    def refused():
        value=api('GET','/sourceguard')
        return 'upstream and downstream are the same TiDB cluster' in str((value['redo'].get('delivery') or {}).get('error'))
    wait(refused,'redo source/target identity guard',attempts=600)
    assert sql("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='tidb_cdc'")==source_tables
    assert sql(f'SELECT id,n FROM {db}.source_guard_rows')=='1\t50'
    stop(guard)
    check('a source-cluster SQL target is rejected before session registration, redo metadata or user-row writes')
    receipt['completed']=True
except BaseException as error:
    receipt['error']=repr(error);raise
finally:
    for p in suspended:
        if p.poll() is None:p.send_signal(signal.SIGCONT)
    for connection in list(lock_connections):
        try:kill(connection);lock_connections.remove(connection)
        except Exception:pass
    cleanup();executor.shutdown(wait=True)
    receipt.update(binary_sha256=binary_hash,binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==binary_hash,
        controller_exit_codes=[p.poll() for p,_ in servers],owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)
