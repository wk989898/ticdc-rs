#!/usr/bin/env python3
"""Real TiKV -> S3, publication crashes, cold replay, corruption and remote pins."""
from control_test import *
from s3_test import Storage, FaultProxy
import hashlib
import shutil
import sqlite3

store=Storage(os.environ['S3_TEST_ENDPOINT'],os.environ['S3_TEST_BUCKET'],
    os.environ['AWS_ACCESS_KEY_ID'],os.environ['AWS_SECRET_ACCESS_KEY'])
proxy=FaultProxy(store.endpoint,17000+offset)
uri=store.uri('standalone/'+run.name,proxy.url)
db='redo_s3_'+run.name.replace('.','_').replace('-','_')
cache=run/'cache'
base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
base.update(REDO_CACHE_DIR=str(cache),SORTER_DIR=str(run/'sorter'),SNAPSHOT='1',SNAPSHOT_BATCH_SIZE='2')
offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1',REDO_CACHE_DIR=str(run/'reader-cache'))
def check(text):print(f'PASS: {label} S3 redo {text}',flush=True)
def meta():return store.meta(uri)
def command(action,*args,ok=True,storage=None,env=None):
    result=subprocess.run([str(root/'target/debug/ticdc-rs'),'redo',action,*(['--format=json'] if action in ['meta','apply'] else []),'--storage',storage or uri,*map(str,args)],env=env or offline,text=True,capture_output=True,timeout=120)
    (run/f'command-{time.time_ns()}.log').write_text(result.stdout+result.stderr)
    assert (result.returncode==0)==ok,(action,result.returncode,result.stdout,result.stderr,run)
    return json.loads(result.stdout) if ok else result
def capture(*args,storage=None,env=None,initialize=True):
    log=open(run/f'capture-{len(servers)}.log','a')
    proc=subprocess.Popen([str(root/'target/debug/ticdc-rs'),'redo','capture','--storage',storage or uri,'--filter',f'{db}.*',*map(str,args)],env=env or base,stdout=log,stderr=log)
    servers.append((proc,log))
    if initialize:
        def ready():
            assert proc.poll() is None,(log.name,proc.returncode)
            try:return bool(store.meta(storage or uri))
            except store.s3.exceptions.NoSuchKey:return False
        wait(ready,'S3 archive initialized')
    return proc
def barrier():return int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
def captured(proc,ts=None):
    ts=barrier() if ts is None else ts
    def ready():
        assert proc.poll() is None,(proc.returncode,run)
        state=meta();return state['capture']['snapshot_done'] and state['resolved']>=ts
    wait(ready,'S3 capture frontier',attempts=1800);return ts
def delivered(proc):
    ts=captured(proc)
    wait(lambda:meta()['checkpoint']>=ts,'S3 primary delivery checkpoint',attempts=1800)
def equal(table='a',fields="id,n,HEX(payload),JSON_TYPE(JSON_EXTRACT(j,'$.d')),tm,g,extra"):
    query=f'SELECT {fields} FROM {db}.{table} ORDER BY id'
    assert sql(query)==sql(query,True),(query,sql(query),sql(query,True),run)
def no_pins():assert not store.root(uri)['readers'],store.root(uri)['readers']
def applying():
    log=open(run/f'apply-{len(servers)}.log','a')
    proc=subprocess.Popen([str(root/'target/debug/ticdc-rs'),'redo','apply','--format=json','--storage',uri],env=offline,stdout=log,stderr=log)
    servers.append((proc,log));return proc
def row_lock():
    log=open(run/'row-lock.log','w+')
    env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo' if is_mysql else '')
    proc=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',f'SELECT CONNECTION_ID(); BEGIN; SELECT n FROM {db}.a WHERE id=1 FOR UPDATE; SELECT SLEEP(240); ROLLBACK'],env=env,stdout=log,stderr=log)
    locks.append((proc,log))
    def ready():
        log.seek(0);line=log.readline().strip()
        return line.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.{'processlist' if is_mysql else 'cluster_processlist'} WHERE ID={line} AND INFO='SELECT SLEEP(240)'",True)=='1'
    wait(ready,'target row lock');log.seek(0);connection=int(log.readline());lock_connections.append(connection)
    return connection,proc

try:
    print(f'S3 redo integration artifacts: {run}',flush=True)
    sql(f"CREATE DATABASE {db}; CREATE TABLE {db}.a(id INT PRIMARY KEY CLUSTERED,n INT,payload BLOB,j JSON,tm TIME(6),g INT AS(n+1) STORED); CREATE TABLE {db}.b(id INT PRIMARY KEY CLUSTERED,n INT)")
    sql(f'INSERT INTO {db}.a(id,n,payload,j,tm) VALUES'+','.join(f"({i},{i},X'00ff',JSON_OBJECT('d',CAST('1.0' AS JSON)),'-12:34:56.123456')" for i in range(1,129)))
    sql(f'INSERT INTO {db}.b VALUES(1,1)')
    proc=capture('--no-apply')
    wait(lambda:meta()['capture']['copied']>0 and not meta()['capture']['snapshot_done'],'partial S3 snapshot')
    original=meta();stop(proc,crash=True);shutil.rmtree(cache)
    duplicate=capture('--no-apply',initialize=False)
    assert duplicate.wait(timeout=30)!=0
    assert 'holds the archive lease' in Path(servers[-1][1].name).read_text()
    check('rejects a different-cache writer while the killed writer lease remains live')
    # This is an actual expired remote lease, not a forged control-object edit.
    wait(lambda:store.root(uri)['owner']['expires']<=int(time.time()),'writer lease expiry after total cache loss',attempts=900)
    sql(f'ALTER TABLE {db}.a ADD COLUMN extra INT DEFAULT 7; UPDATE {db}.a SET n=n+1000; UPDATE {db}.b SET n=2')
    proc=capture('--no-apply');captured(proc);stop(proc)
    assert meta()['id']==original['id'] and meta()['capture']['baseline']==original['capture']['baseline']
    assert meta()['capture']['copied']==129
    shutil.rmtree(cache)
    command('apply');equal();equal('b','id,n');no_pins()
    assert meta()['checkpoint']==meta()['base']
    check('resumes a partial snapshot from S3 after deleting all cache, preserves the original baseline and replays offline DDL plus exact JSON DOUBLE/TIME/generated values without source endpoints')
    proc=capture('--no-apply');captured(proc)
    # Fail after immutable upload/index creation but before the root CAS.
    before=store.root(uri);old_files=set(store.catalog(uri));old_native=store.native_meta(uri)
    # Empty-data heartbeats may legitimately advance both watermarks while
    # this live writer is idle. Exercise that window deliberately: equality
    # with the earlier meta is not the publication safety invariant.
    wait(lambda:store.native_meta(uri)['resolvedTs']>old_native['resolvedTs'],'native idle heartbeat before publication fault')
    proxy.arm('publish',before['head'])
    transaction=json.loads(sql(f'UPDATE {db}.a SET n=n+1 WHERE id=1; SELECT @@tidb_last_txn_info'))['commit_ts']
    wait(proxy.hit.is_set,'blocked root publication')
    candidate=proxy.candidate;assert candidate and candidate['head']!=before['head']
    published=store.root(uri);native=store.native_meta(uri)
    (run/'blocked-publication.json').write_text(json.dumps(dict(transaction_tso=transaction,old_native=old_native,blocked_native=native,published_resolved=published['meta']['resolved'],candidate_resolved=candidate['meta']['resolved']),indent=2)+'\n')
    assert published['head']==before['head'] and published['meta']['resolved']<transaction
    assert old_native['resolvedTs']<native['resolvedTs']<transaction
    assert native['checkpointTs']==old_native['checkpointTs']
    staged=[k for k in store.objects(uri) if k.startswith('_ticdc_rs/data/')];assert staged
    unpublished=set(store.objects(uri))-set(old_files)
    assert not any(k.endswith('.log') for k in unpublished)
    stop(proc,crash=True);proxy.clear()
    proc=capture('--no-apply');captured(proc);stop(proc)
    assert not any(k.startswith('_ticdc_rs/data/') for k in store.objects(uri))
    for k in staged:assert not store.exists(uri,k)
    command('apply');equal();no_pins()
    check('keeps staged objects invisible before root CAS and removes abandoned uploads/indexes on writer recovery')
    proc=capture('--no-apply');captured(proc)
    old_native=store.native_meta(uri)
    wait(lambda:store.native_meta(uri)['resolvedTs']>old_native['resolvedTs'],'native idle heartbeat before promotion fault')
    proxy.arm('promote')
    transaction=json.loads(sql(f'BEGIN; UPDATE {db}.a SET n=n+1 WHERE id=1; UPDATE {db}.b SET n=n+1; COMMIT; SELECT @@tidb_last_txn_info'))['commit_ts']
    wait(proxy.hit.is_set,'blocked native file promotion')
    committed=store.root(uri);native=store.native_meta(uri)
    (run/'blocked-promotion.json').write_text(json.dumps(dict(transaction_tso=transaction,old_native=old_native,blocked_native=native,published_resolved=committed['meta']['resolved'],promotions=committed['promotions']),indent=2)+'\n')
    assert committed['promotions'] and committed['meta']['resolved']>=transaction
    assert old_native['resolvedTs']<native['resolvedTs']<transaction
    assert native['checkpointTs']==old_native['checkpointTs']
    # Even before promotion, an independent reader must find every committed
    # segment in private staging and replay one whole source transaction.
    command('apply');equal();equal('b','id,n');no_pins()
    stop(proc,crash=True);proxy.clear()
    proc=capture('--no-apply');captured(proc);stop(proc)
    assert not store.root(uri)['promotions']
    assert store.native_meta(uri)['resolvedTs']==meta()['resolved']
    check('recovers a root committed before native promotion and supports cold whole-transaction replay directly from staged immutable data')
    # Change both tables in one transaction; corruption must fail before its
    # SQL commit/checkpoint, with the remote pin released on every error path.
    proc=capture('--no-apply')
    tx=json.loads(sql(f'BEGIN; UPDATE {db}.a SET n=n+1 WHERE id=1; UPDATE {db}.b SET n=n+1; COMMIT; SELECT @@tidb_last_txn_info'))['commit_ts']
    captured(proc,tx);stop(proc)
    saved_cp=sql(f"SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id='{meta()['id']}'",True)
    selected=next(s for s in store.catalog(uri).values() if s['max_ts']==tx)
    saved=store.get(uri,selected['name']);corrupt=bytearray(saved);corrupt[-1]^=1;store.put(uri,selected['name'],bytes(corrupt))
    failure=command('apply',ok=False);assert 'checksum' in failure.stderr or 'digest' in failure.stderr or 'hash' in failure.stderr,failure.stderr
    assert sql(f"SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id='{meta()['id']}'",True)==saved_cp;no_pins()
    store.put(uri,selected['name'],saved)
    head=store.root(uri)['head'];saved_index=store.get(uri,head['key']);store.put(uri,head['key'],saved_index+b' ')
    failure=command('apply',ok=False);assert 'checksum' in failure.stderr or 'digest' in failure.stderr or 'hash' in failure.stderr,failure.stderr
    no_pins();store.put(uri,head['key'],saved_index)
    command('apply');equal();equal('b','id,n')
    check('rejects corrupt log/index objects before advancing SQL checkpoints and releases reader pins on failure')
    # Advance only the primary's native checkpoint; the independent SQL
    # ledger above deliberately did not authorize archive GC.
    proc=capture();delivered(proc);stop(proc)
    proc=capture('--no-apply');sql(f'UPDATE {db}.a SET n=n+1 WHERE id=1');captured(proc);stop(proc)
    connection,held=row_lock()
    lock_timeout=sql('SELECT @@GLOBAL.innodb_lock_wait_timeout',True)
    sql('SET GLOBAL innodb_lock_wait_timeout=180',True)
    process='processlist' if is_mysql else 'cluster_processlist'
    try:
        applier=applying()
        wait(lambda:sql(f"SELECT COUNT(*) FROM information_schema.{process} WHERE INSTR(INFO,'DELETE FROM `{db}`.`a`')>0 AND ID!=CONNECTION_ID()",True)!='0','independent S3 applier blocked in SQL')
    finally:sql(f'SET GLOBAL innodb_lock_wait_timeout={lock_timeout}',True)
    assert store.root(uri)['readers']
    before=meta();files=set(store.catalog(uri))
    failure=command('gc',ok=False,env=base);assert 'blocked by an active applier' in failure.stderr,failure.stderr
    assert meta()==before and set(store.catalog(uri))==files
    # Suspend the actual process past its remote TTL. GC may now progress,
    # but resuming that process must roll back its blocked SQL transaction.
    saved_cp=sql(f"SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id='{meta()['id']}'",True)
    applier.send_signal(signal.SIGSTOP)
    wait(lambda:all(p['expires']<=int(time.time()) for p in store.root(uri)['readers'].values()),'suspended reader remote lease expiry',attempts=900)
    expired_gc=command('gc',env=base);assert expired_gc['segments']>0
    sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {connection}',True);lock_connections.remove(connection);held.wait(timeout=15)
    applier.send_signal(signal.SIGCONT);assert applier.wait(timeout=60)!=0;no_pins()
    assert sql(f"SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id='{meta()['id']}'",True)==saved_cp
    assert 'lease expired' in Path(servers[-1][1].name).read_text()
    command('apply');equal()
    check('allows GC after a genuinely suspended reader lease expires, then aborts that reader transaction on resume without resurrecting the pin or advancing its SQL checkpoint')
    proc=capture();delivered(proc);stop(proc)
    floor=meta()['checkpoint'];result=command('gc',env=base)
    assert result['retained_from']==floor and result['segments']>0 and result['bytes']>0,result
    assert set(store.catalog(uri))<files and not store.root(uri)['deletes']
    command('apply');equal()
    sql(f"DELETE FROM tidb_cdc.redo_checkpoints WHERE id='{meta()['id']}'",True)
    failure=command('apply',ok=False);assert 'retained redo range' in failure.stderr,failure.stderr;no_pins()
    command('apply','--start-ts',floor);equal()
    check('uses remote reader pins across independent cache directories, prunes only durably delivered history and enforces the retained range for new SQL ledgers')
    # A quota failure must leave the published resolved frontier before the
    # complete oversized transaction. Restart with a larger quota recovers it.
    proc=capture('--no-apply','--disk-quota-bytes',1<<20)
    tx=json.loads(sql(f"BEGIN; UPDATE {db}.a SET payload=REPEAT('q',16384); COMMIT; SELECT @@tidb_last_txn_info"))['commit_ts']
    assert proc.wait(timeout=120)!=0
    assert 'quota exhausted' in Path(servers[-1][1].name).read_text() and meta()['resolved']<tx
    proc=capture('--no-apply','--disk-quota-bytes',64<<20);captured(proc,tx);stop(proc)
    command('apply');equal('a',"id,n,SHA2(payload,256),JSON_TYPE(JSON_EXTRACT(j,'$.d')),tm,g,extra")
    check('fails closed on a transaction larger than the S3 archive quota and recovers from the last published frontier after increasing quota')
finally:
    for proc,_ in servers:
        if proc.poll() is None:proc.send_signal(signal.SIGCONT)
    proxy.clear();cleanup();proxy.close()
