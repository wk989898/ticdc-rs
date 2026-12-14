#!/usr/bin/env python3
"""Managed S3 archives with absent SQL, cache loss, storage faults and retention."""
import control_test as c
from control_test import *
from s3_test import Storage, FaultProxy
import shutil

c.down_port=(13309 if is_mysql else 4005)+offset;down_port=c.down_port
c.base.update(DOWNSTREAM=f'mysql://root:{"ticdc-rs-demo" if is_mysql else ""}@127.0.0.1:{down_port}')
base=c.base;base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
cache=run/'cache';base.update(REDO_CACHE_DIR=str(cache),SORTER_DIR=str(run/'sorter'))
store=Storage(os.environ['S3_TEST_ENDPOINT'],os.environ['S3_TEST_BUCKET'],os.environ['AWS_ACCESS_KEY_ID'],os.environ['AWS_SECRET_ACCESS_KEY'])
proxy=FaultProxy(store.endpoint,17002+offset)
storage=store.uri('managed/'+run.name,proxy.url)
db='managed_s3_'+run.name.replace('.','_').replace('-','_')
target=None;target_log=None;cid=None
def check(text):print(f'PASS: {label} managed S3 redo {text}',flush=True)
def command(*args):
    p=subprocess.run(args,text=True,capture_output=True,timeout=60);assert p.returncode==0,(args,p.stdout,p.stderr);return p.stdout.strip()
def target_start():
    global target,target_log
    if is_mysql:command('docker','start',cid)
    else:
        binary=command('tiup','--binary','tidb:v8.5.8');target_log=open(run/'target.stdout','a')
        config=run/'target.toml';config.write_text(f'tmp-storage-path = "{run}/target-spill"\n')
        target=subprocess.Popen([binary,'--store=unistore',f'--path={run}/target','--host=127.0.0.1','--status-host=127.0.0.1',f'-P={down_port}',f'--status={10085+offset}',f'--socket={run}/target.sock',f'--temp-dir={run}/target-tmp',f'--config={config}',f'--log-file={run}/target.log'],stdout=target_log,stderr=target_log)
    def ready():
        if target is not None:assert target.poll() is None,(target.returncode,run)
        try:return sql('SELECT 1',True)=='1'
        except AssertionError:return False
    wait(ready,'private S3 SQL target',attempts=1200)
def target_stop():
    global target,target_log
    if is_mysql and cid:command('docker','stop','-t','3',cid)
    elif target:
        target.terminate()
        try:target.wait(timeout=20)
        except subprocess.TimeoutExpired:target.kill();target.wait(timeout=10)
        target=None;target_log.close();target_log=None
def create(id,table,at=storage,quota=64<<20,retention=None,snapshot=True):
    config=dict(level='eventual',storage=at,**{'disk-quota-bytes':quota})
    if retention is not None:config['retention-seconds']=retention
    return api('POST',body=dict(changefeed_id=id,table=f'{db}.{table}',snapshot=snapshot,snapshot_batch_size=2,replica_config=dict(consistent=config)),expected=201)
def manifest():return json.loads((run/'state/changefeeds.json').read_text())
def entry(id):return manifest()['feeds'][id]
def barrier():return int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
def captured(id,ts=None):
    ts=barrier() if ts is None else ts
    def ready():
        state=info(id);assert state['state']!='failed',state
        return state['snapshot_done'] and state['resolved_tso']>=ts
    wait(ready,f'{id} S3 capture',attempts=1800);return ts
def delivered(id,ts=None):
    ts=captured(id,ts)
    wait(lambda:info(id)['checkpoint_tso']>=ts,f'{id} S3 SQL delivery',attempts=1800);return ts
def equal(table,fields='id,n'):
    query=f'SELECT {fields} FROM {db}.{table} ORDER BY id';assert sql(query)==sql(query,True),(query,run)
def gc_expiry(id,archive_id,upstream):
    return gc_point(f'{upstream}:redo:{archive_id}')['expired_at']

try:
    print(f'Managed S3 integration artifacts: {run}',flush=True)
    if is_mysql:cid=command('docker','create','-p',f'127.0.0.1:{down_port}:3306','-e','MYSQL_ROOT_PASSWORD=ticdc-rs-demo','-e','MYSQL_ROOT_HOST=%',os.environ.get('MYSQL_IMAGE','quay.io/debezium/example-mysql:3.2'))
    sql(f"CREATE DATABASE {db}; CREATE TABLE {db}.a(id INT PRIMARY KEY CLUSTERED,n INT,payload BLOB,j JSON,tm TIME(6),g INT AS(n+1) STORED); INSERT INTO {db}.a(id,n,payload,j,tm) VALUES(1,1,X'00ff',JSON_OBJECT('d',CAST('1.0' AS JSON)),'-12:34:56.123456'); CREATE TABLE {db}.b(id INT PRIMARY KEY CLUSTERED,n INT,payload BLOB); INSERT INTO {db}.b VALUES(1,1,X'00'),(2,1,X'00'),(3,1,X'00'),(4,1,X'00')")
    server=launch();created=create('remote','a');captured('remote')
    initial=info('remote');archive_uri=initial['redo']['archive_uri'];original=store.meta(archive_uri)
    assert archive_uri.startswith(storage.split('?')[0]+'/') and initial['checkpoint_tso']<initial['resolved_tso']
    wait(lambda:info('remote')['redo']['delivery']['state']=='retrying','absent SQL delivery retry visible')
    stop(server,crash=True);shutil.rmtree(cache)
    sql(f'ALTER TABLE {db}.a ADD COLUMN extra INT DEFAULT 7; UPDATE {db}.a SET n=2')
    # Worker starts retrying Busy while remote ownership is still live. The
    # controller must retain normal intent, the same baseline, and the GC lease.
    server=launch();assert info('remote')['state']=='normal'
    expiry=gc_expiry('remote',initial['archive_id'],initial['upstream_id'])
    wait(lambda:gc_expiry('remote',initial['archive_id'],initial['upstream_id'])>expiry,'GC renewal during cold-cache writer lease wait',attempts=400)
    captured('remote')
    assert info('remote')['snapshot_tso']==initial['snapshot_tso'] and store.meta(archive_uri)['id']==original['id']
    target_start();delivered('remote');equal('a',"id,n,HEX(payload),JSON_TYPE(JSON_EXTRACT(j,'$.d')),tm,g,extra")
    check('captures with SQL absent, survives controller kill plus total cache loss, renews GC while waiting for remote ownership and delivers the original baseline after SQL recovery')
    healthy_storage=store.uri('healthy/'+run.name)
    create('healthy','b',healthy_storage,quota=2<<20,retention=0);delivered('healthy')
    # Fail the endpoint only for one feed. A warm cache contains the last
    # remotely published source watermark for fail-closed GC lease renewal.
    before=info('remote');expiry=gc_expiry('remote',initial['archive_id'],initial['upstream_id'])
    proxy.arm('all');failed_tx=json.loads(sql(f'UPDATE {db}.a SET n=3; SELECT @@tidb_last_txn_info'))['commit_ts']
    wait(lambda:entry('remote')['state']=='failed','S3 outage fails capture closed',attempts=1800)
    failed_meta=store.meta(archive_uri)
    assert before['resolved_tso']<=failed_meta['resolved']<failed_tx
    sql(f'UPDATE {db}.b SET n=2');delivered('healthy');equal('b','id,n,HEX(payload)')
    wait(lambda:gc_expiry('remote',initial['archive_id'],initial['upstream_id'])>expiry,'GC renewal from last published cache while S3 endpoint is down',attempts=400)
    assert store.meta(archive_uri)==failed_meta
    proxy.clear()
    wait(lambda:not entry('remote')['draining'],'failed S3 feed drains after endpoint recovery',attempts=1800)
    assert info('remote')['state']=='failed'
    api('POST','/remote/resume');delivered('remote');equal('a','id,n,g,extra')
    check('isolates an S3 outage, keeps published progress conservative, renews the failed feed GC lease from its published cache and resumes after recovery while a healthy feed continues')
    initial_floor=info('healthy')['retained_from_tso']
    for wave in range(17):
        tx=json.loads(sql(f"UPDATE {db}.b SET n=n+1,payload=REPEAT('{chr(65+wave)}',32768); SELECT @@tidb_last_txn_info"))['commit_ts']
        delivered('healthy',tx)
        wait(lambda:info('healthy')['retained_from_tso']>=tx,'remote automatic GC',attempts=1800)
    state=info('healthy');assert state['retained_from_tso']>initial_floor
    healthy_uri=state['redo']['archive_uri'];assert sum(s['size'] for s in store.catalog(healthy_uri).values())<2<<20
    assert 17*4*32768>2<<20;equal('b','id,n,SHA2(payload,256)')
    assert not store.root(healthy_uri)['trash'] and not store.root(healthy_uri)['deletes']
    check('automatically reuses a 2 MiB remote log quota across more than 2 MiB of changed values and removes committed native objects and retired metadata')
    api('POST','/remote/pause');saved=info('remote');stop(server);server=launch()
    assert info('remote')['state']=='stopped' and info('remote')['redo']['archive_uri']==archive_uri
    api('DELETE','/remote');assert store.meta(archive_uri)['id']==original['id']
    replacement=create('remote','a',snapshot=False);assert replacement['redo']['archive_uri']!=archive_uri
    delivered('remote');equal('a','id,n,g,extra')
    api('DELETE','/remote');api('DELETE','/healthy');stop(server)
    assert not store.root(archive_uri)['readers']
    check('preserves pause through restart, retains removed S3 archives and assigns a fresh generation when the changefeed ID is reused')
finally:
    proxy.clear();cleanup();target_stop();proxy.close()
    if cid:command('docker','rm','-f',cid)
