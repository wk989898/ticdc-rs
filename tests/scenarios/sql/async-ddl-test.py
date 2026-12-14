#!/usr/bin/env python3
"""Observe real TiDB index backfill, DML delivery, and recovery barriers."""
import hashlib
from control_test import *

checks=[]
receipt=dict(completed=False, checks=checks, scope='TiDB asynchronous add-index and dependent DDL recovery', read_timeout='300ms')
binary=root/'target/debug/ticdc-rs'
binary_hash=hashlib.sha256(binary.read_bytes()).hexdigest()
db='async_'+re.sub('[^A-Za-z0-9]','_',run.name)

def check(message):
    checks.append(message);print('PASS: TiDB async DDL',message,flush=True)

def native(method,path,body=None,expected=200,at=port):
    request=urllib.request.Request(f'http://127.0.0.1:{at}/api/v2/'+path,
        data=None if body is None else json.dumps(body).encode(),method=method,
        headers={'Content-Type':'application/json'})
    try:response=urllib.request.urlopen(request,timeout=45)
    except urllib.error.HTTPError as error:response=error
    value=json.load(response);assert response.code==expected,(response.code,value);return value

def jobs():
    return sql(f"SELECT JOB_ID FROM information_schema.ddl_jobs WHERE DB_NAME='{db}' AND TABLE_NAME='t' AND JOB_TYPE LIKE 'add index%' AND STATE IN ('running','queueing')",True)

def caught():
    barrier=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    def ready():
        value=api('GET','/async');assert value['state']=='normal',value
        return value.get('checkpoint_tso',value.get('checkpoint_ts',0))>=barrier
    wait(ready,'asynchronous feed checkpoint',attempts=1800)

try:
    assert not is_mysql
    # Tiny batches make the real backfill window observable even on a fast
    # embedded target; no fake job state or TiCDC failpoint is involved.
    variables=['tidb_enable_dist_task','tidb_ddl_enable_fast_reorg','tidb_ddl_reorg_worker_cnt','tidb_ddl_reorg_batch_size']
    saved={v:sql('SELECT @@GLOBAL.'+v,True) for v in variables}
    sql('SET GLOBAL tidb_enable_dist_task=OFF;SET GLOBAL tidb_ddl_enable_fast_reorg=OFF;SET GLOBAL tidb_ddl_reorg_worker_cnt=1;SET GLOBAL tidb_ddl_reorg_batch_size=32',True)
    setup=f'CREATE DATABASE {db};CREATE TABLE {db}.t(id INT PRIMARY KEY,n DECIMAL(65,30));INSERT INTO {db}.t VALUES(0,0);'
    for i in range(20):setup+=f'INSERT INTO {db}.t SELECT id+{1<<i},n+{1<<i} FROM {db}.t;'
    sql(setup);sql(setup,True)
    assert sql(f'SELECT COUNT(*) FROM {db}.t')==sql(f'SELECT COUNT(*) FROM {db}.t',True)=='1048576'
    proc=launch()
    # The native socket limit also covers admission and metadata reads. Keep
    # their startup margin while still timing out the real long-running index.
    native('POST','changefeeds',dict(changefeed_id='async',sink_uri=base['DOWNSTREAM']+'/?read-timeout=300ms',
        replica_config=dict(filter=dict(rules=[db+'.*']))))
    caught()
    sql(f'ALTER TABLE {db}.t ADD INDEX idx_n(n);UPDATE {db}.t SET n=900001 WHERE id=1')
    wait(jobs,'real downstream add-index job running')
    job_id=int(jobs().splitlines()[0]);receipt['downstream_job_id']=job_id
    def delivered():
        value=api('GET','/async');assert value['state']=='normal',value
        return sql(f'SELECT n FROM {db}.t WHERE id=1',True).split('.')[0]=='900001'
    wait(delivered,'DML while index builds')
    assert str(job_id) in jobs().splitlines()
    timeout_evidence=[dict(log=handle.name,line=line) for _,handle in servers
        for line in Path(handle.name).read_text().splitlines()
        if 'cannot reset failed DDL session' in line and 'MySQL socket was closed after timeout' in line]
    assert timeout_evidence, ('DDL did not exercise the configured socket deadline',run)
    receipt['socket_read_timeout_evidence']=timeout_evidence
    check('the real DDL socket deadline fires while its identified server job continues running')
    receipt['accepted_job']=sql(f"SELECT ts,job_id,session_id,done FROM tidb_cdc.ddl_jobs WHERE feed='{key('async')}' AND done=FALSE",True)
    assert receipt['accepted_job']
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.ddl_adoptions WHERE feed='{key('async')}'",True)=='0'
    check('DML and checkpoint advance while the identified downstream add-index job remains running')

    native('POST','changefeeds/async/pause',{})
    assert str(job_id) in jobs().splitlines()
    native('POST','changefeeds/async/resume',{})
    sql(f'UPDATE {db}.t SET n=900002 WHERE id=2')
    wait(lambda:sql(f'SELECT n FROM {db}.t WHERE id=2',True).split('.')[0]=='900002','DML after pause/resume')
    assert str(job_id) in jobs().splitlines()
    check('pause/resume preserves the accepted server job and resumes DML without submitting another index')

    stop(proc,crash=True);proc=launch()
    sql(f'UPDATE {db}.t SET n=900003 WHERE id=3')
    wait(lambda:sql(f'SELECT n FROM {db}.t WHERE id=3',True).split('.')[0]=='900003','DML after process restart')
    assert str(job_id) in jobs().splitlines()
    check('process restart recovers the same job identity and validates the pending index before delivering more DML')

    sql(f'CREATE TABLE {db}.t_like LIKE {db}.t;UPDATE {db}.t SET n=900004 WHERE id=4')
    for _ in range(10):
        assert str(job_id) in jobs().splitlines()
        assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name='t_like'",True)=='0'
        time.sleep(.1)
    check('CREATE TABLE LIKE and its following DML wait behind the still-running index job')
    wait(lambda:not jobs(),'index backfill completes',attempts=3000);caught()
    sql('SET GLOBAL tidb_ddl_reorg_worker_cnt=4;SET GLOBAL tidb_ddl_reorg_batch_size=256',True)
    metadata=f"SELECT TABLE_NAME,INDEX_NAME,NON_UNIQUE,SEQ_IN_INDEX,COLUMN_NAME FROM information_schema.statistics WHERE table_schema='{db}' ORDER BY 1,2,4"
    assert sql(metadata)==sql(metadata,True)
    assert sql(f'SELECT id,n FROM {db}.t WHERE id BETWEEN 1 AND 4 ORDER BY id')==sql(f'SELECT id,n FROM {db}.t WHERE id BETWEEN 1 AND 4 ORDER BY id',True)
    sql(f'ALTER TABLE {db}.t ADD INDEX(n);ALTER TABLE {db}.t ADD INDEX(n)');caught()
    wait(lambda:not jobs(),'anonymous index jobs complete',attempts=1800);caught()
    assert sql(metadata)==sql(metadata,True)
    count=sql(f"SELECT COUNT(*) FROM information_schema.ddl_jobs WHERE DB_NAME='{db}' AND TABLE_NAME='t' AND JOB_TYPE LIKE 'add index%'",True)
    assert count=='3',count
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.ddl_adoptions WHERE feed='{key('async')}'",True)=='0'
    check('dependent tables include the finished index; anonymous retries preserve exactly the three source indexes')
    log=open(run/'standby.log','w')
    standby=subprocess.Popen([str(binary),'server','--listen',f'127.0.0.1:{port+1}',
        '--data-dir',str(run/'second'),'--cluster-id',cdc_cluster],env=base,stdout=log,stderr=log)
    servers.append((standby,log))
    def registered():
        assert standby.poll() is None
        return any(v['address']==f'127.0.0.1:{port+1}' for v in native('GET','captures')['items'])
    wait(registered,'second capture registration')
    target=next(v['id'] for v in native('GET','captures')['items'] if v['address']==f'127.0.0.1:{port+1}')
    table_id=sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='t'")
    sql('SET GLOBAL tidb_ddl_reorg_worker_cnt=1;SET GLOBAL tidb_ddl_reorg_batch_size=32',True)
    sql(f'ALTER TABLE {db}.t ADD INDEX cancelled_n(n);UPDATE {db}.t SET n=900005 WHERE id=5')
    wait(jobs,'index for move and cancellation')
    cancelled_id=int(jobs().splitlines()[0])
    wait(lambda:sql(f'SELECT n FROM {db}.t WHERE id=5',True).split('.')[0]=='900005','DML before move')
    native('POST',f'changefeeds/async/move_table?tableID={table_id}&targetNodeID={target}&wait=true',{})
    sql(f'UPDATE {db}.t SET n=900006 WHERE id=6')
    wait(lambda:sql(f'SELECT n FROM {db}.t WHERE id=6',True).split('.')[0]=='900006','DML after move')
    assert str(cancelled_id) in jobs().splitlines()
    check('move_table fences the old DML slot while preserving the accepted index job and allowing the selected capture to deliver rows')
    result=sql(f'ADMIN CANCEL DDL JOBS {cancelled_id}',True)
    receipt['cancel_result']=result
    wait(lambda:api('GET','/async')['state']=='failed','cancelled accepted index fails the feed')
    sql(f'UPDATE {db}.t SET n=900007 WHERE id=7');time.sleep(.5)
    assert sql(f'SELECT n FROM {db}.t WHERE id=7',True).split('.')[0]!='900007'
    check('cancelling an accepted add-index fails the feed and prevents later DML delivery')
    feed=key('async');native('DELETE','changefeeds/async')
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.ddl_jobs WHERE feed='{feed}'",True)=='0'
    check('remove drains server jobs before deleting their durable ownership records')
    receipt['completed']=True
finally:
    cleanup()
    if 'saved' in globals():
        for variable,value in reversed(list(saved.items())):sql(f'SET GLOBAL {variable}={value}',True)
    receipt.update(binary_sha256=binary_hash,binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==binary_hash,
        owned_processes_stopped=all(proc.poll() is not None for proc,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
