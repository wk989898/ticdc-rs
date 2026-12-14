#!/usr/bin/env python3
"""Real concurrent index jobs, table dependencies and per-job SQL fencing."""
import hashlib
from control_test import *

binary=Path(os.environ.get('DEPENDENCY_TEST_BINARY',root/'target/debug/ticdc-rs')).resolve()
binary_hash=hashlib.sha256(binary.read_bytes()).hexdigest()
db='deps_'+re.sub('[^A-Za-z0-9]','_',run.name);dest=db+'_dest'
checks=[];receipt=dict(completed=False,checks=checks,scope='table-scoped asynchronous DDL barriers, expression indexes and per-job session fencing')

def check(message):checks.append(message);print('PASS: TiDB DDL dependency',message,flush=True)
def native(method,path,body=None,allowed=(200,)):
    request=urllib.request.Request(f'http://127.0.0.1:{port}/api/v2/'+path,
        data=None if body is None else json.dumps(body).encode(),method=method,headers={'Content-Type':'application/json'})
    try:response=urllib.request.urlopen(request,timeout=180 if method=='DELETE' else 45)
    except urllib.error.HTTPError as error:response=error
    value=json.load(response);assert response.code in allowed,(response.code,value,path);return response.code,value
def spawn(directory,at):
    log=open(run/f'capture-{len(servers)}.log','w')
    proc=subprocess.Popen([str(binary),'server','--listen',f'127.0.0.1:{at}','--data-dir',str(directory),'--cluster-id',cdc_cluster],env=base,stdout=log,stderr=log);servers.append((proc,log))
    def ready():
        assert proc.poll() is None,log.name
        try:
            with urllib.request.urlopen(f'http://127.0.0.1:{at}/api/v2/status',timeout=1) as response:return json.load(response)['pid']==proc.pid
        except OSError:return False
    wait(ready,'capture ready');return proc
def state():
    value=native('GET','changefeeds/dep')[1];assert value['state']=='normal',value;return value
def caught():
    barrier=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    wait(lambda:state()['checkpoint_ts']>=barrier,'dependent feed checkpoint',attempts=1800)
def active(table):
    return sql(f"SELECT JOB_ID FROM information_schema.ddl_jobs WHERE DB_NAME='{db}' AND TABLE_NAME='{table}' AND JOB_TYPE LIKE 'add index%' AND STATE IN ('running','queueing')",True).splitlines()
def during(table,job_id,predicate,description):
    def ready():
        state();assert str(job_id) in active(table),('index finished before '+description,table,job_id,run)
        return predicate()
    wait(ready,description)
def value(table,id):return sql(f'SELECT n FROM {db}.{table} WHERE id={id}',True).split('.')[0]
def exists(schema,table):return sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{schema}' AND table_name='{table}'",True)=='1'
def move(table,target):
    id=sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='{table}'")
    return native('POST',f'changefeeds/dep/move_table?tableID={id}&targetNodeID={target}&wait=true',{},allowed=(200,500))[0]
def hold_schema():
    log=open(run/'schema-lock.log','w+')
    query=f"SELECT CONNECTION_ID();SET tidb_txn_mode='pessimistic';BEGIN;SELECT n FROM {db}.c WHERE id=1 FOR UPDATE;SELECT SLEEP(180)"
    proc=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',query],stdout=log,stderr=log);locks.append((proc,log))
    def ready():
        assert proc.poll() is None;log.seek(0);lines=log.read().splitlines()
        return len(lines)>=2 and sql(f"SELECT COUNT(*) FROM information_schema.cluster_processlist WHERE ID={lines[0]} AND INFO='SELECT SLEEP(180)'",True)=='1'
    wait(ready,'old schema transaction held');log.seek(0);connection=int(log.readline());lock_connections.append(connection);return proc,connection

try:
    assert not is_mysql
    variables=['tidb_enable_dist_task','tidb_ddl_enable_fast_reorg','tidb_ddl_reorg_worker_cnt','tidb_ddl_reorg_batch_size']
    saved={v:sql('SELECT @@GLOBAL.'+v,True) for v in variables}
    sql('SET GLOBAL tidb_enable_dist_task=OFF;SET GLOBAL tidb_ddl_enable_fast_reorg=OFF;SET GLOBAL tidb_ddl_reorg_worker_cnt=4;SET GLOBAL tidb_ddl_reorg_batch_size=256',True)
    setup=f'CREATE DATABASE {db};CREATE DATABASE {dest};CREATE TABLE {db}.a(id INT PRIMARY KEY,n DECIMAL(65,30));INSERT INTO {db}.a VALUES(0,0);'
    for i in range(21):setup+=f'INSERT INTO {db}.a SELECT id+{1<<i},n+{1<<i} FROM {db}.a;'
    setup+=f'CREATE TABLE {db}.b LIKE {db}.a;ALTER TABLE {db}.b ADD INDEX old_expr((n+1));'
    for part in range(4):setup+=f'INSERT INTO {db}.b SELECT * FROM {db}.a WHERE id>={part*(1<<19)} AND id<{(part+1)*(1<<19)};'
    setup+=f'CREATE TABLE {db}.c(id INT PRIMARY KEY,n INT);INSERT INTO {db}.c VALUES(1,1);'
    for downstream in [False,True]:
        for statement in setup.split(';'):
            if statement:sql(statement,downstream)
    # The pending expression index must not relax validation of this public one.
    sql('SET GLOBAL tidb_ddl_reorg_worker_cnt=1;SET GLOBAL tidb_ddl_reorg_batch_size=32',True)
    first=spawn(run/'state',port);second=spawn(run/'second',port+1)
    wait(lambda:len(native('GET','captures')[1]['items'])==2,'two captures')
    native('POST','changefeeds',dict(changefeed_id='dep',sink_uri=base['DOWNSTREAM']+'/?read-timeout=50ms',replica_config=dict(filter=dict(rules=[db+'.*',dest+'.*']))));caught()
    sql(f'ALTER TABLE {db}.a ADD INDEX idx_n(n);UPDATE {db}.a SET n=900001 WHERE id=1')
    wait(lambda:active('a'),'first index running');a_job=int(active('a')[0])
    during('a',a_job,lambda:value('a',1)=='900001','first index accepts DML')
    sql(f'ALTER TABLE {db}.c ADD extra INT DEFAULT 7;INSERT INTO {db}.c(id,n) VALUES(2,2)')
    during('a',a_job,lambda:sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{db}' AND table_name='c' AND column_name='extra'",True)=='1' and value('c',2)=='2','unrelated DDL and its following DML')
    check('ALTER on another table and subsequent DML commit while the original index job remains running')

    sql(f'ALTER TABLE {db}.b ADD INDEX expr_n((CAST(n AS CHAR(80) CHARACTER SET utf8mb4)));UPDATE {db}.b SET n=900002 WHERE id=2')
    wait(lambda:active('b'),'expression index running');b_job=int(active('b')[0])
    during('b',b_job,lambda:value('b',2)=='900002','DML during functional-index backfill')
    assert str(a_job) in active('a');receipt['first_jobs']=dict(a=a_job,b=b_job)
    check('two target index jobs run concurrently; the functional index permits DML while its hidden column is still being built')
    sql(f'USE {db};CREATE TABLE {dest}.c_copy LIKE c;INSERT INTO {db}.c(id,n) VALUES(3,3)')
    during('b',b_job,lambda:exists(dest,'c_copy') and value('c',3)=='3','unrelated CREATE LIKE')
    check('CREATE LIKE on an unrelated source table crosses neither active index barrier')
    native('POST','changefeeds/dep/pause',{});assert str(b_job) in active('b');native('POST','changefeeds/dep/resume',{})
    sql(f'UPDATE {db}.b SET n=900003 WHERE id=3');during('b',b_job,lambda:value('b',3)=='900003','DML after pause/resume')
    check('pause and resume fence submission and DML sessions while preserving accepted per-job sessions')
    stop(first,crash=True);stop(second,crash=True);first=spawn(run/'state',port)
    wait(lambda:native('GET','status')[1]['is_owner'],'new coordinator')
    sql(f'UPDATE {db}.b SET n=900004 WHERE id=4');during('b',b_job,lambda:value('b',4)=='900004','DML after restart')
    check('a new coordinator recovers accepted expression-index identity without resubmitting its job')

    sql(f'USE {db};CREATE TABLE {dest}.b LIKE b;UPDATE {db}.b SET n=900005 WHERE id=5')
    for _ in range(10):
        assert str(b_job) in active('b');assert not exists(dest,'b');assert value('b',5)!='900005';time.sleep(.1)
    check('unqualified cross-database CREATE LIKE waits for the shared source table rather than its exclusive target name')
    wait(lambda:not active('a') and not active('b'),'first index jobs finish',attempts=3000);caught()
    metadata=f"SELECT TABLE_SCHEMA,TABLE_NAME,INDEX_NAME,NON_UNIQUE,SEQ_IN_INDEX,IFNULL(COLUMN_NAME,'') FROM information_schema.statistics WHERE TABLE_SCHEMA IN ('{db}','{dest}') ORDER BY 1,2,3,5"
    source_metadata=sql(metadata);target_metadata=sql(metadata,True)
    assert source_metadata==target_metadata,(source_metadata,target_metadata)
    # TiDB's TableInfo reconstruction makes CAST result type and collation
    # explicit. Compare each actual expression over every row as well as the
    # index shape; job completion separately validates its full SQL AST.
    expressions=metadata.replace("INDEX_NAME,NON_UNIQUE,SEQ_IN_INDEX,IFNULL(COLUMN_NAME,'')",'INDEX_NAME,EXPRESSION').replace(' ORDER BY 1,2,3,5',' AND EXPRESSION IS NOT NULL ORDER BY 1,2,3')
    receipt['expression_results']=[]
    source_expressions=[line.split('\t',3) for line in sql(expressions).splitlines()]
    target_expressions=[line.split('\t',3) for line in sql(expressions,True).splitlines()]
    assert len(source_expressions)==len(target_expressions)==4,(source_expressions,target_expressions)
    for source,target in zip(source_expressions,target_expressions):
        assert source[:3]==target[:3],(source,target)
        def checksum(definition,downstream):
            schema,table,_,expression=definition
            return sql(f'SELECT COUNT(*),BIT_XOR(CRC32(BINARY ({expression}))),SUM(OCTET_LENGTH(({expression}))),SUM(({expression}) IS NULL) FROM {schema}.{table}',downstream)
        source_sum=checksum(source,False);target_sum=checksum(target,True)
        assert source_sum==target_sum,(source,target,source_sum,target_sum)
        receipt['expression_results'].append(dict(source=source,target=target,source_totals=source_sum,target_totals=target_sum))
    receipt['table_totals']={}
    for table in ['a','b']:
        query=f'SELECT COUNT(*),SUM(n) FROM {db}.{table}';source=sql(query);target=sql(query,True)
        assert source==target and int(source.split()[0])==1<<21,(source,target)
        receipt['table_totals'][table]=dict(source=source,target=target)
    check('completed expression indexes, existing indexes, cloned definitions and all 2,097,152 rows per table match the source')

    second=spawn(run/'second',port+1);wait(lambda:len(native('GET','captures')[1]['items'])==2,'second capture returns')
    target=next(v['id'] for v in native('GET','captures')[1]['items'] if v['address']==f'127.0.0.1:{port+1}')
    sql(f'ALTER TABLE {db}.b ADD INDEX cancel_expr((n+2));UPDATE {db}.b SET n=900006 WHERE id=6')
    wait(lambda:active('b'),'new accepted expression index');cancel_job=int(active('b')[0]);during('b',cancel_job,lambda:value('b',6)=='900006','DML before a blocked unrelated DDL')
    sql(f'ALTER TABLE {db}.a ADD INDEX another_n(n);UPDATE {db}.a SET n=900007 WHERE id=7')
    wait(lambda:active('a'),'other accepted index');other_job=int(active('a')[0]);during('a',other_job,lambda:value('a',7)=='900007','second accepted job')
    blocker,connection=hold_schema();old_c=sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='c'")
    sql(f'TRUNCATE TABLE {db}.c;INSERT INTO {db}.c(id,n) VALUES(4,4)')
    feed=key('dep');wait(lambda:sql(f"SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed='{feed}'",True)=='1','unacknowledged unrelated DDL')
    import threading
    releases=[]
    def release_schema():
        try:sql(f'KILL TIDB {connection}',True);releases.append(True)
        except Exception as error:releases.append(error)
    timer=threading.Timer(2,release_schema);timer.start()
    receipt['move_responses']=[native('POST',f'changefeeds/dep/move_table?tableID={old_c}&targetNodeID={target}&wait=true',{},allowed=(200,500))[0]]
    timer.join();assert releases==[True],releases;lock_connections.remove(connection);blocker.wait(timeout=15)
    if receipt['move_responses'][0]!=200:receipt['move_responses'].append(native('POST',f'changefeeds/dep/move_table?tableID={old_c}&targetNodeID={target}&wait=true',{},allowed=(200,500))[0]);assert receipt['move_responses'][-1]==200
    caught();assert value('c',4)=='4'
    check('moving an unacknowledged unrelated DDL preserves both accepted index jobs and recovers its own retained intent')
    assert str(cancel_job) in active('b');cancelled=sql(f'ADMIN CANCEL DDL JOBS {cancel_job}',True);assert 'successful' in cancelled,cancelled
    wait(lambda:native('GET','changefeeds/dep')[1]['state']=='failed','cancelled expression index fails the feed')
    check('a cancelled accepted expression-index job fails delivery even when other DDL jobs are still active')
    native('DELETE','changefeeds/dep');assert sql(f"SELECT COUNT(*) FROM tidb_cdc.ddl_jobs WHERE feed='{feed}'",True)=='0'
    assert not active('a') and not active('b');receipt['other_job']=other_job
    check('removal drains every remaining background job before releasing durable ownership')
    receipt['completed']=True
finally:
    cleanup()
    if 'saved' in globals():
        for variable,value in reversed(list(saved.items())):sql(f'SET GLOBAL {variable}={value}',True)
    receipt.update(binary_sha256=binary_hash,binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==binary_hash,owned_processes_stopped=all(proc.poll() is not None for proc,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)
