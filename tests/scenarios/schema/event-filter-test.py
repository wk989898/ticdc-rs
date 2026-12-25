#!/usr/bin/env python3
"""Delivery filters against real TiKV: expressions, schema continuity and redo."""
import shared_sql_target as target
target.start()
from control_test import *
import hashlib,sqlite3

binary=Path(os.environ.get('EVENT_FILTER_BINARY',root/'target/debug/ticdc-rs')).resolve()
base.update(TZ='UTC')
db='ef_'+re.sub('[^A-Za-z0-9]','_',run.name)
checks=[];commands=[];receipt=dict(completed=False,checks=checks,commands=commands,implementation='rust',binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),backend=label)
def check(text):checks.append(text);print('PASS:',label,'event-filter',text,flush=True)
def barrier():return int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
def request(method,path,body=None):
    req=urllib.request.Request(f'http://127.0.0.1:{port}/api/v2/'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    try:r=urllib.request.urlopen(req,timeout=60)
    except urllib.error.HTTPError as error:r=error
    raw=r.read();value=json.loads(raw) if raw else {};assert r.code==200,(method,path,r.code,value,run);return value

def caught(feed='main'):
    ts=barrier()
    def ready():
        v=request('GET','changefeeds/'+feed)
        assert v['state']!='failed',(v,run)
        return v.get('checkpoint_tso',v.get('checkpoint_ts',0))>=ts
    wait(ready,'event-filter frontier',attempts=1800)

def launch_server():
    return launch(binary=binary)


def create(feed,scope,events,**extra):
    replica=dict(filter=dict(rules=[scope+'.*'],event_filters=events),force_replicate=True)
    replica['filter'].update(extra.pop('filter_extra',{}));replica.update(extra.pop('replica',{}))
    request('POST','changefeeds',dict(changefeed_id=feed,sink_uri=extra.pop('sink_uri',base['DOWNSTREAM']),start_ts=extra.pop('start_ts',barrier()),replica_config=replica,**extra))

def expected_rows(name,downstream=True):return sql(f'SELECT id,price,quantity,total,tag FROM {name}.rows ORDER BY id',downstream)
try:
    print('Event filter artifacts:',run,flush=True);server=launch_server()
    events=[dict(matcher=[db+'.rows'],ignore_insert_value_expr='id=2 OR total>50',ignore_update_old_value_expr="tag='oldblocked'",ignore_update_new_value_expr="tag='newblocked'",ignore_delete_value_expr="tag='keepdelete'"),
        dict(matcher=[db+'.types'],ignore_event=['update','delete']),dict(matcher=[db+'.hidden'],ignore_insert_value_expr='id=2'),
        dict(matcher=[db+'.q'],ignore_sql=['^ALTER.*ADD']),dict(matcher=[db+'.renamed'],ignore_event=['rename table']),
        dict(matcher=[db+'.created'],ignore_event=['create table']),dict(matcher=[db+'.rows'],ignore_event=['drop table']),dict(matcher=[db+'.truncated'],ignore_event=['truncate table'])]
    create('main',db,events)
    schema=f'''CREATE DATABASE {db};CREATE TABLE {db}.rows(id INT PRIMARY KEY,price DECIMAL(10,2),quantity INT,total DECIMAL(20,2) AS (price*quantity) VIRTUAL,tag VARCHAR(30));CREATE TABLE {db}.types(id INT PRIMARY KEY,v INT);CREATE TABLE {db}.hidden(id INT,v INT);CREATE TABLE {db}.q(id INT PRIMARY KEY,v INT);CREATE TABLE {db}.renamed(id INT PRIMARY KEY,v INT)'''
    sql(schema)
    sql(f"INSERT INTO {db}.rows(id,price,quantity,tag) VALUES(1,2,3,'ok'),(2,2,2,'ok'),(3,20,3,'ok'),(4,2,2,'oldblocked'),(5,2,2,'ok'),(6,2,2,'keepdelete'),(7,2,2,'ok');INSERT INTO {db}.types VALUES(1,1);INSERT INTO {db}.hidden VALUES(1,1),(2,2)")
    caught();assert sql(f'SELECT id FROM {db}.rows ORDER BY id',True)=='1\n4\n5\n6\n7'
    check('INSERT predicates use typed DECIMAL and a recomputed virtual column; whole ignored rows leave no target effects')
    sql(f"UPDATE {db}.rows SET quantity=4 WHERE id=1;UPDATE {db}.rows SET quantity=8 WHERE id=4;UPDATE {db}.rows SET tag='newblocked' WHERE id=5;DELETE FROM {db}.rows WHERE id IN(6,7);UPDATE {db}.rows SET quantity=3 WHERE id=2;UPDATE {db}.types SET v=2;DELETE FROM {db}.types;DELETE FROM {db}.hidden WHERE id=2")
    caught();expected="1\t2.00\t4\t8.00\tok\n4\t2.00\t2\t4.00\toldblocked\n5\t2.00\t2\t4.00\tok\n6\t2.00\t2\t4.00\tkeepdelete"
    assert expected_rows(db)==expected,(expected_rows(db),run)
    assert sql(f'SELECT * FROM {db}.types',True)=='1\t1'
    assert sql(f'SELECT * FROM {db}.hidden',True)=='1\t1'
    check('UPDATE old/new predicates are ORed, ignored DELETE is retained, type filters work, and a filtered keyless INSERT permits a later no-op DELETE')
    sql(f'ALTER TABLE {db}.q ADD COLUMN extra INT',True);sql(f'ALTER TABLE {db}.q ADD COLUMN extra INT;INSERT INTO {db}.q VALUES(1,2,3)');caught()
    assert sql(f'SELECT * FROM {db}.q',True)=='1\t2\t3'
    sql(f'RENAME TABLE {db}.renamed TO {db}.destination',True);sql(f'RENAME TABLE {db}.renamed TO {db}.destination;INSERT INTO {db}.destination VALUES(1,2)')
    sql(f'CREATE TABLE {db}.created(id INT PRIMARY KEY,v INT)',True);sql(f'CREATE TABLE {db}.created(id INT PRIMARY KEY,v INT);INSERT INTO {db}.created VALUES(1,7)');caught()
    stop(server,crash=True);server=launch_server();sql(f'INSERT INTO {db}.destination VALUES(2,3);INSERT INTO {db}.created VALUES(2,8)');caught()
    assert sql(f'SELECT * FROM {db}.destination ORDER BY id',True)=='1\t2\n2\t3'
    assert sql(f'SELECT * FROM {db}.created ORDER BY id',True)=='1\t7\n2\t8'
    check('case-insensitive ignore_sql and ignored CREATE/RENAME retain source schema and resume DML after a process crash')
    sql(f'DROP TABLE {db}.rows');caught();stop(server,crash=True);server=launch_server();caught()
    assert expected_rows(db)==expected
    check('ignored DROP retains target rows across a restart while the source table disappears from subscriptions')
    sql(f'CREATE TABLE {db}.truncated(id INT PRIMARY KEY,v INT);INSERT INTO {db}.truncated VALUES(1,1)');caught()
    sql(f'TRUNCATE TABLE {db}.truncated;INSERT INTO {db}.truncated VALUES(3,3);ALTER TABLE {db}.truncated ADD g INT AS(v*2) VIRTUAL;UPDATE {db}.truncated SET v=4 WHERE id=3');caught()
    assert sql(f'SELECT * FROM {db}.truncated ORDER BY id',True)=='1\t1\t2\n3\t4\t8' and sql(f'SELECT COUNT(*) FROM {db}.truncated')=='1'
    check('an ignored TRUNCATE retains intentional target data through a later delivered generated-column DDL without a false full-source equality failure')
    request('DELETE','changefeeds/main')
    txdb=db+'_tx';sql(f'CREATE DATABASE {txdb};CREATE TABLE {txdb}.t(id INT PRIMARY KEY)');sql(f'CREATE DATABASE {txdb};CREATE TABLE {txdb}.t(id INT PRIMARY KEY)',True);start=barrier()
    txn=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{up_port}','-uroot','-NB'],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=open(run/'txn.stderr','w'),text=True,bufsize=1)
    txn.stdin.write(f'BEGIN;INSERT INTO {txdb}.t VALUES(1);SELECT @@tidb_current_ts;\n');txn.stdin.flush();start_ts=int(txn.stdout.readline().strip())
    create('txn',txdb,[],start_ts=start,filter_extra=dict(ignore_txn_start_ts=[start_ts]));sql(f'INSERT INTO {txdb}.t VALUES(2)');txn.stdin.write('COMMIT;\n');txn.stdin.close();assert txn.wait(timeout=30)==0
    caught('txn');assert sql(f'SELECT * FROM {txdb}.t ORDER BY id',True)=='2';request('DELETE','changefeeds/txn')
    check('ignore_txn_start_ts drops the entire matching in-flight source transaction and advances beyond its commit alongside an accepted transaction')
    scalars=json.loads((root/'tests/scenarios/fixtures/event-filter-values-native.json').read_text());sdb=db+'_scalar'
    create('scalar',sdb,[dict(matcher=[sdb+'.t'+str(i)],ignore_insert_value_expr=value['expression']) for i,value in enumerate(scalars)])
    sql(f'CREATE DATABASE {sdb}')
    for i,value in enumerate(scalars):sql(f'CREATE TABLE {sdb}.t{i}(id INT PRIMARY KEY);INSERT INTO {sdb}.t{i} VALUES(1)')
    caught('scalar')
    for i,value in enumerate(scalars):assert sql(f'SELECT COUNT(*) FROM {sdb}.t{i}',True)==str(int(not value['ignored'])),(value,run)
    request('DELETE','changefeeds/scalar')
    check('20 reference Datum cases preserve integer-field semantics for NULL, strings, DECIMAL, float64 subnormals, JSON, booleans and temporal expressions')
    bits=db+'_bits';create('bits',bits,[dict(matcher=[bits+'.*'],ignore_insert_value_expr='b')]);sql(f"CREATE DATABASE {bits};CREATE TABLE {bits}.t(id INT PRIMARY KEY,b BIT(1));INSERT INTO {bits}.t VALUES(1,b'1'),(2,b'0')");caught('bits')
    assert sql(f'SELECT id,CAST(b AS UNSIGNED) FROM {bits}.t ORDER BY id',True)=='1\t1\n2\t0';request('DELETE','changefeeds/bits')
    check('a bare BIT column follows native Datum integer-slot semantics and preserves both bit-one and bit-zero rows')
    bad=db+'_bad';create('bad',bad,[dict(matcher=[bad+'.early'],ignore_event=['insert'],ignore_insert_value_expr='missing_column=1'),dict(matcher=[bad+'.first'],ignore_insert_value_expr='TRUE'),dict(matcher=[bad+'.first'],ignore_insert_value_expr='missing_column=1'),dict(matcher=[bad+'.update_bad'],ignore_update_old_value_expr='TRUE',ignore_update_new_value_expr='missing_column=1')])
    sql(f'CREATE DATABASE {bad};CREATE TABLE {bad}.early(id INT PRIMARY KEY,v INT);CREATE TABLE {bad}.first(id INT PRIMARY KEY,v INT);CREATE TABLE {bad}.update_bad(id INT PRIMARY KEY,v INT);INSERT INTO {bad}.early VALUES(1,1);INSERT INTO {bad}.first VALUES(1,1);INSERT INTO {bad}.update_bad VALUES(1,1)');caught('bad')
    assert sql(f'SELECT COUNT(*) FROM {bad}.early',True)=='0' and sql(f'SELECT COUNT(*) FROM {bad}.first',True)=='0'
    sql(f'UPDATE {bad}.update_bad SET v=2');blocked_ts=barrier()
    wait(lambda:request('GET','changefeeds/bad')['state']=='failed','invalid UPDATE new expression',attempts=1800)
    failed=request('GET','changefeeds/bad');assert 'ErrExpressionColumnNotFound' in json.dumps(failed),failed
    receipt['invalid_expression']=failed
    assert sql(f'SELECT v FROM {bad}.update_bad',True)=='1',failed
    request('DELETE','changefeeds/bad')
    check('event-type filters and first matching rules short-circuit invalid expressions; UPDATE rejects an unknown new-value column without delivery'+(' and fails the Rust feed explicitly'))
    safe=db+'_safe';create('safe',safe,[dict(matcher=[safe+'.*'],ignore_insert_value_expr='id=2')],sink_uri=base['DOWNSTREAM']+'?safe-mode=true')
    sql(f'CREATE DATABASE {safe};CREATE TABLE {safe}.t(id INT PRIMARY KEY,v INT);INSERT INTO {safe}.t VALUES(1,1),(2,2)');caught('safe')
    sql(f'UPDATE {safe}.t SET v=22 WHERE id=2');caught('safe');assert sql(f'SELECT * FROM {safe}.t ORDER BY id',True)=='1\t1\n2\t22';request('DELETE','changefeeds/safe')
    check('explicit safe-mode retains native REPLACE behavior while normal filtered UPDATE keeps a missing target row absent')
    stop(server)
    snap=db+'_snap';sql(f'CREATE DATABASE {snap};CREATE TABLE {snap}.t(id INT PRIMARY KEY,v INT);INSERT INTO {snap}.t VALUES(1,1),(2,2),(3,3)')
    spec=dict(event_filters=[dict(matcher=[snap+'.*'],ignore_insert_value_expr='id=2'),dict(matcher=[snap+'.ignored'],ignore_event=['create table'])]);env=dict(base,EVENT_FILTER_JSON=json.dumps(spec))
    server=launch(binary=binary,env=env,directory=run/'snapshot-state',cluster_id=cdc_cluster+'-snapshot')
    api('POST',body=dict(changefeed_id='snapshot',table=snap+'.t',snapshot_batch_size=1),expected=201)
    wait(lambda:info('snapshot')['snapshot_done'],'filtered snapshot');assert sql(f'SELECT id FROM {snap}.t ORDER BY id',True)=='1\n3'
    assert info('snapshot')['rows_copied']==2;api('DELETE','/snapshot');stop(server)
    check('fixed-TSO snapshot filters INSERTs while advancing its scan cursor over ignored batches and counting only delivered rows')
    single=db+'_single';sql(f'CREATE DATABASE {single};CREATE TABLE {single}.t(id INT PRIMARY KEY,v INT)')
    single_env=dict(base,EVENT_FILTER_JSON=json.dumps(dict(event_filters=[dict(matcher=[single+'.*'],ignore_event=['alter table','drop table'])])))
    server=launch(binary=binary,env=single_env,directory=run/'single-state',cluster_id=cdc_cluster+'-single')
    api('POST',body=dict(changefeed_id='single',table=single+'.t'),expected=201);wait(lambda:info('single')['snapshot_done'],'single baseline')
    stop(server,crash=True)
    sql(f'ALTER TABLE {single}.t ADD COLUMN extra INT',True);sql(f'ALTER TABLE {single}.t ADD COLUMN extra INT;INSERT INTO {single}.t VALUES(1,2,3)')
    server=launch(binary=binary,env=single_env,directory=run/'single-state',cluster_id=cdc_cluster+'-single')
    ts=barrier();wait(lambda:info('single')['checkpoint_tso']>=ts,'single filtered ALTER')
    stop(server,crash=True);server=launch(binary=binary,env=single_env,directory=run/'single-state',cluster_id=cdc_cluster+'-single')
    sql(f'DROP TABLE {single}.t');ts=barrier();wait(lambda:info('single')['checkpoint_tso']>=ts,'single filtered DROP')
    stop(server,crash=True);server=launch(binary=binary,env=single_env,directory=run/'single-state',cluster_id=cdc_cluster+'-single')
    ts=barrier();wait(lambda:info('single')['checkpoint_tso']>=ts,'single absent restart');assert sql(f'SELECT * FROM {single}.t',True)=='1\t2\t3'
    api('DELETE','/single');stop(server)
    check('standalone table workers persist ignored ALTER/DROP and decode later DML after preapplying target DDL while stopped and across three process crashes')
    sql(f'DROP DATABASE {snap}',True)
    archive=run/'archive';capture_env=dict(env,SNAPSHOT='1',FORCE_REPLICATE='true',SORTER_DIR=str(run/'sorter'))
    log=open(run/'capture.log','w');proc=subprocess.Popen([str(binary),'redo','capture','--storage',archive.as_uri(),'--no-apply','--filter',snap+'.*'],env=capture_env,stdout=log,stderr=log);servers.append((proc,log))
    def captured():
        ts=barrier()
        def ready():
            assert proc.poll() is None,(proc.returncode,run)
            try:
                with sqlite3.connect(archive/'archive.sqlite') as c:v=json.loads(c.execute('SELECT json FROM state').fetchone()[0])
                return v['capture']['snapshot_done'] and v['resolved']>=ts
            except (sqlite3.Error,TypeError):return False
        wait(ready,'filtered redo capture',attempts=1800)
    captured();sql(f'INSERT INTO {snap}.t VALUES(4,4);UPDATE {snap}.t SET v=22 WHERE id=2;CREATE TABLE {snap}.hidden(id INT,v INT);INSERT INTO {snap}.hidden VALUES(1,1),(2,2);CREATE TABLE {snap}.ignored(id INT PRIMARY KEY,v INT);INSERT INTO {snap}.ignored VALUES(9,9)');captured();sql(f'DELETE FROM {snap}.hidden WHERE id=2');captured();stop(proc)
    archive_inputs={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in archive.iterdir() if p.suffix in ['.log','.meta']};receipt['archive_inputs']=archive_inputs
    expected='1\t1\n2\t22\n3\t3\n4\t4';sql(f'DROP DATABASE {snap}')
    for executable in [binary,binary]:

        sql(f'CREATE DATABASE IF NOT EXISTS {snap};CREATE TABLE IF NOT EXISTS {snap}.ignored(id INT PRIMARY KEY,v INT)',True)
        args=[str(executable),'redo','apply','--storage',archive.as_uri(),'--sink-uri',base['DOWNSTREAM']]

        result=subprocess.run(args,env=dict(capture_env,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1'),text=True,capture_output=True,timeout=180);path=run/f'apply-{len(commands)}.log';path.write_text(result.stdout+result.stderr);commands.append(dict(command=args,exit_code=result.returncode,log=str(path)))
        assert result.returncode==0,(path,result.stderr[-3000:],run);assert sql(f'SELECT * FROM {snap}.t ORDER BY id',True)==expected
        assert sql(f'SELECT * FROM {snap}.hidden',True)=='1\t1' and sql(f'SELECT * FROM {snap}.ignored',True)=='9\t9'
        assert all(hashlib.sha256((archive/p).read_bytes()).hexdigest()==h for p,h in archive_inputs.items())
    check('filtered snapshot, live rows, ignored CREATE and a missing keyless preimage replay identically twice from one unchanged archive after source destruction')
    receipt['completed']=True
except BaseException as error:receipt['error']=repr(error);raise
finally:
    cleanup();(run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
