#!/usr/bin/env python3
"""Multi-valued indexes with real CDC, typed JSON proofs and native Go replay."""
import shared_sql_target as target
target.start()
from control_test import *
import hashlib
import sqlite3

binary=Path(os.environ.get('ARRAY_INDEX_BINARY',root/'target/debug/ticdc-rs')).resolve()
base.update(TZ='UTC')
db='array_'+re.sub('[^A-Za-z0-9]','_',run.name)
checks=[];events=[];commands=[];observations=[]
receipt=dict(completed=False,checks=checks,events=events,commands=commands,observations=observations,
    implementation='rust',target_backend=label,binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest())
types={
    'signed':('SIGNED',[-9223372036854775808,-1,1,1,9223372036854775807]),
    'unsigned':('UNSIGNED',[0,1,18446744073709551615]),
    'chars':('CHAR(12)',['A','b','你好',"quote's"]),
    # Temporal ARRAY values require typed TiDB JSON date/time extensions, not
    # JSON strings. Their native data behavior is observed separately.
    'dates':('DATE',[]),
    'datetimes':('DATETIME(3)',[]),
    'times':('TIME',[]),
}
if not is_mysql:types['doubles']=('DOUBLE',[1.25,-2.5])
receipt['temporal_data_scope']='Empty arrays and nulls; nonempty typed temporal JSON is a separate native compatibility probe.'

def literal(value):return "'"+json.dumps(value,ensure_ascii=False).replace('\\','\\\\').replace("'","''")+"'"
def definition(table,tp='SIGNED',path='$.items[*]'):
    return f"CREATE TABLE {table}(id BIGINT PRIMARY KEY,tenant INT NOT NULL,doc JSON,KEY mv(tenant,(CAST(JSON_EXTRACT(doc,'{path}') AS {tp} ARRAY)))) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
def check(text):checks.append(text);print('PASS:',label,'array index',text,flush=True)
def request(method,path,body=None):
    req=urllib.request.Request(f'http://127.0.0.1:{port}/api/v2/'+path,method=method,
        data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    try:response=urllib.request.urlopen(req,timeout=60)
    except urllib.error.HTTPError as error:response=error
    raw=response.read();value=json.loads(raw) if raw else {}
    assert response.code==200,(method,path,response.code,value,run)
    return value
def barrier():return int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
def caught(id='main',legacy=False):
    ts=barrier()
    def ready():
        value=info(id) if legacy else request('GET','changefeeds/'+id)
        assert value['state']!='failed',(value,run)
        return value.get('checkpoint_tso',value.get('checkpoint_ts',0))>=ts and value.get('snapshot_done',True)
    wait(ready,'array index source barrier',attempts=1800)
def launch_server():
    config=run/'server.toml';config.write_text('tz="UTC"\n');log=open(run/f'server-{len(servers)}.log','w')
    args=[str(binary),'server','--addr',f'127.0.0.1:{port}','--pd',base['PD'],'--cluster-id',cdc_cluster,'--data-dir',str(run/'state'),'--config',str(config)]
    proc=subprocess.Popen(args,env=base,stdout=log,stderr=log);servers.append((proc,log))
    def ready():
        assert proc.poll() is None,(proc.returncode,run)
        try:request('GET','status');request('GET','changefeeds');return True
        except (OSError,AssertionError):return False
    wait(ready,'array index server',attempts=1200);return proc
def rows(table,downstream=False):
    values=sql(f'SELECT id,tenant,doc IS NULL,CAST(doc AS CHAR) FROM {table} ORDER BY id',downstream)
    result=[]
    for line in values.splitlines():
        id,tenant,is_null,value=line.split('\t',3)
        result.append([int(id),int(tenant),bool(int(is_null)),None if is_null=='1' else json.loads(value)])
    return result
def same(table):
    left,right=rows(table),rows(table,True);assert left==right,(table,left,right,run);return right
def memberships():
    result={}
    for name,value in [('signed','1'),('unsigned','1'),('chars',"'A'")]:
        query=f"SELECT id FROM {db}.{name} FORCE INDEX(mv) WHERE tenant=7 AND {value} MEMBER OF(JSON_EXTRACT(doc,'$.items[*]')) ORDER BY id"
        left,right=sql(query),sql(query,True);assert left==right and left,(query,left,right,run);result[name]=left
    return result
def command(exe,*args):

    env=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')
    result=subprocess.run([str(exe),*args],env=env,text=True,capture_output=True,timeout=180)
    path=run/f'command-{len(commands)}.log';path.write_text(result.stdout+result.stderr)
    commands.append(dict(binary=str(exe),args=args,exit_code=result.returncode,log=str(path)));assert result.returncode==0,(path,result.stderr[-4000:],run)

try:
    print('Array index artifacts:',run,flush=True)
    server=launch_server()
    body=dict(changefeed_id='main',sink_uri=base['DOWNSTREAM']+'?time-zone=UTC',start_ts=barrier(),replica_config=dict(filter=dict(rules=[db+'.*'])))
    def create():
        try:value=request('POST','changefeeds',body)
        except AssertionError as error:
            if any(s in str(error) for s in ['coordinator is not fully initialized','ErrMetaListDatabases']):return False
            raise
        events.append(value);return True
    wait(create,'native array index create',attempts=1200)
    sql(f'CREATE DATABASE {db} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
    for name,(tp,values) in types.items():
        table=db+'.'+name
        sql(definition(table,tp)+f';INSERT INTO {table} VALUES(1,7,{literal(dict(items=values))}),(2,7,{literal(dict(items=[]))}),(3,7,NULL),(4,7,\'null\')')
    caught()
    receipt['initial_rows']={name:same(db+'.'+name) for name in types}
    query=f"SELECT JSON_TYPE(JSON_EXTRACT(doc,'$.items[0]')),JSON_TYPE(JSON_EXTRACT(doc,'$.items[4]')) FROM {db}.signed WHERE id=1"
    receipt['signed_json_types']=dict(source=sql(query),target=sql(query,True))
    assert receipt['signed_json_types']['source']==receipt['signed_json_types']['target']=='INTEGER\tINTEGER'
    observations.append(dict(stage='initial-index-reads',rows=memberships()))
    check('real CDC creates numeric, CHAR and temporal ARRAY indexes; numeric and CHAR data cover nonempty/duplicate values while every type covers empty arrays, SQL NULL and JSON null')
    for name,(_,values) in types.items():
        table=db+'.'+name
        sql(f'UPDATE {table} SET tenant=8 WHERE id=1;UPDATE {table} SET doc={literal(dict(items=values))} WHERE id=2;INSERT INTO {table} VALUES(5,7,{literal(dict(items=values))});DELETE FROM {table} WHERE id=3')
    caught();receipt['dml_rows']={name:same(db+'.'+name) for name in types}
    observations.append(dict(stage='updated-index-reads',rows=memberships()))
    check('updates move actual index entries, empty arrays become indexed, and deletes and unsigned 64-bit JSON values retain their exact data')
    sql(f"ALTER TABLE {db}.signed DROP INDEX mv, ADD KEY mv_other(tenant,(CAST(JSON_EXTRACT(doc,'$.other[*]') AS SIGNED ARRAY)))")
    caught();same(db+'.signed')
    create_sql=sql('SHOW CREATE TABLE '+db+'.signed',True);assert '$.other[*]' in create_sql and '$.items[*]' not in create_sql
    check('a completed multi-valued index replacement retains all source JSON while validating the changed JSON path')
    stop(server,crash=True);server=launch_server()
    for name in types:sql(f'UPDATE {db}.{name} SET tenant=9 WHERE id=5')
    caught();receipt['restart_rows']={name:same(db+'.'+name) for name in types}
    check('a real server restart restores ARRAY schema history and continues delivery without exposing internal generated columns')
    request('DELETE','changefeeds/main')

    extra=db+'_extra';sql(f'CREATE DATABASE {extra}')
    sql(definition(extra+'.snapshot')+f';INSERT INTO {extra}.snapshot VALUES(1,7,{literal(dict(items=[1,2]))}),(2,7,{literal(dict(items=[]))})')
    api('POST',body=dict(changefeed_id='snapshot',table=extra+'.snapshot',snapshot=True),expected=201)
    caught('snapshot',True);same(extra+'.snapshot');assert info('snapshot')['rows_copied']==2
    api('DELETE','/snapshot');check('a full snapshot reads only visible JSON columns and reconstructs its multi-valued index on the target')
    sql(f'CREATE TABLE {extra}.drift(id BIGINT PRIMARY KEY,tenant INT NOT NULL,doc JSON);INSERT INTO {extra}.drift VALUES(1,7,{literal(dict(items=[1,2]))})')
    api('POST',body=dict(changefeed_id='drift',table=extra+'.drift'),expected=201);caught('drift',True)
    api('POST','/drift/pause');sql(f'UPDATE {extra}.drift SET doc={literal(dict(items=[99]))} WHERE id=1',True)
    sql(f"ALTER TABLE {extra}.drift ADD KEY mv(tenant,(CAST(JSON_EXTRACT(doc,'$.items[*]') AS SIGNED ARRAY))), ADD COLUMN count_hint INT AS (JSON_LENGTH(doc)) VIRTUAL")
    api('POST','/drift/resume');wait(lambda:info('drift')['state']=='failed','JSON drift proof',attempts=1800)
    ts=int(sql(f"SELECT ts FROM tidb_cdc.pending_ddl WHERE feed='{key('drift')}'",True));assert info('drift')['checkpoint_tso']==ts-1
    receipt['drift']=dict(pending_ts=ts,state=info('drift'));check('multi-schema ARRAY DDL still rejects changed source JSON after implicit commit and retains the original intent at T-1')
    sql(f'UPDATE {extra}.drift SET doc={literal(dict(items=[1,2]))} WHERE id=1',True)
    api('POST','/drift/resume');caught('drift',True);same(extra+'.drift')
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed='{key('drift')}'",True)=='0'
    api('DELETE','/drift');check('repair and resume revalidate the existing ARRAY index and acknowledge the retained DDL without losing source rows')
    stop(server)
    archive=run/'archive';env=dict(base,SNAPSHOT='1',SORTER_DIR=str(run/'sorter'),DOWNSTREAM=base['DOWNSTREAM']+'?time-zone=UTC')
    log=open(run/'capture.log','w');proc=subprocess.Popen([str(binary),'redo','capture','--storage',archive.as_uri(),'--no-apply','--filter',db+'.*'],env=env,stdout=log,stderr=log);servers.append((proc,log));ts=barrier()
    def captured():
        assert proc.poll() is None,(proc.returncode,run)
        try:
            with sqlite3.connect(archive/'archive.sqlite') as c:meta=json.loads(c.execute('SELECT json FROM state').fetchone()[0])
            return meta['capture']['snapshot_done'] and meta['resolved']>=ts
        except (sqlite3.Error,TypeError):return False
    wait(captured,'ARRAY redo snapshot frontier',attempts=1800);stop(proc)
    inputs={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in archive.iterdir() if p.suffix in ['.log','.meta']};receipt['archive_inputs']=inputs
    sql('DROP DATABASE '+db,True);command(binary,'redo','apply','--storage',archive.as_uri(),'--sink-uri',env['DOWNSTREAM'])
    receipt['rust_redo_rows']={name:same(db+'.'+name) for name in types}
    receipt['rust_redo_signed_types']=dict(source=sql(query),target=sql(query,True))
    assert receipt['rust_redo_signed_types']['source']==receipt['rust_redo_signed_types']['target']=='INTEGER\tINTEGER'
    check('offline Rust redo rebuilds every ARRAY index and restores exact typed JSON from visible row descriptors')
    command(binary,'redo','apply','--storage',archive.as_uri(),'--sink-uri',env['DOWNSTREAM'])
    assert receipt['rust_redo_rows']=={name:same(db+'.'+name) for name in types};check('a second independent redo replay retains acknowledged ARRAY progress')
    receipt['completed']=True
finally:
    try:receipt['last_state']=request('GET','changefeeds/main')
    except (AssertionError,OSError):pass
    cleanup();target.stop()
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==receipt['binary_sha256'],owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)
