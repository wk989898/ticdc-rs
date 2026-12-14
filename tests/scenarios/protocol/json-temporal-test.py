#!/usr/bin/env python3
"""Typed JSON temporal projection through CDC, snapshots, DDL proofs and native redo."""
import shared_sql_target as target
target.start()
from control_test import *
import hashlib
import sqlite3

binary=Path(os.environ.get('JSON_TEMPORAL_BINARY',root/'target/debug/ticdc-rs')).resolve()
base.update(TZ='UTC')
db='json_temporal_'+re.sub('[^A-Za-z0-9]','_',run.name)
checks=[];events=[];commands=[];observations=[]
receipt=dict(completed=False,checks=checks,events=events,commands=commands,observations=observations,
    implementation='rust',target_backend=label,binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest())

def check(text):checks.append(text);print('PASS:',label,'JSON temporal',text,flush=True)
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
    wait(ready,'JSON temporal source barrier',attempts=1800)
def launch_server():
    config=run/'server.toml';config.write_text('tz="UTC"\n');log=open(run/f'server-{len(servers)}.log','w')
    args=[str(binary),'server','--addr',f'127.0.0.1:{port}','--pd',base['PD'],'--cluster-id',cdc_cluster,'--data-dir',str(run/'state'),'--config',str(config)]
    proc=subprocess.Popen(args,env=base,stdout=log,stderr=log);servers.append((proc,log))
    def ready():
        assert proc.poll() is None,(proc.returncode,run)
        try:request('GET','status');request('GET','changefeeds');return True
        except (OSError,AssertionError):return False
    wait(ready,'JSON temporal server',attempts=1200);return proc
def rows(table,downstream=False):
    result=[]
    for line in sql(f'SELECT id,n,doc IS NULL,CAST(doc AS CHAR) FROM {table} ORDER BY id,n',downstream).splitlines():
        id,n,is_null,value=line.split('\t',3)
        result.append([int(id),int(n),bool(int(is_null)),None if is_null=='1' else json.loads(value)])
    return result

def same(table):
    left,right=rows(table),rows(table,True);assert left==right,(table,left,right,run);return right

def command(exe,*args,error=None):
    env=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')
    result=subprocess.run([str(exe),*args],env=env,text=True,capture_output=True,timeout=180)
    path=run/f'command-{len(commands)}.log';path.write_text(result.stdout+result.stderr)
    commands.append(dict(binary=str(exe),args=args,exit_code=result.returncode,log=str(path),expected_error=error))
    if error:assert result.returncode!=0 and error in result.stdout+result.stderr,(path,result.returncode,run)
    else:assert result.returncode==0,(path,result.stderr[-4000:],run)

doc="""JSON_OBJECT('date',CAST('2001-02-03' AS DATE),
 'datetime',CAST('2001-02-03 04:05:06.123' AS DATETIME(3)),
 'time',CAST('-838:59:59' AS TIME(6)),
 'zero',CAST('0000-00-00' AS DATE),'num',1e0,'uint',18446744073709551615,
 'plain','2001-02-03','nested',JSON_ARRAY(CAST('00:00:00.000001' AS TIME(6)),NULL,TRUE))"""
temporal=[('dates','DATE','2001-02-03'),('datetimes','DATETIME(3)','2001-02-03 04:05:06.123'),('times','TIME','12:34:56')]
stored_expression="JSON_OBJECT('v',CAST('2001-02-03' AS DATE),'dt',CAST('2001-02-03 04:05:06.123456' AS DATETIME(6)),'t',CAST('00:00:00.000001' AS TIME(6)),'s',CAST(n AS CHAR))"
ordinary=['primary_rows','partitioned']+(['duplicates'])
tables=ordinary+([v[0] for v in temporal] if is_mysql else [])
query_sql=sql
def sql(query,downstream=False):
    # Exercise zero dates deliberately, in the same SQL session as each read
    # or write. Keep production connection defaults independent of this fixture.
    return query_sql("SET SESSION sql_mode='';"+query,downstream)

def kinds(table,downstream=False):
    return sql(f"SELECT JSON_TYPE(JSON_EXTRACT(doc,'$.date')),JSON_TYPE(JSON_EXTRACT(doc,'$.datetime')),JSON_TYPE(JSON_EXTRACT(doc,'$.time')),JSON_TYPE(JSON_EXTRACT(doc,'$.num')),JSON_TYPE(JSON_EXTRACT(doc,'$.uint')) FROM {table} WHERE id=1 LIMIT 1",downstream)

def capture_meta(archive):
    with sqlite3.connect(archive/'archive.sqlite') as c:return json.loads(c.execute('SELECT json FROM state').fetchone()[0])

try:
    print('JSON temporal artifacts:',run,flush=True)
    server=launch_server()
    body=dict(changefeed_id='main',sink_uri=base['DOWNSTREAM']+'?time-zone=UTC',start_ts=barrier(),
        replica_config=dict(force_replicate=True,filter=dict(rules=[db+'.*'])))
    def create():
        try:events.append(request('POST','changefeeds',body));return True
        except AssertionError as error:
            if any(s in str(error) for s in ['coordinator is not fully initialized','ErrMetaListDatabases']):return False
            raise
    wait(create,'native JSON temporal create',attempts=1200)
    sql(f'CREATE DATABASE {db} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
    for name in ordinary:
        primary_key='PRIMARY KEY(id,n)' if name=='partitioned' else 'PRIMARY KEY(id)' if name=='primary_rows' else ''
        partition=' PARTITION BY RANGE(n)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE)' if name=='partitioned' else ''
        # TiDB supports STORED columns at CREATE, not ADD COLUMN. Keep the
        # stored expression in the baseline and exercise its proofs with DDL.
        stored=',constant_date JSON AS('+stored_expression+') STORED'
        sql(f'CREATE TABLE {db}.{name}(id INT,n INT,doc JSON'+stored+(','+primary_key if primary_key else '')+')'+partition)
        sql(f'INSERT INTO {db}.{name}(id,n,doc) VALUES(1,1,{doc}),(2,11,NULL),(3,1,\'null\')')
        for id,(_,tp,text) in enumerate(temporal,5):
            sql(f"INSERT INTO {db}.{name}(id,n,doc) VALUES({id},1,JSON_EXTRACT(JSON_ARRAY(CAST('{text}' AS {tp})),'$[0]'))")
        if name=='duplicates':sql(f'INSERT INTO {db}.{name}(id,n,doc) VALUES(1,1,{doc})')
    if is_mysql:
        for name,tp,text in temporal:
            sql(f"CREATE TABLE {db}.{name}(id INT PRIMARY KEY,n INT,doc JSON,KEY mv(n,(CAST(JSON_EXTRACT(doc,'$.items[*]') AS {tp} ARRAY))))")
            sql(f"INSERT INTO {db}.{name} VALUES(1,1,JSON_OBJECT('items',JSON_ARRAY(CAST('{text}' AS {tp})))),(2,1,JSON_OBJECT('items',JSON_ARRAY()))")
    caught();receipt['initial_rows']={name:same(db+'.'+name) for name in tables}
    receipt['scalar_types']=dict(source=kinds(db+'.primary_rows'),target=kinds(db+'.primary_rows',True))
    expected_target='STRING\tSTRING\tSTRING\t'+('DOUBLE')+'\tUNSIGNED INTEGER'
    assert receipt['scalar_types']==dict(source='DATE\tDATETIME\tTIME\tDOUBLE\tUNSIGNED INTEGER',target=expected_target)
    assert sql(f'SELECT JSON_TYPE(doc) FROM {db}.primary_rows WHERE id BETWEEN 5 AND 7 ORDER BY id')=='DATE\nDATETIME\nTIME'
    assert sql(f'SELECT JSON_TYPE(doc) FROM {db}.primary_rows WHERE id BETWEEN 5 AND 7 ORDER BY id',True)=='STRING\nSTRING\nSTRING'
    receipt['numeric_type_scope']='Native Go text serialization normalizes integral DOUBLE to INTEGER; Rust retains the source DOUBLE. Values and temporal strings match; exact numeric tag parity is not claimed.'
    check('native CDC projects nested DATE/DATETIME/TIME to strings and distinguishes SQL NULL from JSON null; actual numeric kinds are recorded')
    if is_mysql:
        for name,_,_ in temporal:
            assert sql(f"SELECT JSON_TYPE(JSON_EXTRACT(doc,'$.items[0]')) FROM {db}.{name} WHERE id=1",True)=='STRING'
        check('nonempty typed temporal ARRAY values are accepted by real MySQL indexes after native string projection')
    for name in ordinary:
        sql(f"UPDATE {db}.{name} SET doc=JSON_SET(doc,'$.date',CAST('2000-02-29' AS DATE)) WHERE id=1;DELETE FROM {db}.{name} WHERE id=2")
    caught();stop(server,crash=True);server=launch_server()
    for name in ordinary:sql(f'INSERT INTO {db}.{name}(id,n,doc) VALUES(4,12,{doc})')
    caught();receipt['restart_rows']={name:same(db+'.'+name) for name in tables}
    check('typed temporal updates and deletes survive a real server crash and restart for keyed rows; Rust additionally checks keyless duplicates')
    request('DELETE','changefeeds/main')

    # TiDB rejects JSON strings in temporal ARRAY indexes. Verify the actual
    # sink error instead of claiming successful replication on this engine.
    if not is_mysql:
        sql(f'CREATE DATABASE {db}_boundary');sql(f'CREATE DATABASE {db}_boundary',True)
        for name,tp,text in temporal:
            body.update(changefeed_id=name,start_ts=barrier(),replica_config=dict(filter=dict(rules=[db+'_boundary.'+name])))
            request('POST','changefeeds',body)
            table=db+'_boundary.'+name
            sql(f"CREATE TABLE {table}(id INT PRIMARY KEY,n INT,doc JSON,KEY mv(n,(CAST(JSON_EXTRACT(doc,'$.items[*]') AS {tp} ARRAY))));INSERT INTO {table} VALUES(1,1,JSON_OBJECT('items',JSON_ARRAY(CAST('{text}' AS {tp}))))")
            ts=barrier();matches=[]
            def rejected():
                lines='\n'.join(Path(l.name).read_text(errors='replace') for p,l in servers)
                matches[:]=[line for line in lines.splitlines() if ('3903' in line or 'Invalid JSON value for CAST' in line)
                    and (':'+name+' ' in line)]
                value=request('GET','changefeeds/'+name)
                assert value.get('checkpoint_ts',value.get('checkpoint_tso',0))<ts,(value,run)
                return bool(matches)
            wait(rejected,'TiDB temporal ARRAY rejection',attempts=1800)
            state=request('GET','changefeeds/'+name);assert sql('SELECT COUNT(*) FROM '+table,True)=='0'
            observations.append(dict(table=name,state=state,error_lines=matches,source_rows=rows(table)))
            request('DELETE','changefeeds/'+name)
        check('TiDB rejects the projected temporal ARRAY strings with actual sink errors and no delivered row or acknowledged source barrier')

    sql('DROP DATABASE '+db,True)
    for name in ordinary:
        api('POST',body=dict(changefeed_id=name,table=db+'.'+name,snapshot=True,replica_config=dict(force_replicate=True)),expected=201)
        caught(name,True);same(db+'.'+name)
        sql(f'ALTER TABLE {db}.{name} ADD g INT AS(JSON_LENGTH(doc)) VIRTUAL')
        caught(name,True);same(db+'.'+name)
        assert sql(f"SELECT JSON_TYPE(JSON_EXTRACT(constant_date,'$.v')) FROM {db}.{name} WHERE id=1 LIMIT 1",True)=='DATE'
        sql(f'INSERT INTO {db}.{name}(id,n,doc) VALUES(9,2,{doc})')
        caught(name,True);same(db+'.'+name)
        api('DELETE','/'+name)
    check('full snapshots and DDL row proofs validate temporal projection for primary, duplicate keyless and partitioned tables')
    table=db+'.primary_rows'
    api('POST',body=dict(changefeed_id='drift',table=table,snapshot=False),expected=201);caught('drift',True)
    api('POST','/drift/pause')
    sql(f"UPDATE {table} SET doc=JSON_SET(doc,'$.num',2) WHERE id=1;UPDATE {table} SET doc=JSON_SET(doc,'$.num',CAST('1' AS JSON)) WHERE id=1",True)
    assert sql(f"SELECT JSON_TYPE(JSON_EXTRACT(doc,'$.num')) FROM {table} WHERE id=1",True)=='INTEGER'
    sql(f'ALTER TABLE {table} ADD g2 INT AS(JSON_LENGTH(doc)+1) VIRTUAL')
    api('POST','/drift/resume');wait(lambda:info('drift')['state']=='failed','JSON numeric type drift',attempts=1800)
    pending=int(sql(f"SELECT ts FROM tidb_cdc.pending_ddl WHERE feed='{key('drift')}'",True));assert info('drift')['checkpoint_tso']==pending-1
    receipt['drift']=dict(pending_ts=pending,state=info('drift'))
    check('equal-valued INTEGER replacing ordinary DOUBLE still fails DDL proof and retains its intent and checkpoint at T-1')
    sql(f"UPDATE {table} SET doc=JSON_SET(doc,'$.num',2) WHERE id=1;UPDATE {table} SET doc=JSON_SET(doc,'$.num',1e0) WHERE id=1",True)
    assert sql(f"SELECT JSON_TYPE(JSON_EXTRACT(doc,'$.num')) FROM {table} WHERE id=1",True)=='DOUBLE'
    api('POST','/drift/resume');caught('drift',True);same(table)
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed='{key('drift')}'",True)=='0'
    check('repairing the numeric type reuses the existing committed schema and clears the retained DDL intent')
    api('POST','/drift/pause')
    sql(f"UPDATE {table} SET doc=JSON_SET(doc,'$.date',CAST('2001-02-03' AS DATE)) WHERE id=1;UPDATE {table} SET doc=JSON_SET(doc,'$.date',CAST('2000-02-29' AS DATE)) WHERE id=1",True)
    assert sql(f"SELECT JSON_TYPE(JSON_EXTRACT(doc,'$.date')) FROM {table} WHERE id=1",True)=='DATE'
    sql(f'ALTER TABLE {table} ADD g4 INT AS(JSON_LENGTH(doc)+4) VIRTUAL')
    api('POST','/drift/resume');wait(lambda:info('drift')['state']=='failed','target temporal type drift',attempts=1800)
    pending=int(sql(f"SELECT ts FROM tidb_cdc.pending_ddl WHERE feed='{key('drift')}'",True));assert info('drift')['checkpoint_tso']==pending-1
    assert sql(f"SELECT JSON_TYPE(JSON_EXTRACT(doc,'$.date')) FROM {table} WHERE id=1",True)=='DATE'
    receipt['temporal_type_drift']=dict(pending_ts=pending,state=info('drift'))
    sql(f"UPDATE {table} SET doc=JSON_SET(doc,'$.date','2001-02-03') WHERE id=1;UPDATE {table} SET doc=JSON_SET(doc,'$.date','2000-02-29') WHERE id=1",True)
    assert sql(f"SELECT JSON_TYPE(JSON_EXTRACT(doc,'$.date')) FROM {table} WHERE id=1",True)=='STRING'
    api('POST','/drift/resume');caught('drift',True);same(table);api('DELETE','/drift')
    check('a target DATE with identical text is rejected where a delivered STRING is required; repair preserves typed generated dates')
    stop(server)
    archive=run/'archive';env=dict(base,SNAPSHOT='1',SNAPSHOT_BATCH_SIZE='2',SORTER_DIR=str(run/'sorter'))
    log=open(run/'capture.log','w');proc=subprocess.Popen([str(binary),'redo','capture','--storage',archive.as_uri(),'--no-apply','--filter',db+'.*','--force-replicate','true'],env=env,stdout=log,stderr=log);servers.append((proc,log))
    def captured():
        ts=barrier()
        def ready():
            assert proc.poll() is None,(proc.returncode,run)
            try:m=capture_meta(archive);return m['capture']['snapshot_done'] and m['resolved']>=ts
            except (sqlite3.Error,TypeError):return False
        wait(ready,'temporal redo frontier',attempts=1800)
    captured();baseline=capture_meta(archive)['capture']['baseline']
    for name in ordinary:sql(f'ALTER TABLE {db}.{name} ADD g3 INT AS(JSON_LENGTH(doc)+2) VIRTUAL')
    captured();stop(proc)
    inputs={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in archive.iterdir() if p.suffix in ['.log','.meta']};receipt['archive_inputs']=inputs
    sql('DROP DATABASE '+db,True)
    command(binary,'redo','apply','--storage',archive.as_uri(),'--sink-uri',env['DOWNSTREAM'],'--until-ts',str(baseline))
    # Preserve total rows and JSON values while changing a duplicate's
    # numeric kind; the captured source typed multiset must reject this.
    sql(f"UPDATE {db}.duplicates SET doc=JSON_SET(doc,'$.num',2) WHERE id=1 LIMIT 1;UPDATE {db}.duplicates SET doc=JSON_SET(doc,'$.num',CAST('1' AS JSON)) WHERE id=1 AND JSON_EXTRACT(doc,'$.num')=2 LIMIT 1",True)
    assert sql(f"SELECT COUNT(*) FROM {db}.duplicates WHERE id=1 AND JSON_TYPE(JSON_EXTRACT(doc,'$.num'))='INTEGER'",True)=='1'
    offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')
    result=subprocess.run([str(binary),'redo','apply','--storage',archive.as_uri(),'--sink-uri',env['DOWNSTREAM']],env=offline,text=True,capture_output=True,timeout=180)
    (run/'redo-drift.log').write_text(result.stdout+result.stderr);assert result.returncode!=0 and 'DDL derived-value' in result.stderr,(result.stderr,run)
    meta=capture_meta(archive);assert sql(f"SELECT COUNT(*) FROM tidb_cdc.redo_pending WHERE id='{meta['id']}'",True)=='1'
    check('source-independent redo rejects a changed duplicate numeric kind while using the captured temporal projection and multiset counts')
    sql(f"UPDATE {db}.duplicates SET doc=JSON_SET(doc,'$.num',2) WHERE id=1;UPDATE {db}.duplicates SET doc=JSON_SET(doc,'$.num',1e0) WHERE id=1",True)
    command(binary,'redo','apply','--storage',archive.as_uri(),'--sink-uri',env['DOWNSTREAM'])
    receipt['rust_redo_rows']={name:same(db+'.'+name) for name in tables};assert kinds(db+'.primary_rows',True)==receipt['scalar_types']['target']
    command(binary,'redo','apply','--storage',archive.as_uri(),'--sink-uri',env['DOWNSTREAM'])
    assert receipt['rust_redo_rows']=={name:same(db+'.'+name) for name in tables}
    check('repair and two offline Rust replays restore projected temporal JSON and acknowledge complete DDL proofs idempotently')
    if not is_mysql:
        # Reuse this owned TiKV cluster as a separate SQL sink only after
        # destroying the original source database. No source remains for
        # either replay or typed DDL proofs to consult.
        sql('DROP DATABASE '+db)
        command(binary,'redo','apply','--storage',archive.as_uri(),'--sink-uri',base['UPSTREAM']+'?time-zone=UTC')
        receipt['tikv_redo_rows']={name:rows(db+'.'+name) for name in tables}
        assert receipt['tikv_redo_rows']==receipt['rust_redo_rows']
        assert kinds(db+'.primary_rows')==receipt['scalar_types']['target']
        for name in ordinary:
            assert sql(f"SELECT JSON_TYPE(JSON_EXTRACT(constant_date,'$.v')),JSON_TYPE(JSON_EXTRACT(constant_date,'$.dt')),JSON_TYPE(JSON_EXTRACT(constant_date,'$.t')) FROM {db}.{name} WHERE id=1 LIMIT 1")=='DATE\tDATETIME\tTIME'
        assert all(hashlib.sha256((archive/name).read_bytes()).hexdigest()==h for name,h in inputs.items())
        check('after destroying the source, offline replay to actual TiKV validates STORED temporal JSON with indexed primary batches and duplicate/partition multiset proofs')
    receipt['completed']=True
finally:
    cleanup();target.stop()
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==receipt['binary_sha256'],owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)

