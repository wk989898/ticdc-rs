#!/usr/bin/env python3
"""Real TiKV capture -> owned S3 data/index/schema files and SQL checkpoints."""
from control_test import *
from s3_test import Storage,FaultProxy
import base64
import csv
import hashlib
import io
import re
import zlib

store=Storage(os.environ['S3_TEST_ENDPOINT'],os.environ['S3_TEST_BUCKET'],os.environ['AWS_ACCESS_KEY_ID'],os.environ['AWS_SECRET_ACCESS_KEY'])
proxy=FaultProxy(store.endpoint,17004+offset)
stamp=run.name.replace('.','_').replace('-','_');db='storage_'+stamp
uris={};trigger=None
def check(text):print(f'PASS: {label} storage sink {text}',flush=True)
def uri(id,protocol='canal-json',extra=''):
    if id not in uris:
        options='&content-compatible=true' if protocol=='canal-json' else '&include-commit-ts=true&output-old-value=true'
        uris[id]=store.uri('data-sink/'+run.name+'/'+id,proxy.url)+f'&protocol={protocol}&file-size=1024&delivery-timeout-ms=2000'+options+extra
    return uris[id]
def create(id,table=None,protocol='canal-json',extra='',paused=False,rules=None):
    body=dict(changefeed_id=id,sink_uri=uri(id,protocol,extra),pause=paused,snapshot_batch_size=2)
    if rules:body['filter']=dict(rules=rules)
    else:body['table']=table or db+'.a'
    api('POST',body=body,expected=201)
def caught(id):
    ts=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        state=info(id);assert state['state']!='failed',state
        return state['snapshot_done'] and state['checkpoint_tso']>=ts
    wait(ready,id+' storage checkpoint',attempts=1200)
def schemas(id):
    result=[]
    for path in store.objects(uris[id]):
        if not re.search(r'/meta/schema_\d+_\d{10}\.json$',path):continue
        data=store.get(uris[id],path);value=json.loads(data)
        # Independently use Python CRC32 over the checksum fields in wire order.
        payload=dict(Table=value['Table'],Schema=value['Schema'],Version=0,TableColumns=sorted(value['TableColumns'],key=lambda c:c['ColumnName']),TableColumnsTotal=value['TableColumnsTotal'])
        raw=json.dumps(payload,indent=4,ensure_ascii=False,separators=(',',': ')).replace('&','\\u0026').replace('<','\\u003c').replace('>','\\u003e').replace('\u2028','\\u2028').replace('\u2029','\\u2029').encode()
        assert zlib.crc32(raw)==int(path.rsplit('_',1)[1][:-5]),(path,payload)
        local=run/'schemas'/id/path;local.parent.mkdir(parents=True,exist_ok=True);local.write_bytes(data);result.append((path,value,local))
    inspector=os.environ.get('STORAGE_INSPECTOR_BINARY')
    if inspector and result:
        output=subprocess.run([inspector,*[str(v[2]) for v in result]],text=True,capture_output=True,timeout=45)
        (run/f'schema-inspector-{id}.log').write_text(output.stdout+output.stderr)
        assert output.returncode==0,(output.stderr,run)
    return result
def files(id):
    objects=store.objects(uris[id]);published=[]
    for index in sorted(p for p in objects if p.endswith('.index')):
        name=store.get(uris[id],index).decode().strip()
        match=re.fullmatch(r'CDC_([a-f0-9]{32})_(\d+)\.(json|csv)',name);assert match,(index,name)
        sid,last,extension=match.group(1),int(match.group(2)),match.group(3);directory=index.rsplit('/meta/',1)[0]
        assert index.endswith('CDC_'+sid+'.index')
        for number in range(1,last+1):
            path=directory+f'/CDC_{sid}_{number:020d}.{extension}';assert path in objects,path
            published.append((path,store.get(uris[id],path)))
    return published
def rows(id,protocol='canal-json'):
    result=[]
    for path,data in files(id):
        decoded=[json.loads(v) for v in data.split(b'\r\n') if v] if protocol=='canal-json' else list(csv.reader(io.StringIO(data.decode(),newline='')))
        result.extend((path,value) for value in decoded)
    return result

try:
    print(f'Storage sink integration artifacts: {run}',flush=True)
    base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
    server=launch()
    sql(f'''CREATE DATABASE {db}; CREATE TABLE {db}.a(id BIGINT PRIMARY KEY CLUSTERED,n BIGINT DEFAULT 9007199254740993,u BIGINT UNSIGNED DEFAULT 18446744073709551615,d DECIMAL(65,30),f FLOAT DEFAULT 0.1,b BLOB,v VARBINARY(20),txt TEXT,j JSON,tm TIME(6),e ENUM('a','b'),s SET('a','b'),bits BIT(8),g BIGINT AS(n+1) STORED,virt BIGINT AS(n+2) VIRTUAL)''')
    binary=bytes(range(256))
    sql(f"INSERT INTO {db}.a(id,n,u,d,f,b,v,txt,j,tm,e,s,bits) VALUES(1,7,18446744073709551615,12345678901234567890123456789012345.123456789012345678901234567890,0.1,X'{binary.hex()}',X'00FF275C','a,\"b\"\n中文',JSON_OBJECT('double',1e0),'-12:34:56.123456','b','a,b',255),(2,NULL,NULL,NULL,NULL,X'',X'',NULL,NULL,NULL,NULL,NULL,NULL)")
    for protocol,id in [('canal-json','canal'),('csv','csv')]:
        create(id,protocol=protocol);caught(id);ss=schemas(id);rr=rows(id,protocol)
        assert len(rr)==2,(protocol,rr)
        schema=next(v for _,v,_ in ss if v['Table']=='a')
        assert schema['TableColumnsTotal']==15
        assert info(id)['storage']['protocol']==protocol and info(id)['kafka'] is None and info(id)['pulsar'] is None
        remote=json.loads(store.get(uris[id],'metadata'));assert remote['checkpoint-ts']>=int(metadata(id))
        if protocol=='canal-json':
            values=next(v['data'][0] for _,v in rr if v['data'][0]['id']=='1')
            assert values['b'].encode('latin1')==binary and values['v'].encode('latin1')==bytes.fromhex('00ff275c')
            assert values['d']=='12345678901234567890123456789012345.123456789012345678901234567890' and values['u']=='18446744073709551615'
            assert values['g']=='8' and 'virt' not in values and values['tm']=='-12:34:56.123456'
            assert isinstance(json.loads(values['j'])['double'],float)
        else:
            first=next(v for _,v in rr if v[5]=='1')
            assert first[:3]==['I','a',db] and first[4]=='false'
            assert first[7]=='18446744073709551615' and first[8]=='12345678901234567890123456789012345.123456789012345678901234567890'
            assert base64.b64decode(first[10])==binary and base64.b64decode(first[11])==bytes.fromhex('00ff275c')
            assert first[12]=='a,"b"\n中文' and first[14]=='-12:34:56.123456' and first[15:18]==['b','a,b','255']
            assert len(first)==19 and first[-1]=='8'
        check(f'{protocol} snapshot writes canonical schema CRCs, contiguous dispatcher indices, exact binary/numeric/time values and STORED output without virtual data')
    assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}'",True)=='0'
    check('SQL target contains metadata only while both storage protocols publish durable checkpoints')
    sql(f'UPDATE {db}.a SET n=9 WHERE id=1; DELETE FROM {db}.a WHERE id=1; INSERT INTO {db}.a(id,n) VALUES(3,11)')
    for id in ['canal','csv']:caught(id)
    cr=rows('canal');assert any(v['type']=='UPDATE' and v['old'][0]['n']=='7' for _,v in cr)
    rr=rows('csv','csv');assert any(v[0]=='D' and v[4]=='true' and v[6]=='7' for _,v in rr) and any(v[0]=='I' and v[4]=='true' and v[6]=='9' for _,v in rr)
    for id in ['canal','csv']:api('POST','/'+id+'/pause')
    sql(f'ALTER TABLE {db}.a ADD COLUMN extra INT DEFAULT 7; UPDATE {db}.a SET extra=11 WHERE id=3')
    for id in ['canal','csv']:
        api('POST','/'+id+'/resume');caught(id);ss=schemas(id)
        alter=next(v for _,v,_ in ss if v['Query'].startswith('ALTER TABLE'))
        assert alter['TableColumnsTotal']==16
        changed=[p for p,_ in files(id) if '/'+str(alter['TableVersion'])+'/' in p];assert changed,(alter,files(id))
    check('both protocols preserve UPDATE old values and offline DDL creates a new schema/version directory before later DML')
    api('POST',body=dict(changefeed_id='collision',table=db+'.a',sink_uri=uris['canal']),expected=400)
    assert info('collision')['state']=='failed';api('DELETE','/collision')
    check('a different feed cannot claim the same exact S3 dataset prefix')
    sql(f'CREATE TABLE {db}.healthy(id INT PRIMARY KEY CLUSTERED,n INT)')
    api('POST',body=dict(changefeed_id='healthy',table=db+'.healthy'),expected=201)
    for stage,number in [('storage-index',4),('storage-metadata',5)]:
        old=int(metadata('canal'));before={p:hashlib.sha256(b).hexdigest() for p,b in files('canal')}
        proxy.arm(stage);txn=json.loads(sql(f'SET @@tidb_enable_1pc=OFF; SET @@tidb_enable_async_commit=OFF; BEGIN; INSERT INTO {db}.a(id,n) VALUES({number},{number}); INSERT INTO {db}.healthy VALUES({number},42); COMMIT; SELECT @@tidb_last_txn_info'))
        wait(proxy.hit.is_set,'blocked '+stage);time.sleep(3)
        assert int(metadata('canal'))<int(txn['commit_ts']),(old,metadata('canal'),txn)
        equal('healthy',db+'.healthy')
        if stage=='storage-metadata':assert any(v['data'][0]['id']==str(number) for _,v in rows('canal'))
        stop(server,crash=True);proxy.clear();server=launch();caught('canal');caught('csv')
        after=files('canal');assert all(hashlib.sha256(dict(after)[p]).hexdigest()==digest for p,digest in before.items())
        assert any(v['data'][0]['id']==str(number) for _,v in rows('canal'))
        check(stage+' failure fences SQL progress while independent SQL runs, then kill/restart replays with immutable old files and contiguous new dispatcher indices')
    # Initialization outage must retain desired running state and renew source GC.
    api('POST','/canal/pause');old=metadata('canal');stop(server);proxy.arm('all');server=launch();api('POST','/canal/resume')
    def expiry():return gc_point(key('canal'))['expired_at']
    first_expiry=expiry();time.sleep(3)
    assert info('canal')['state']=='normal' and metadata('canal')==old
    wait(lambda:expiry()>first_expiry,'source GC renewal while S3 startup retries',attempts=900)
    api('POST','/canal/pause');assert metadata('canal')==old
    proxy.clear();api('POST','/canal/resume');caught('canal')
    check('S3 initialization retries preserve running intent and checkpoint, renew the real PD GC lease and allow pause to interrupt retries')
    sql(f'CREATE TABLE {db}.late(id INT PRIMARY KEY CLUSTERED,n INT)')
    uri('late');uris['late']=uris['late'].replace('delivery-timeout-ms=2000','delivery-timeout-ms=30000')
    create('late',table=db+'.late');caught('late');late_responses=[]
    for start in [1,4]:
        proxy.arm('storage-late-index');sql(f'INSERT INTO {db}.late VALUES({start},{start})')
        wait(proxy.hit.is_set,'index request delayed after a gateway error')
        caught('late') # The SDK retries while the first request remains in flight.
        for number in [start+1,start+2]:sql(f'INSERT INTO {db}.late VALUES({number},{number})');caught('late')
        before={p:store.get(uris['late'],p) for p in store.objects(uris['late']) if p.endswith('.index')}
        assert len(before)==1 and next(iter(before.values())).decode().strip().endswith(f'{start+2:020d}.json'),before
        proxy.clear();wait(lambda:proxy.candidate is not None,'late index request reached the real S3 server')
        assert proxy.candidate['status']==412 and (proxy.candidate['if_none_match']=='*' if start==1 else proxy.candidate['if_match']),proxy.candidate
        late_responses.append(proxy.candidate)
        assert all(store.get(uris['late'],p)==value for p,value in before.items())
    (run/'late-index-response.json').write_text(json.dumps(late_responses,indent=2))
    assert {v['data'][0]['id'] for _,v in rows('late')}==set(map(str,range(1,7)))
    check('delayed conditional index creation and updates arrive after successful SDK retries and newer files but real S3 rejects both stale writes without index regression')
    if is_mysql:
        api('POST','/canal/pause')
        txn=json.loads(sql(f'BEGIN; INSERT INTO {db}.a(id,n) VALUES(6,123); COMMIT; SELECT @@tidb_last_txn_info'));commit=int(txn['commit_ts'])
        gate='storage_gate_'+stamp;held_log=open(run/'gate.log','w+');env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo')
        held=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',f"SELECT CONNECTION_ID(); SELECT GET_LOCK('{gate}',0); SELECT SLEEP(120)"],env=env,stdout=held_log,stderr=held_log);locks.append((held,held_log))
        def gate_ready():
            held_log.seek(0);line=held_log.readline().strip()
            return line.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={line} AND INFO='SELECT SLEEP(120)'",True)=='1'
        wait(gate_ready,'storage SQL checkpoint gate');held_log.seek(0);connection=int(held_log.readline());lock_connections.append(connection)
        trigger='tidb_cdc.storage_gate'
        sql(f"CREATE TRIGGER {trigger} BEFORE UPDATE ON tidb_cdc.checkpoints FOR EACH ROW DO IF(NEW.feed='{key('canal')}' AND NEW.ts>={commit},GET_LOCK('{gate}',60),0)",True)
        api('POST','/canal/resume')
        wait(lambda:sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE INFO LIKE '%GET_LOCK%{gate}%' AND ID!={connection} AND ID!=CONNECTION_ID()",True)!='0','S3 metadata acknowledgement before SQL checkpoint')
        assert int(metadata('canal'))<commit and json.loads(store.get(uris['canal'],'metadata'))['checkpoint-ts']>=commit
        old_files={p:hashlib.sha256(b).hexdigest() for p,b in files('canal')}
        assert any(v['_tidb']['commitTs']==commit and v['data'][0]['id']=='6' for _,v in rows('canal'))
        stop(server,crash=True);unlock(connection,held);sql(f'DROP TRIGGER {trigger}',True);trigger=None
        server=launch();caught('canal')
        assert {p:hashlib.sha256(b).hexdigest() for p,b in files('canal')}==old_files
        assert len([v for _,v in rows('canal') if v['_tidb']['commitTs']==commit and v['data'][0]['id']=='6'])==1
        check('a crash after durable S3 metadata but before SQL checkpoint restores local progress without republishing already confirmed old-schema data')
    sql(f'CREATE TABLE {db}.partial(id INT PRIMARY KEY CLUSTERED,n INT)')
    sql(f'INSERT INTO {db}.partial VALUES'+','.join(f'({i},{i})' for i in range(1,1025)))
    create('partial',table=db+'.partial');wait(lambda:0<info('partial')['rows_copied']<1024,'partial storage snapshot')
    baseline=info('partial')['checkpoint_tso'];stop(server,crash=True)
    sql(f'ALTER TABLE {db}.partial ADD COLUMN extra INT DEFAULT 7; UPDATE {db}.partial SET n=n+1000 WHERE id<10')
    server=launch();caught('partial');rr=rows('partial')
    snapshots=[v for _,v in rr if v['type']=='INSERT' and v['_tidb']['commitTs']==baseline]
    assert {v['data'][0]['id'] for v in snapshots}=={str(i) for i in range(1,1025)}
    assert info('partial')['rows_copied']==1024 and any(v['data'][0]['n']=='1001' for _,v in rr if v['type']=='UPDATE')
    check('kill/restart resumes all 1024 snapshot rows at the original TSO before offline DDL and DML with no file-index holes')
    sql(f'CREATE TABLE {db}.large(id BIGINT PRIMARY KEY CLUSTERED,payload LONGTEXT); SPLIT TABLE {db}.large BETWEEN(0) AND(2000) REGIONS 2')
    api('POST',body=dict(changefeed_id='large',table=db+'.large',sink_uri=uri('large'),sorter=dict(memory_quota_bytes=1<<20,disk_quota_bytes=1<<28)),expected=201);caught('large')
    txn=json.loads(sql(f"SET @@tidb_enable_1pc=OFF; SET @@tidb_enable_async_commit=OFF; BEGIN; INSERT INTO {db}.large VALUES"+','.join(f"({i},REPEAT('x',20000))" for i in range(1600))+'; COMMIT; SELECT @@tidb_last_txn_info'));commit=int(txn['commit_ts'])
    def count_files():
        return sum(int(store.get(uris['large'],p).decode().strip().rsplit('_',1)[1].split('.')[0]) for p in store.objects(uris['large']) if p.endswith('.index'))
    wait(lambda:0<count_files()<1600,'partial large transaction S3 index publication');stop(server,crash=True);partial=count_files()
    assert 0<partial<1600 and int(metadata('large'))<commit and json.loads(store.get(uris['large'],'metadata'))['checkpoint-ts']<commit,partial
    server=launch();caught('large');rr=rows('large');actual=[v for _,v in rr if v['_tidb']['commitTs']==commit]
    assert {v['data'][0]['id'] for v in actual}=={str(i) for i in range(1600)} and len(actual)>1600
    assert all(len(v['data'][0]['payload'])==20000 for v in actual)
    stats=info('large')['sorter_stats'];assert stats['max_batch_rows']<1600 and stats['max_batch_bytes']<=(1<<20),stats
    check('a 32 MiB cross-Region transaction streams within a 1 MiB sorter budget, survives a partial-index kill and replays every row before the public metadata frontier')
    sql(f'CREATE TABLE {db}.oversize(id INT PRIMARY KEY CLUSTERED,payload TEXT); INSERT INTO {db}.oversize VALUES(1,REPEAT(\'x\',4096))')
    create('oversize',table=db+'.oversize',extra='&max-message-bytes=512',paused=True);old=metadata('oversize')
    api('POST','/oversize/resume');wait(lambda:info('oversize')['state']=='failed','storage oversized row fails')
    assert metadata('oversize')==old and info('oversize')['rows_copied']==0 and not files('oversize')
    caught('healthy');api('DELETE','/oversize')
    check('oversized rows fail before data-index or snapshot cursor advancement while independent tasks continue')
    sql(f'CREATE TABLE {db}.left_table(id INT PRIMARY KEY CLUSTERED,n INT); CREATE TABLE {db}.right_table(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {db}.left_table VALUES(1,1); INSERT INTO {db}.right_table VALUES(1,2)')
    create('rename',rules=[db+'.left_table',db+'.right_table']);caught('rename');api('POST','/rename/pause')
    sql(f'RENAME TABLE {db}.left_table TO {db}.tmp,{db}.right_table TO {db}.left_table,{db}.tmp TO {db}.right_table')
    api('POST','/rename/resume');caught('rename');ss=schemas('rename')
    renames=[v for _,v,_ in ss if v['Type']==47 and v['Query']];assert len(renames)==1,renames
    barrier=renames[0]['TableVersion'];assert len([v for _,v,_ in ss if v['TableVersion']==barrier])==2
    check('multi-table cyclic RENAME publishes one atomic SQL query and both new table schemas at the same barrier')
    sql(f"CREATE TABLE {db}.vector_rows(id INT PRIMARY KEY,v VECTOR(3),w VECTOR);INSERT INTO {db}.vector_rows VALUES(1,'[0.1,-0,1.5]','[]'),(2,NULL,NULL)")
    for protocol in ['canal-json','csv']:
        id='vector-'+protocol;create(id,table=db+'.vector_rows',protocol=protocol);caught(id)
        ss=schemas(id);schema=next(v for _,v,_ in ss if v['Table']=='vector_rows')
        column=next(c for c in schema['TableColumns'] if c['ColumnName']=='v')
        assert column['ColumnType']=='VECTOR' and 'ColumnPrecision' not in column and '`v` vector(3)' in schema['Query'],schema
        rr=rows(id,protocol)
        if protocol=='canal-json':
            values=next(v['data'][0] for _,v in rr if v['data'][0]['id']=='1');assert values['v']=='[0.1,-0,1.5]' and values['w']=='[]',values
        else:
            first=next(v for _,v in rr if v[5]=='1');assert first[6:]==['[0.1,-0,1.5]','[]'],first
    sql(f"UPDATE {db}.vector_rows SET v='[-1,-2,-3]',w=NULL WHERE id=1;DELETE FROM {db}.vector_rows WHERE id=2")
    for protocol in ['canal-json','csv']:
        id='vector-'+protocol;caught(id);rr=rows(id,protocol)
        if protocol=='canal-json':assert any(v['type']=='UPDATE' and v['old'][0]['v']=='[0.1,-0,1.5]' and v['data'][0]['v']=='[-1,-2,-3]' for _,v in rr),rr
        else:assert any(v[0]=='D' and v[4]=='true' and v[6:]==['[0.1,-0,1.5]','[]'] for _,v in rr),rr
        api('DELETE','/'+id)
    check('Canal-JSON and CSV retain VECTOR dimensions, exact float32 strings, NULL/empty vectors and UPDATE preimages without binary or base64 conversion')
    sql(f'CREATE VIEW {db}.stored_view AS SELECT id,n FROM {db}.left_table')
    create('views',rules=[db+'.stored_view']);caught('views');ss=schemas('views')
    views=[v for _,v,_ in ss if v['Type']==21 and v['Table']=='stored_view'];assert views and all(v['TableColumnsTotal']==0 and 'CREATE' in v['Query'] for v in views),views
    sql(f'DROP VIEW {db}.stored_view');caught('views');ss=schemas('views')
    assert any(v['Type']==24 and v['Table']=='stored_view' and 'DROP VIEW' in v['Query'] for _,v,_ in ss),ss
    api('DELETE','/views')
    check('view-only snapshots and DROP VIEW publish canonical CRC-checked object schemas without inventing row columns or data streams')
    previous=set(store.objects(uris['csv']));old_uri=uris['csv'];api('DELETE','/csv')
    assert set(store.objects(old_uri))==previous
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.storage_feeds WHERE feed='{key('canal')}'",True)=='1'
    api('POST',body=dict(changefeed_id='reused',table=db+'.a',sink_uri=old_uri),expected=400);assert info('reused')['state']=='failed';api('DELETE','/reused')
    create('reused');caught('reused');api('DELETE','/reused')
    for id in ['canal','partial','large','rename','late','healthy']:api('DELETE','/'+id)
    check('removal clears SQL delivery metadata while retaining objects and dataset identity; new baselines require a fresh prefix')
finally:
    if trigger:
        try:sql(f'DROP TRIGGER IF EXISTS {trigger}',True)
        except Exception:pass
    proxy.close();cleanup()
