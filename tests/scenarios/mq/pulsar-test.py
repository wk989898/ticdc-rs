#!/usr/bin/env python3
"""Actual TiKV -> Pulsar, with independent SQL metadata and broker faults."""
from control_test import *
from pulsar_test import Broker
import base64

broker_url=os.environ['PULSAR_BROKER'];admin=Broker(os.environ['PULSAR_ADMIN']);container=os.environ['PULSAR_CONTAINER']
stamp=run.name.replace('.','_').replace('-','_');db='pulsar_'+stamp
paused=False;trigger=None

def topic(name):return 'persistent://public/default/'+stamp+'_'+name
def uri(name,options=''):return broker_url+'/'+topic(name)+'?protocol=canal-json&enable-tidb-extension=true&content-compatible=true&partition-num=3'+options
def check(text):print(f'PASS: {label} Pulsar {text}',flush=True)
def caught(id='mq'):
    ts=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        state=info(id);assert state['state']!='failed',state
        return state['snapshot_done'] and state['checkpoint_tso']>=ts
    wait(ready,'Pulsar acknowledged '+id,attempts=1200);return ts

def dump(*topics):
    output=subprocess.run([str(root/'target/debug/examples/pulsar-dump'),broker_url,','.join(topics)],text=True,capture_output=True,timeout=90)
    assert output.returncode==0,output.stderr
    records=[json.loads(line) for line in output.stdout.splitlines()]
    (run/'last-records.json').write_text(json.dumps(records))
    for record in records:record['m']=json.loads(base64.b64decode(record['value']))
    return records

def data(records):return [r for r in records if r['m']['type'] in ['INSERT','UPDATE','DELETE']]
def create(id='mq',**kwargs):
    admin.create(topic(id))
    return api('POST',body=dict(changefeed_id=id,sink_uri=uri(id),**kwargs),expected=201)
def pause(id='mq'):api('POST','/'+id+'/pause')
def resume(id='mq'):api('POST','/'+id+'/resume')
def partition_hash(text):
    value=0
    for byte in text.encode():value=(value*31+byte)&0xffffffff
    return value

def received(topic):
    stats=admin.stats(topic)
    return sum(p['msgInCounter'] for p in stats['partitions'].values()) if stats.get('partitions') else stats['msgInCounter']

try:
    print(f'Pulsar integration artifacts: {run}',flush=True)
    base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
    server=launch()
    sql(f"CREATE DATABASE {db}; CREATE TABLE {db}.a(id BIGINT PRIMARY KEY CLUSTERED,n BIGINT,u BIGINT UNSIGNED,d DECIMAL(65,30),f FLOAT,b BLOB,v VARBINARY(20),j JSON,tm TIME(6),g BIGINT AS(n+1) STORED,virt BIGINT AS(n+2) VIRTUAL)")
    binary=bytes(range(256))
    sql(f"INSERT INTO {db}.a(id,n,u,d,f,b,v,j,tm) VALUES(1,7,18446744073709551615,12345678901234567890123456789012345.123456789012345678901234567890,0.1,X'{binary.hex()}',X'00FF275C',JSON_OBJECT('double',1e0),'-12:34:56.123456')")
    admin.create(topic('mq'));cli('create','mq','--table',f'{db}.a','--sink-uri',uri('mq'))
    caught();admin.request('POST','/admin/v2/namespaces/public/default/deduplication',True)
    records=dump(topic('mq'));rows=data(records);assert len(rows)==1,rows
    row=rows[0];m=row['m'];v=m['data'][0]
    assert v['u']=='18446744073709551615' and v['d']=='12345678901234567890123456789012345.123456789012345678901234567890'
    assert v['b'].encode('latin1')==binary and v['v'].encode('latin1')==bytes.fromhex('00ff275c')
    assert v['f']=='0.1' and v['tm']=='-12:34:56.123456' and v['g']=='8' and 'virt' not in v
    assert isinstance(json.loads(v['j'])['double'],float)
    assert row['key']==db+'.a' and row['partition']==partition_hash(row['key'])%3
    for p in range(3):assert any(r['partition']==p and r['m']['type']=='TIDB_WATERMARK' for r in records)
    assert info('mq')['kafka'] is None and info('mq')['pulsar']['topic']==topic('mq')
    assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}'",True)=='0'
    check('snapshot delivers exact Canal-JSON, Latin-1 bytes, STORED values, stable table keys and all-partition watermarks without SQL shadow tables')
    sql(f'UPDATE {db}.a SET n=9 WHERE id=1; DELETE FROM {db}.a WHERE id=1; INSERT INTO {db}.a(id,n) VALUES(2,12)')
    caught();records=dump(topic('mq'))
    assert any(r['m']['type']=='UPDATE' and r['m']['old'][0]['n']=='7' and r['m']['data'][0]['n']=='9' for r in records)
    assert any(r['m']['type']=='DELETE' and r['m']['data'][0]['n']=='9' for r in records)
    pause();sql(f'ALTER TABLE {db}.a ADD COLUMN extra INT DEFAULT 7; UPDATE {db}.a SET extra=11 WHERE id=2');resume();caught()
    records=dump(topic('mq'));alter=next(r['m'] for r in records if r['m']['type']=='ALTER')
    assert any(r['m']['type']=='UPDATE' and r['m']['data'][0].get('extra')=='11' and r['m']['_tidb']['commitTs']>alter['_tidb']['commitTs'] for r in records)
    check('CDC old values and offline DDL preserve the schema barrier and acknowledged frontier')
    pause();create('independent',table=f'{db}.a');caught('independent')
    api('POST',body=dict(changefeed_id='collision',table=f'{db}.a',sink_uri=uri('mq')),expected=400)
    assert info('collision')['state']=='failed'
    api('DELETE','/collision');api('DELETE','/independent');resume();caught()
    check('topic ownership permits independent destinations and rejects a different feed claiming the same Pulsar topic')
    sql(f'CREATE TABLE {db}.healthy(id INT PRIMARY KEY CLUSTERED,n INT)')
    api('POST',body=dict(changefeed_id='healthy',table=f'{db}.healthy'),expected=201)
    # Freeze broker processing while TCP writes can still be accepted by its OS.
    subprocess.run(['docker','pause',container],check=True,stdout=subprocess.DEVNULL);paused=True
    old=int(metadata('mq'));sql(f'INSERT INTO {db}.a(id,n) VALUES(3,17); INSERT INTO {db}.healthy VALUES(1,42)')
    time.sleep(12);assert int(metadata('mq'))==old
    equal('healthy',f'{db}.healthy')
    subprocess.run(['docker','unpause',container],check=True,stdout=subprocess.DEVNULL);paused=False
    caught();records=dump(topic('mq'))
    assert any(r['m']['type']=='INSERT' and r['m']['data'][0]['id']=='3' for r in records)
    check('unacknowledged sends during a frozen broker never advance progress, independent SQL continues, and receipt timeout recovery replays safely')
    before_restart_producer=next(r['producer'] for r in records if r['m']['type']=='INSERT' and r['m']['data'][0]['id']=='3')
    pause();subprocess.run(['docker','stop','-t','10',container],check=True,stdout=subprocess.DEVNULL)
    old=int(metadata('mq'));resume();sql(f'INSERT INTO {db}.a(id,n) VALUES(4,18)')
    def expiry():return gc_point(key('mq'))['expired_at']
    first=expiry();wait(lambda:expiry()>first,'source GC renewal during Pulsar initialization',attempts=700)
    assert info('mq')['state']=='normal' and int(metadata('mq'))==old
    pause();assert info('mq')['state']=='stopped';resume()
    subprocess.run(['docker','start',container],check=True,stdout=subprocess.DEVNULL)
    caught();records=dump(topic('mq'));assert any(r['m']['type']=='INSERT' and r['m']['data'][0]['id']=='4' for r in records)
    check('broker restart and initialization retry preserve the original checkpoint, renew source GC and allow pause to interrupt retry')
    after_restart_producer=next(r['producer'] for r in records if r['m']['type']=='INSERT' and r['m']['data'][0]['id']=='4')
    assert before_restart_producer!=after_restart_producer and after_restart_producer.startswith('ticdc-rs-')
    admin.unload(topic('mq'));sql(f'INSERT INTO {db}.a(id,n) VALUES(5,19)');caught()
    records=dump(topic('mq'));assert any(r['m']['type']=='INSERT' and r['m']['data'][0]['id']=='5' for r in records)
    check('broker-side topic unload reconnects producers with namespace deduplication enabled without losing new messages')
    # Preserve a partial, fixed-TSO snapshot through process death and offline DDL.
    sql(f'CREATE TABLE {db}.partial(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {db}.partial VALUES '+','.join(f'({i},{i})' for i in range(1,1025)))
    create('partial',table=f'{db}.partial',snapshot_batch_size=1,pause=True)
    baseline=info('partial')['checkpoint_tso'];resume('partial')
    wait(lambda:0<info('partial')['rows_copied']<1024,'partial Pulsar snapshot')
    stop(server,crash=True)
    sql(f'ALTER TABLE {db}.partial ADD COLUMN extra INT DEFAULT 7; UPDATE {db}.partial SET n=77 WHERE id=1; DELETE FROM {db}.partial WHERE id=2; INSERT INTO {db}.partial VALUES(1025,1025,11)')
    server=launch();caught('partial');records=dump(topic('partial'))
    original=[r['m'] for r in data(records) if r['m']['_tidb']['commitTs']==baseline]
    assert {int(m['data'][0]['id']) for m in original}==set(range(1,1025))
    assert any(r['m']['type']=='DELETE' and r['m']['data'][0]['id']=='2' for r in records)
    pause('partial')
    check('controller kill/restart resumes the original 1024-row snapshot TSO and cursor before replaying offline DDL and DML')
    if is_mysql:
        pause();txn=json.loads(sql(f'BEGIN; INSERT INTO {db}.a(id,n) VALUES(31,123); COMMIT; SELECT @@tidb_last_txn_info'));commit=txn['commit_ts']
        gate='pulsar_gate_'+stamp;held_log=open(run/'gate.log','w+');env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo')
        held=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',f"SELECT CONNECTION_ID(); SELECT GET_LOCK('{gate}',0); SELECT SLEEP(120)"],env=env,stdout=held_log,stderr=held_log);locks.append((held,held_log))
        def ready():
            held_log.seek(0);line=held_log.readline().strip()
            return line.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={line} AND INFO='SELECT SLEEP(120)'",True)=='1'
        wait(ready,'Pulsar checkpoint gate');held_log.seek(0);connection=int(held_log.readline());lock_connections.append(connection)
        trigger='tidb_cdc.pulsar_gate'
        sql(f"CREATE TRIGGER {trigger} BEFORE UPDATE ON tidb_cdc.checkpoints FOR EACH ROW DO IF(NEW.feed='{key('mq')}' AND NEW.ts>={commit},GET_LOCK('{gate}',60),0)",True)
        resume();wait(lambda:sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE INFO LIKE '%GET_LOCK%{gate}%' AND ID!={connection} AND ID!=CONNECTION_ID()",True)!='0','Pulsar receipt before SQL checkpoint')
        assert int(metadata('mq'))<commit
        records=dump(topic('mq'));assert any(r['m']['type']=='INSERT' and r['m']['_tidb']['commitTs']==commit for r in records)
        assert any(r['m']['type']=='TIDB_WATERMARK' and r['m']['_tidb']['watermarkTs']>=commit for r in records)
        stop(server,crash=True);unlock(connection,held);sql(f'DROP TRIGGER {trigger}',True);trigger=None
        server=launch();caught();copies=[r['m'] for r in dump(topic('mq')) if r['m']['type']=='INSERT' and r['m']['_tidb']['commitTs']==commit]
        assert len(copies)>=2 and len({json.dumps({k:v for k,v in m.items() if k!='ts'},sort_keys=True) for m in copies})==1
        check('crash after Pulsar receipt and watermark but before SQL checkpoint replays identical logical data at least once')
    create('topology',table=f'{db}.a');caught('topology');pause('topology');old=int(metadata('topology'))
    admin.request('POST',admin.path(topic('topology'))+'/partitions',4)
    resume('topology');wait(lambda:info('topology')['state']=='failed','partition topology change rejection')
    assert int(metadata('topology'))==old;api('DELETE','/topology')
    api('POST',body=dict(changefeed_id='missing',table=f'{db}.a',sink_uri=broker_url+'/'+topic('missing')+'?auto-create-topic=false'),expected=400)
    assert info('missing')['state']=='failed';api('DELETE','/missing')
    check('partition expansion and missing topics with auto-creation disabled are rejected without reusing progress')
    # A separate non-partitioned base is auto-created and remains durable.
    api('POST',body=dict(changefeed_id='single',table=f'{db}.a',sink_uri=broker_url+'/'+topic('single')+'?enable-tidb-extension=true'),expected=201)
    caught('single');assert admin.request('GET',admin.path(topic('single'))+'/partitions')['partitions']==0
    assert data(dump(topic('single')));api('DELETE','/single')
    check('non-partitioned persistent topics are auto-created and independently delivered')
    sql(f'CREATE TABLE {db}.oversize(id INT PRIMARY KEY CLUSTERED,v LONGTEXT)');admin.create(topic('oversize'))
    api('POST',body=dict(changefeed_id='oversize',table=f'{db}.oversize',sink_uri=uri('oversize','&max-message-bytes=1600'),snapshot=False),expected=201)
    caught('oversize');txn=json.loads(sql(f"BEGIN; INSERT INTO {db}.oversize VALUES(1,REPEAT('x',5000)); COMMIT; SELECT @@tidb_last_txn_info"))
    wait(lambda:info('oversize')['state']=='failed','Pulsar oversized message')
    assert int(metadata('oversize'))<txn['commit_ts'];api('DELETE','/oversize')
    check('oversized messages fail before data or watermarks can acknowledge the source transaction')
    # One source transaction exceeds memory; kill after actual partial delivery.
    sql(f'CREATE TABLE {db}.large(id BIGINT PRIMARY KEY CLUSTERED,v LONGTEXT); SPLIT TABLE {db}.large BY(500),(1000)')
    create('large',table=f'{db}.large',snapshot=False,sorter=dict(memory_quota_bytes=1048576,disk_quota_bytes=134217728));caught('large')
    before=received(topic('large'))
    txn=json.loads(sql(f"SET tidb_enable_1pc=OFF; SET tidb_enable_async_commit=OFF; BEGIN; INSERT INTO {db}.large VALUES "+','.join(f"({i},REPEAT('x',20000))" for i in range(1,1601))+'; COMMIT; SELECT @@tidb_last_txn_info'))
    commit=txn['commit_ts'];wait(lambda:received(topic('large'))>=before+20,'partial Pulsar source transaction')
    stop(server,crash=True);assert int(metadata('large'))<commit
    partial=[r for r in data(dump(topic('large'))) if r['m']['_tidb']['commitTs']==commit]
    assert 0<len(partial)<1600,len(partial)
    server=launch();caught('large');records=dump(topic('large'));rows=[r for r in data(records) if r['m']['_tidb']['commitTs']==commit]
    assert {int(r['m']['data'][0]['id']) for r in rows}==set(range(1,1601))
    actual=partition_hash(db+'.large')%3;partition=[r for r in records if r['partition']==actual]
    frontier=next(i for i,r in enumerate(partition) if r['m']['type']=='TIDB_WATERMARK' and r['m']['_tidb']['watermarkTs']>=commit)
    assert {int(r['m']['data'][0]['id']) for r in partition[:frontier] if r['m']['type']=='INSERT' and r['m']['_tidb']['commitTs']==commit}==set(range(1,1601))
    assert info('large')['sorter_stats']['max_batch_bytes']<=262144+21000
    pause('large')
    check('a 32 MiB cross-Region transaction streams within a 1 MiB memory quota and fully replays a mid-send kill before its resolved watermark')
    # Namespace backlog quota is exercised with an actual durable subscription.
    namespace=stamp+'_quota';quota_topic='persistent://public/'+namespace+'/events'
    admin.request('PUT','/admin/v2/namespaces/public/'+namespace,{'bundles':{'numBundles':1}})
    admin.request('POST','/admin/v2/namespaces/public/'+namespace+'/retention',{'retentionTimeInMinutes':60,'retentionSizeInMB':256})
    admin.create(quota_topic,1)
    admin.request('PUT',admin.path(quota_topic)+'/subscription/held',{'ledgerId':-1,'entryId':-1})
    admin.request('POST','/admin/v2/namespaces/public/'+namespace+'/backlogQuota?backlogQuotaType=destination_storage',{'limitSize':67108864,'limitTime':-1,'policy':'producer_exception'})
    sql(f'CREATE TABLE {db}.quota(id INT PRIMARY KEY CLUSTERED,v LONGTEXT)')
    quota_uri=broker_url+'/'+quota_topic+'?protocol=canal-json&enable-tidb-extension=true&delivery-timeout-ms=3000'
    api('POST',body=dict(changefeed_id='quota',table=f'{db}.quota',sink_uri=quota_uri,snapshot=False),expected=201);caught('quota')
    sql(f"INSERT INTO {db}.quota VALUES(1,REPEAT('q',700000)),(2,REPEAT('q',700000))");caught('quota')
    wait(lambda:admin.stats(quota_topic)['backlogSize']>1048576,'durable Pulsar backlog exceeds quota')
    admin.request('POST','/admin/v2/namespaces/public/'+namespace+'/backlogQuota?backlogQuotaType=destination_storage',{'limitSize':1048576,'limitTime':-1,'policy':'producer_exception'})
    time.sleep(3);old=int(metadata('quota'));sql(f"INSERT INTO {db}.quota VALUES(3,REPEAT('r',700000))")
    time.sleep(6);assert int(metadata('quota'))==old and info('quota')['state']=='normal',info('quota')
    admin.request('POST','/admin/v2/namespaces/public/'+namespace+'/backlogQuota?backlogQuotaType=destination_storage',{'limitSize':67108864,'limitTime':-1,'policy':'producer_exception'})
    caught('quota');assert any(r['m']['type']=='INSERT' and r['m']['data'][0]['id']=='3' for r in dump(quota_topic))
    api('DELETE','/quota')
    check('a real durable-subscription backlog quota blocks progress and recovers from the same checkpoint after raising the quota')
    sql(f'CREATE TABLE {db}.b(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {db}.b VALUES(1,42)')
    for name in ['a','b']:admin.create(topic(db+'_'+name))
    routes=[dict(matcher=[f'{db}.*'],topic=topic('{schema}_{table}'))]
    create('routed',filter=dict(rules=[f'{db}.a',f'{db}.b'],case_sensitive=True),routes=routes);caught('routed');pause('routed')
    sql(f'RENAME TABLE {db}.a TO {db}.tmp,{db}.b TO {db}.a,{db}.tmp TO {db}.b');resume('routed');caught('routed')
    records=dump(topic(db+'_a'),topic(db+'_b'));renames=[r for r in records if r['m']['type']=='RENAME']
    assert len(renames)==6 and len({r['m']['sql'] for r in renames})==1
    check('multi-table routes broadcast atomic cyclic RENAME to every affected physical partition')
    for id in ['mq','partial','large','routed','healthy']:api('DELETE','/'+id)
    check('removal releases Pulsar ownership metadata while retaining broker topics and messages')
finally:
    if paused:subprocess.run(['docker','unpause',container],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    if trigger:
        try:sql(f'DROP TRIGGER IF EXISTS {trigger}',True)
        except Exception:pass
    cleanup()
