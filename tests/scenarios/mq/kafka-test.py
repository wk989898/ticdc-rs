#!/usr/bin/env python3
"""Real TiKV -> Kafka integration. No synthetic CDC source and no Go TiCDC worker."""
from control_test import *
import base64
import struct
import zlib
from urllib.parse import urlencode

broker=os.environ.get('KAFKA_BROKERS','127.0.0.1:14094')
version_pin=os.environ.get('KAFKA_VERSION_PIN','')
container=os.environ.get('KAFKA_CONTAINER','ticdc-rs-kafka-lab')
stamp=run.name.replace('.','_')
db=f'kafka_{stamp}'
feed='mq'
def topic(name): return f'{stamp}_{name}'
def uri(name,options=''):
    version='&'+urlencode({'kafka-version':version_pin}) if version_pin else ''
    return f'kafka://{broker}/{topic(name)}?protocol=open-protocol&partition-num=3'+version+options
def check(desc): print(f'PASS: {label} Kafka {desc}',flush=True)
def caught(id=feed):
    ts=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        state=info(id)
        assert state['state']!='failed',state
        return state['snapshot_done'] and state['checkpoint_tso']>=ts
    wait(ready,'Kafka acknowledged checkpoint')
    return ts

def dump(*topics):
    r=subprocess.run([str(root/'target/debug/examples/kafka-dump'),broker,','.join(topics)],text=True,capture_output=True,timeout=40)
    assert r.returncode==0,r.stderr
    records=[json.loads(line) for line in r.stdout.splitlines()]
    (run/'last-records.json').write_text(json.dumps(records))
    result=[]
    for record in records:
        key,value=base64.b64decode(record['key']),base64.b64decode(record['value'])
        assert struct.unpack('>Q',key[:8])[0]==1
        key=key[8:]; count=0
        while key:
            nk,nv=struct.unpack('>Q',key[:8])[0],struct.unpack('>Q',value[:8])[0]
            assert len(key)>=8+nk and len(value)>=8+nv
            k=json.loads(key[8:8+nk]);v=json.loads(value[8:8+nv]) if nv else None
            result.append(dict(record,k=k,v=v)); count+=1
            key,value=key[8+nk:],value[8+nv:]
        assert not value
        assert count<=16
    return result

def create(id=feed,**kwargs):
    return api('POST',body=dict(changefeed_id=id,sink_uri=uri(id),**kwargs),expected=201)
def pause(id=feed):api('POST',f'/{id}/pause')
def resume(id=feed):api('POST',f'/{id}/resume')

try:
    print(f'Kafka integration artifacts: {run}',flush=True)
    base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
    server=launch()
    sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.a(id BIGINT PRIMARY KEY CLUSTERED,n BIGINT,u BIGINT UNSIGNED,d DECIMAL(65,30),f FLOAT,b BLOB,v VARBINARY(20),j JSON,g DECIMAL(65,0) AS(CAST(n AS DECIMAL(65,0))*2) STORED,virt BIGINT AS(n+1) VIRTUAL)')
    sql(f"INSERT INTO {db}.a(id,n,u,d,f,b,v,j) VALUES(1,-9223372036854775808,18446744073709551615,12345678901234567890123456789012345.123456789012345678901234567890,0.1,X'00FF275C',X'00FF275C',JSON_OBJECT('double',1e0,'uint',18446744073709551615))")
    # Avoid overflow in the generated expression in this baseline row.
    cli('create',feed,'--table',f'{db}.a','--sink-uri',uri(feed))
    caught()
    records=dump(topic(feed));snap=[r for r in records if r['k']['t']==1]
    assert len(snap)==1,snap
    cols=snap[0]['v']['u']
    assert cols['u']['v']==18446744073709551615 and cols['n']['v']==-9223372036854775808
    assert cols['d']['v']=='12345678901234567890123456789012345.123456789012345678901234567890'
    assert cols['f']['v']==.1 and base64.b64decode(cols['b']['v'])==bytes.fromhex('00ff275c')
    assert cols['v']['v']==r'\x00\xff\x27\x5c' and cols['v']['f']&1
    assert cols['g']['f']&4 and 'virt' not in cols
    assert cols['id']['f']&10==10 and cols['id']['h']
    assert isinstance(json.loads(cols['j']['v'])['double'],float)
    assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}'",True)=='0'
    for p in range(3): assert any(r['partition']==p and r['k']['t']==3 for r in records)
    check('snapshot emits typed Open Protocol, STORED generated values, bootstrap DDL and all-partition watermarks without shadow SQL tables')
    sql(f'UPDATE {db}.a SET n=-7 WHERE id=1; DELETE FROM {db}.a WHERE id=1; INSERT INTO {db}.a(id,n) VALUES(2,8)')
    caught();records=dump(topic(feed));data=[r for r in records if r['k']['t']==1]
    updates=[r for r in data if 'p' in r['v']];deletes=[r for r in data if 'd' in r['v']]
    assert updates[0]['v']['p']['n']['v']==-9223372036854775808 and updates[0]['v']['u']['n']['v']==-7
    assert deletes[0]['v']['d']['n']['v']==-7
    assert all(r['partition']==zlib.crc32((db+'a').encode())%3 for r in data)
    check('CDC UPDATE and DELETE retain complete old values and use TiCDC table partition dispatch')
    pause();sql(f'ALTER TABLE {db}.a ADD COLUMN extra INT DEFAULT 9; UPDATE {db}.a SET extra=11 WHERE id=2')
    resume();caught();records=dump(topic(feed))
    alter=[r for r in records if r['k']['t']==2 and r['v']['t']==5]
    assert alter and any(r['k']['t']==1 and r['v'].get('u',{}).get('extra',{}).get('v')==11 for r in records)
    check('offline DDL replay preserves the schema barrier before later DML')
    pause()
    # A distinct topic can replicate the same source table, while a shared topic is rejected.
    create('duplicate',table=f'{db}.a');caught('duplicate')
    api('POST',body=dict(changefeed_id='collision',table=f'{db}.a',sink_uri=uri(feed)),expected=400)
    assert info('collision')['state']=='failed'
    check('separate topic ownership permits independent feeds and rejects overlapping destinations')
    api('DELETE','/collision');api('DELETE','/duplicate');resume();caught()
    # Run broker down while CDC is active; neither progress nor a watermark may cross unacknowledged data.
    subprocess.run(['docker','stop','-t','10',container],check=True,stdout=subprocess.DEVNULL)
    time.sleep(1);old=int(metadata(feed));sql(f'INSERT INTO {db}.a(id,n) VALUES(3,17)');barrier=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    time.sleep(12);assert int(metadata(feed))==old
    subprocess.run(['docker','start',container],check=True,stdout=subprocess.DEVNULL)
    caught();assert int(metadata(feed))>=barrier
    records=dump(topic(feed));assert any(r['k']['t']==1 and r['v'].get('u',{}).get('id',{}).get('v')==3 for r in records)
    check('broker outage fences checkpoint advancement and source data replays after recovery')
    # Resume while the broker is already absent to deterministically exercise
    # initialization, before a running worker's transport retry loop exists.
    pause();subprocess.run(['docker','stop','-t','10',container],check=True,stdout=subprocess.DEVNULL)
    old=int(metadata(feed));resume()
    sql(f'INSERT INTO {db}.a(id,n) VALUES(4,18)')
    def expiry():return gc_point(key(feed))['expired_at']
    before_expiry=expiry()
    wait(lambda:expiry()>before_expiry,'Kafka initialization preserves its source GC lease',attempts=300)
    before_expiry=expiry()
    wait(lambda:expiry()>before_expiry,'Kafka initialization continues renewing its GC lease',attempts=300)
    assert info(feed)['state']=='normal' and int(metadata(feed))==old
    pause();assert info(feed)['state']=='stopped' and int(metadata(feed))==old
    resume()
    subprocess.run(['docker','start',container],check=True,stdout=subprocess.DEVNULL)
    caught();records=dump(topic(feed))
    assert any(r['k']['t']==1 and r['v'].get('u',{}).get('id',{}).get('v')==4 for r in records)
    check('retries broker transport failures during worker initialization and renews source GC before replaying the unchanged checkpoint')
    pause()
    if is_mysql:
        # Block the metadata UPDATE only after the row's exact commit TSO. Kafka
        # acknowledges the record and watermark before this trigger is entered.
        txn=json.loads(sql(f'BEGIN; INSERT INTO {db}.a(id,n) VALUES(31,123); COMMIT; SELECT @@tidb_last_txn_info'))
        commit=txn['commit_ts'];gate=f'kafka_gate_{stamp}'
        held_log=open(run/'gate.log','w+')
        lock_env=os.environ.copy();lock_env['MYSQL_PWD']='ticdc-rs-demo'
        held=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',f"SELECT CONNECTION_ID(); SELECT GET_LOCK('{gate}',0); SELECT SLEEP(120)"],env=lock_env,stdout=held_log,stderr=held_log)
        locks.append((held,held_log))
        def held_ready():
            held_log.seek(0);line=held_log.readline().strip()
            return line.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={line} AND INFO='SELECT SLEEP(120)'",True)=='1'
        wait(held_ready,'metadata trigger gate lock');held_log.seek(0);connection=int(held_log.readline());lock_connections.append(connection)
        sql(f"CREATE TRIGGER tidb_cdc.kafka_gate BEFORE UPDATE ON tidb_cdc.checkpoints FOR EACH ROW DO IF(NEW.feed='{key(feed)}' AND NEW.ts>={commit},GET_LOCK('{gate}',60),0)",True)
        resume()
        wait(lambda:sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE INFO LIKE '%GET_LOCK%{gate}%' AND ID!={connection} AND ID!=CONNECTION_ID()",True)!='0','Kafka acknowledged before blocked checkpoint UPDATE')
        assert int(metadata(feed))<commit
        acked=dump(topic(feed));assert any(r['k']['t']==1 and r['k']['ts']==commit and r['v'].get('u',{}).get('id',{}).get('v')==31 for r in acked)
        assert any(r['k']['t']==3 and r['k']['ts']>=commit for r in acked)
        stop(server,crash=True);unlock(connection,held)
        sql('DROP TRIGGER tidb_cdc.kafka_gate',True)
        server=launch();caught()
        replay=dump(topic(feed));copies=[r for r in replay if r['k']['t']==1 and r['k']['ts']==commit and r['v'].get('u',{}).get('id',{}).get('v')==31]
        assert len(copies)>=2 and len({json.dumps(r['v'],sort_keys=True) for r in copies})==1
        check('crash after broker acknowledgement replays identical data from the older SQL checkpoint (at least once)')
        pause()
    # Resume the original snapshot TSO even after source DDL has advanced.
    sql(f'CREATE TABLE {db}.bulk(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {db}.bulk VALUES'+','.join(f'({i},{i})' for i in range(1,1025)))
    bulk=create('bulk',table=f'{db}.bulk',snapshot_batch_size=2,pause=True);snapshot_ts=bulk['checkpoint_tso']
    resume('bulk');wait(lambda:0<info('bulk')['rows_copied']<1024,'partial Kafka snapshot')
    stop(server,crash=True)
    sql(f'UPDATE {db}.bulk SET n=9999 WHERE id=1; DELETE FROM {db}.bulk WHERE id=2; ALTER TABLE {db}.bulk ADD COLUMN extra INT DEFAULT 7; INSERT INTO {db}.bulk VALUES(2000,2000,8)')
    server=launch();caught('bulk');records=dump(topic('bulk'))
    baseline=[r for r in records if r['k']['t']==1 and r['k']['ts']==snapshot_ts]
    assert {r['v']['u']['id']['v'] for r in baseline}==set(range(1,1025))
    assert any(r['v']['u']['id']['v']==1 and r['v']['u']['n']['v']==1 for r in baseline)
    assert info('bulk')['rows_copied']==1024
    for p in range(3):
        part=[r for r in records if r['partition']==p]
        first=next(i for i,r in enumerate(part) if r['k']['t']==3)
        assert all(r['k']['t']!=1 or r['k']['ts']!=snapshot_ts for r in part[first+1:])
    api('DELETE','/bulk')
    check('crash resumes the original snapshot TSO through offline DML/DDL and emits no early resolved watermark')
    # Partitioned snapshots paginate each physical partition rather than losing partition identity.
    sql(f'CREATE TABLE {db}.parts(id INT PRIMARY KEY CLUSTERED,n INT) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN(MAXVALUE)); INSERT INTO {db}.parts VALUES(1,10),(11,20)')
    create('parts',table=f'{db}.parts',snapshot_batch_size=1);caught('parts')
    records=dump(topic('parts'));data=[r for r in records if r['k']['t']==1]
    assert {r['v']['u']['id']['v'] for r in data}=={1,11} and len({r['k']['ptn'] for r in data})==2
    api('DELETE','/parts')
    check('partition snapshots preserve physical IDs across independent partition cursors')
    # Shared frontier, route expansion, table discovery, cyclic RENAME and scoped DROP DATABASE.
    sql(f'CREATE TABLE {db}.lefty(id INT PRIMARY KEY CLUSTERED,n INT); CREATE TABLE {db}.righty LIKE {db}.lefty; INSERT INTO {db}.lefty VALUES(1,111); INSERT INTO {db}.righty VALUES(2,222)')
    routes=[dict(matcher=[f'{db}.lefty',f'{db}.righty',f'{db}.new*'],topic=topic('route_{table}'))]
    create('multi',filter=dict(rules=[f'{db}.lefty',f'{db}.righty',f'{db}.new*'],case_sensitive=True),routes=routes)
    caught('multi')
    sql(f'BEGIN; INSERT INTO {db}.lefty VALUES(3,333); INSERT INTO {db}.righty VALUES(4,444); COMMIT; RENAME TABLE {db}.lefty TO {db}.tmp, {db}.righty TO {db}.lefty, {db}.tmp TO {db}.righty; CREATE TABLE {db}.newone(id INT PRIMARY KEY,n INT); INSERT INTO {db}.newone VALUES(5,555)')
    caught('multi');records=dump(topic('route_lefty'),topic('route_righty'),topic('route_newone'))
    renames=[r for r in records if r['k']['t']==2 and r['v']['t']==47]
    assert len(renames)==6 and len({r['v']['q'] for r in renames})==1,renames
    assert all('tidb_cdc.' not in r['v']['q'] for r in renames)
    assert any(r['k']['t']==1 and r['v'].get('u',{}).get('id',{}).get('v')==5 for r in records)
    check('multi-table frontier routes data and broadcasts atomic cyclic RENAME plus newly discovered table DDL')
    api('DELETE','/multi');api('DELETE',f'/{feed}')
    for name in ['kafka_topics','kafka_feeds','sink_bindings']:
        assert sql(f"SELECT COUNT(*) FROM tidb_cdc.{name} WHERE CAST(feed AS CHAR) LIKE '%{json.loads((run/'state/changefeeds.json').read_text())['controller_id']}%'",True)=='0'
    check('remove releases Kafka metadata and reservations while retaining broker topics')
    api('POST',body=dict(changefeed_id='missing',table=f'{db}.lefty',sink_uri=uri('missing','&auto-create-topic=false')),expected=400)
    assert info('missing')['checkpoint_tso'] is None
    api('DELETE','/missing')
    api('POST',body=dict(changefeed_id='oversize',table=f'{db}.lefty',sink_uri=uri('oversize','&max-message-bytes=256')),expected=201)
    wait(lambda:info('oversize')['state']=='failed','oversize event fail closed')
    assert info('oversize')['rows_copied']==0
    api('DELETE','/oversize')
    check('missing topic and oversized message fail before advancing the durable baseline')
    create('topology',table=f'{db}.lefty');caught('topology');pause('topology');old=metadata('topology')
    subprocess.run(['docker','exec',container,'/opt/bitnami/kafka/bin/kafka-topics.sh','--bootstrap-server',broker,'--alter','--topic',topic('topology'),'--partitions','4'],check=True,capture_output=True)
    api('POST','/topology/resume',expected=200)
    wait(lambda:info('topology')['state']=='failed','changed partition count rejection')
    assert metadata('topology')==old
    api('DELETE','/topology')
    check('partition expansion is rejected before reusing an existing checkpoint')
    sql(f'CREATE TABLE {db}.empty(id INT PRIMARY KEY CLUSTERED,n INT)')
    create('empty',table=f'{db}.empty',snapshot=False,routes=[dict(matcher=[f'{db}.empty'],topic=topic('route_empty'))])
    barrier=caught('empty');records=dump(topic('route_empty'))
    assert all(any(r['partition']==p and r['k']['t']==3 and r['k']['ts']>=barrier for r in records) for p in range(3))
    api('DELETE','/empty')
    check('an empty routed table with SNAPSHOT=0 receives resolved events on every partition')
    # Throttle only this private broker's Rust producer, then kill the
    # controller after a prefix of a large source transaction reached Kafka.
    sql(f'CREATE TABLE {db}.stream(id INT PRIMARY KEY CLUSTERED,payload BLOB)')
    create('stream',table=f'{db}.stream',snapshot=False,sorter=dict(memory_quota_bytes=2<<20,disk_quota_bytes=64<<20))
    caught('stream')
    config=['docker','exec',container,'/opt/bitnami/kafka/bin/kafka-configs.sh','--bootstrap-server',broker,'--alter','--entity-type','clients','--entity-name','ticdc-rs']
    subprocess.run(config+['--add-config','producer_byte_rate=131072'],check=True,capture_output=True)
    try:
        source_txn=json.loads(sql(f"BEGIN; INSERT INTO {db}.stream VALUES"+','.join(f"({i},REPEAT('K',2048))" for i in range(1,2049))+"; COMMIT; SELECT @@tidb_last_txn_info"))
        tx=source_txn['commit_ts'];partial=[]
        def first_packets():
            partial[:]=dump(topic('stream'))
            return any(r['k']['t']==1 for r in partial)
        wait(first_packets,'first acknowledged large transaction packets')
        data=[r for r in partial if r['k']['t']==1]
        assert 0<len(data)<2048 and info('stream')['checkpoint_tso']<tx,(len(data),info('stream'))
        assert all(r['k']['ts']<tx for r in partial if r['k']['t']==3)
        stop(server,crash=True)
    finally:
        subprocess.run(config+['--delete-config','producer_byte_rate'],check=True,capture_output=True)
    server=launch();caught('stream');records=dump(topic('stream'))
    data=[r for r in records if r['k']['t']==1]
    assert len(data)>2048 and {r['v']['u']['id']['v'] for r in data}==set(range(1,2049))
    assert all(r['k']['ts']==tx and base64.b64decode(r['v']['u']['payload']['v'])==b'K'*2048 for r in data)
    target=zlib.crc32((db+'stream').encode())%3
    partition=[r for r in records if r['partition']==target]
    marker=next(i for i,r in enumerate(partition) if r['k']['t']==3 and r['k']['ts']>=tx)
    assert {r['v']['u']['id']['v'] for r in partition[:marker] if r['k']['t']==1}==set(range(1,2049))
    stats=info('stream')['sorter_stats'];assert stats['max_batch_bytes']<=1<<19 and stats['peak_disk_bytes']>2<<20,stats
    api('DELETE','/stream')
    check('streams a source transaction larger than memory and replays a throttled mid-transaction crash before emitting its resolved watermark')
    # Standalone env entry point shares the same sink, snapshot and delivery path.
    env=base.copy();env.update(TABLE=f'{db}.lefty',SINK_URI=uri('standalone'))
    log=open(run/'standalone.log','w');proc=subprocess.Popen([str(root/'target/debug/ticdc-rs')],env=env,stdout=log,stderr=log);servers.append((proc,log))
    standalone=f"{json.loads((run/'state/changefeeds.json').read_text())['binding']['cluster_id']}:{db}.lefty"
    def baseline_done():
        assert proc.poll() is None,(run/'standalone.log').read_text()
        return sql(f"SELECT CAST(done AS UNSIGNED) FROM tidb_cdc.snapshots WHERE feed='{standalone}'",True)=='1'
    wait(baseline_done,'standalone Kafka snapshot');stop(proc)
    assert any(r['k']['t']==1 for r in dump(topic('standalone')))
    check('standalone SINK_URI executes the Kafka snapshot path')
finally:
    # Restore only this test-owned broker when an assertion interrupted its outage.
    subprocess.run(['docker','start',container],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    cleanup()
