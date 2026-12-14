#!/usr/bin/env python3
"""Real TiKV -> Kafka Canal-JSON, including durable progress and crash windows."""
from control_test import *
import base64
import zlib

broker=os.environ['KAFKA_BROKERS'];container=os.environ['KAFKA_CONTAINER']
stamp=run.name.replace('.','_');db='canal_'+stamp
trigger=None
def topic(name):return stamp+'_'+name
def uri(name,options=''):return f'kafka://{broker}/{topic(name)}?protocol=canal-json&partition-num=3'+options
def check(text):print(f'PASS: {label} Canal-JSON {text}',flush=True)
def caught(id):
    ts=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        state=info(id);assert state['state']!='failed',state
        return state['snapshot_done'] and state['checkpoint_tso']>=ts
    wait(ready,id+' acknowledged checkpoint');return ts
def dump(*topics):
    result=subprocess.run([str(root/'target/debug/examples/kafka-dump'),broker,','.join(topics)],capture_output=True,text=True,timeout=40)
    assert result.returncode==0,result.stderr
    records=[json.loads(line) for line in result.stdout.splitlines()]
    (run/'last-records.json').write_text(json.dumps(records))
    for record in records:
        assert base64.b64decode(record['key'])==b''
        record['m']=json.loads(base64.b64decode(record['value']))
        for row in (record['m']['data'] or [])+(record['m']['old'] or []):
            assert all(v is None or isinstance(v,str) for v in row.values()),row
    return records
def data(records):return [r for r in records if r['m']['type'] in ['INSERT','UPDATE','DELETE']]
def create(id,**kwargs):return api('POST',body=dict(changefeed_id=id,sink_uri=uri(id),**kwargs),expected=201)
def ext(id,**kwargs):return api('POST',body=dict(changefeed_id=id,sink_uri=uri(id,'&enable-tidb-extension=true&content-compatible=true&only-output-updated-columns=false'),**kwargs),expected=201)

try:
    print(f'Canal-JSON integration artifacts: {run}',flush=True)
    base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
    server=launch()
    sql(f"CREATE DATABASE {db}; CREATE TABLE {db}.a(id BIGINT PRIMARY KEY CLUSTERED,n BIGINT,u BIGINT UNSIGNED,d DECIMAL(65,30),f FLOAT,b BLOB,v VARBINARY(20),txt LONGTEXT,j JSON,tm TIME(6),ts TIMESTAMP(6),e ENUM('a','b'),s SET('a','b'),bits BIT(8),g BIGINT AS(n+1) STORED,virt BIGINT AS(n+2) VIRTUAL)")
    binary=bytes(range(256))
    sql(f"SET time_zone='+00:00'; INSERT INTO {db}.a(id,n,u,d,f,b,v,txt,j,tm,ts,e,s,bits) VALUES(1,7,18446744073709551615,12345678901234567890123456789012345.123456789012345678901234567890,0.1,X'{binary.hex()}',X'00FF275C','中文',JSON_OBJECT('double',1e0),'-12:34:56.123456','2001-02-03 04:05:06.123456','b','a,b',255)")
    create('plain',table=f'{db}.a');caught('plain')
    records=dump(topic('plain'));rows=data(records);assert len(rows)==1,rows
    m=rows[0]['m'];v=m['data'][0]
    assert v['b'].encode('latin1')==binary and v['v'].encode('latin1')==bytes.fromhex('00ff275c')
    assert v['u']=='18446744073709551615' and v['d']=='12345678901234567890123456789012345.123456789012345678901234567890'
    assert v['txt']=='中文' and v['f']=='0.1' and v['tm']=='-12:34:56.123456' and v['ts']=='2001-02-03 04:05:06.123456'
    assert v['e']=='2' and v['s']=='3' and v['bits']=='255' and v['g']=='8' and 'virt' not in v
    assert m['sqlType']['u']==3 and m['sqlType']['b']==2004 and m['sqlType']['txt']==2005 and m['pkNames']==['id']
    assert isinstance(json.loads(v['j'])['double'],float)
    assert all('_tidb' not in r['m'] and r['m']['type']!='TIDB_WATERMARK' for r in records)
    assert rows[0]['partition']==zlib.crc32((db+'a').encode())%3
    assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}'",True)=='0'
    check('snapshot emits string/null values, all 256 Latin-1 bytes, precise numerics and temporal values, generated columns and bootstrap DDL without extensions or shadow SQL tables')
    sql(f'UPDATE {db}.a SET n=9,txt=NULL WHERE id=1; DELETE FROM {db}.a WHERE id=1; INSERT INTO {db}.a(id,n) VALUES(2,12)')
    caught('plain');records=dump(topic('plain'))
    updated=next(r['m'] for r in records if r['m']['type']=='UPDATE')
    assert updated['old'][0]['n']=='7' and updated['old'][0]['txt']=='中文' and updated['data'][0]['txt'] is None
    assert len(updated['old'][0])==len(updated['data'][0])
    deleted=next(r['m'] for r in records if r['m']['type']=='DELETE')
    assert deleted['data'][0]['n']=='9' and deleted['old'] is None
    check('CDC preserves full UPDATE old values and DELETE data with NULL transitions and table partition dispatch')
    ext('extended',table=f'{db}.a');caught('extended');records=dump(topic('extended'))
    m=data(records)[0]['m'];assert m['mysqlType']['d']=='decimal(65,30)' and m['mysqlType']['tm']=='time(6)'
    assert m['mysqlType']['e']=="enum('a','b')" and m['mysqlType']['id']=='bigint(20)'
    assert m['_tidb']['commitTs']==int(metadata('extended','ts','snapshots'))
    for p in range(3):assert any(r['partition']==p and r['m']['type']=='TIDB_WATERMARK' for r in records)
    api('POST','/extended/pause');sql(f'ALTER TABLE {db}.a ADD COLUMN extra INT DEFAULT 7; UPDATE {db}.a SET n=14,extra=11 WHERE id=2')
    api('POST','/extended/resume');caught('extended');records=dump(topic('extended'))
    alter=next(r['m'] for r in records if r['m']['type']=='ALTER')
    update=next(r['m'] for r in records if r['m']['type']=='UPDATE')
    assert set(update['old'][0])=={'n','extra','g'} and update['data'][0]['extra']=='11',update
    assert update['_tidb']['commitTs']>alter['_tidb']['commitTs']
    assert all(r['m']['es']==next(iter(r['m']['_tidb'].values()))>>18 for r in records)
    check('content-compatible forces changed old columns and full mysqlType while TiDB extensions preserve exact DDL/data TSOs and all-partition watermarks')
    sql(f'CREATE TABLE {db}.partial(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {db}.partial VALUES '+','.join(f'({i},{i})' for i in range(1,1025)))
    ext('partial',table=f'{db}.partial',snapshot_batch_size=1,pause=True)
    baseline=info('partial')['checkpoint_tso'];api('POST','/partial/resume')
    wait(lambda:0<info('partial')['rows_copied']<1024,'partial Canal snapshot')
    stop(server,crash=True)
    sql(f'ALTER TABLE {db}.partial ADD COLUMN extra INT DEFAULT 7; UPDATE {db}.partial SET n=77 WHERE id=1; DELETE FROM {db}.partial WHERE id=2; INSERT INTO {db}.partial VALUES(1025,1025,11)')
    server=launch();caught('partial');records=dump(topic('partial'))
    baseline_rows=[r['m'] for r in data(records) if r['m']['_tidb']['commitTs']==baseline]
    assert {int(r['data'][0]['id']) for r in baseline_rows}==set(range(1,1025))
    assert any(r['m']['type']=='UPDATE' and r['m']['data'][0]['n']=='77' for r in records)
    assert any(r['m']['type']=='DELETE' and r['m']['data'][0]['id']=='2' for r in records)
    assert any(r['m']['type']=='INSERT' and r['m']['data'][0]['id']=='1025' for r in records)
    api('POST','/partial/pause')
    check('kill/restart resumes the original 1024-row snapshot TSO and cursor, then replays offline DDL and DML')
    caught('extended');subprocess.run(['docker','stop','-t','10',container],check=True,stdout=subprocess.DEVNULL)
    time.sleep(1);old=int(metadata('extended'));sql(f'INSERT INTO {db}.a(id,n) VALUES(3,17)')
    time.sleep(12);assert int(metadata('extended'))==old
    subprocess.run(['docker','start',container],check=True,stdout=subprocess.DEVNULL)
    caught('extended');records=dump(topic('extended'))
    assert any(r['m']['type']=='INSERT' and r['m']['data'][0]['id']=='3' for r in records)
    check('broker outage prevents checkpoint advancement and replays from durable progress after recovery')
    if is_mysql:
        api('POST','/extended/pause')
        txn=json.loads(sql(f'BEGIN; INSERT INTO {db}.a(id,n) VALUES(31,123); COMMIT; SELECT @@tidb_last_txn_info'));commit=txn['commit_ts']
        gate='canal_gate_'+stamp;held_log=open(run/'gate.log','w+');env=os.environ.copy();env['MYSQL_PWD']='ticdc-rs-demo'
        held=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',f"SELECT CONNECTION_ID(); SELECT GET_LOCK('{gate}',0); SELECT SLEEP(120)"],env=env,stdout=held_log,stderr=held_log);locks.append((held,held_log))
        def ready():
            held_log.seek(0);line=held_log.readline().strip()
            return line.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={line} AND INFO='SELECT SLEEP(120)'",True)=='1'
        wait(ready,'Canal checkpoint gate');held_log.seek(0);connection=int(held_log.readline());lock_connections.append(connection)
        trigger='tidb_cdc.canal_gate'
        sql(f"CREATE TRIGGER {trigger} BEFORE UPDATE ON tidb_cdc.checkpoints FOR EACH ROW DO IF(NEW.feed='{key('extended')}' AND NEW.ts>={commit},GET_LOCK('{gate}',60),0)",True)
        api('POST','/extended/resume')
        wait(lambda:sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE INFO LIKE '%GET_LOCK%{gate}%' AND ID!={connection} AND ID!=CONNECTION_ID()",True)!='0','Canal acknowledgement before checkpoint')
        assert int(metadata('extended'))<commit
        acked=dump(topic('extended'));assert any(r['m']['type']=='INSERT' and r['m']['_tidb']['commitTs']==commit for r in acked)
        assert any(r['m']['type']=='TIDB_WATERMARK' and r['m']['_tidb']['watermarkTs']>=commit for r in acked)
        stop(server,crash=True);unlock(connection,held);sql(f'DROP TRIGGER {trigger}',True);trigger=None
        server=launch();caught('extended');records=dump(topic('extended'))
        copies=[r['m'] for r in records if r['m']['type']=='INSERT' and r['m']['_tidb']['commitTs']==commit]
        assert len(copies)>=2 and len({json.dumps({k:v for k,v in m.items() if k!='ts'},sort_keys=True) for m in copies})==1
        check('crash after broker acknowledgement and watermark replays identical logical data from the older SQL checkpoint')
    sql(f'CREATE TABLE {db}.large(id INT PRIMARY KEY CLUSTERED,v LONGTEXT)')
    api('POST',body=dict(changefeed_id='large',table=f'{db}.large',sink_uri=uri('large','&enable-tidb-extension=true&max-message-bytes=1600'),snapshot=False),expected=201)
    caught('large');txn=json.loads(sql(f"BEGIN; INSERT INTO {db}.large VALUES(1,REPEAT('x',5000)); COMMIT; SELECT @@tidb_last_txn_info"))
    wait(lambda:info('large')['state']=='failed','oversized Canal message failure')
    assert int(metadata('large'))<txn['commit_ts'] and 'max-message-bytes' in info('large')['error']
    assert not any(r['m']['type']=='INSERT' or r['m'].get('_tidb',{}).get('watermarkTs',0)>=txn['commit_ts'] for r in dump(topic('large')))
    sql(f'INSERT INTO {db}.a(id,n) VALUES(98,98)');caught('extended')
    api('DELETE','/large')
    check('oversized messages fail without acknowledging data or progress while independent feeds continue')
    sql(f'CREATE TABLE {db}.b(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {db}.b VALUES(1,42)')
    routes=[dict(matcher=[f'{db}.*'],topic=topic('{schema}_{table}'))]
    ext('routed',filter=dict(rules=[f'{db}.a',f'{db}.b'],case_sensitive=True),routes=routes);caught('routed')
    a,b=topic(db+'_a'),topic(db+'_b');api('POST','/routed/pause')
    sql(f'RENAME TABLE {db}.a TO {db}.tmp,{db}.b TO {db}.a,{db}.tmp TO {db}.b')
    api('POST','/routed/resume');caught('routed');records=dump(a,b)
    renames=[r for r in records if r['m']['type']=='RENAME'];assert len(renames)==6
    assert {r['topic'] for r in renames}=={a,b} and len({r['m']['sql'] for r in renames})==1
    assert all('_ticdc_rs_rename_' in r['m']['sql'] for r in renames)
    check('multi-table routes and cyclic RENAME broadcast one atomic DDL to every affected partition')
    for id in ['plain','extended','partial','routed']:api('DELETE','/'+id)
    sql(f"CREATE TABLE {db}.key_common(c VARCHAR(20),id BIGINT,n INT,PRIMARY KEY(id,c) CLUSTERED); INSERT INTO {db}.key_common VALUES('中文',1,7); CREATE TABLE {db}.key_unique(id BIGINT NOT NULL,n INT,UNIQUE KEY uk(id)); INSERT INTO {db}.key_unique VALUES(1,9)")
    ext('keys',filter=dict(rules=[f'{db}.key_*'],case_sensitive=True));caught('keys')
    records=data(dump(topic('keys')))
    assert next(r['m'] for r in records if r['m']['table']=='key_common')['pkNames']==['c','id']
    assert next(r['m'] for r in records if r['m']['table']=='key_unique')['pkNames']==[]
    sql(f"UPDATE {db}.key_common SET c='after',n=11; UPDATE {db}.key_unique SET id=2,n=13")
    caught('keys');records=data(dump(topic('keys')))
    common=[r['m'] for r in records if r['m']['table']=='key_common']
    assert all(m['pkNames']==['c','id'] for m in common)
    # Changing a clustered key changes the TiKV record key: DELETE + INSERT.
    assert any(m['type']=='DELETE' and m['data'][0]['c']=='中文' for m in common)
    assert any(m['type']=='INSERT' and m['data'][0]['c']=='after' for m in common)
    unique=[r['m'] for r in records if r['m']['table']=='key_unique']
    assert all(m['pkNames']==[] for m in unique)
    # An implicit UNIQUE changes in place at its stable hidden row ID.
    assert any(m['type']=='UPDATE' and m['data'][0]['id']=='2' and m['old'][0]['id']=='1' for m in unique)
    api('DELETE','/keys')
    check('composite primary names use schema order and implicit non-null UNIQUE keys emit an empty pkNames array through snapshot and CDC')
finally:
    if trigger:
        try:sql(f'DROP TRIGGER IF EXISTS {trigger}',True)
        except Exception:pass
    cleanup()
