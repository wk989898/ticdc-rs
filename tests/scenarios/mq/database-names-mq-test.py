#!/usr/bin/env python3
"""Verify original schema names in real Kafka Canal JSON DDL and row events."""
from control_test import *
import hashlib

binary=Path(os.environ.get('DATABASE_NAMES_BINARY',root/'target/debug/ticdc-rs')).resolve()
dump=Path(os.environ.get('DATABASE_NAMES_KAFKA_DUMP',root/'target/debug/examples/kafka-dump')).resolve()
digest=hashlib.sha256(binary.read_bytes()).hexdigest()
stem='names_'+re.sub('[^A-Za-z0-9]','_',run.name)
src,dst=stem+'_MiXeD_库',stem+'_Other_É'
recreated=stem+'_MIXED_库'
broker=os.environ['KAFKA_BROKERS'];topic=stem
sink=f'kafka://{broker}/{topic}?protocol=canal-json&enable-tidb-extension=true&partition-num=3'
checks=[];receipt=dict(completed=False,checks=checks,binary_sha256=digest,dump_sha256=hashlib.sha256(dump.read_bytes()).hexdigest())

def caught():
    ts=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    def ready():
        state=info('main');assert state['state']!='failed',(state,run)
        return state['snapshot_done'] and state['checkpoint_tso']>=ts
    wait(ready,'original-name Kafka source barrier',attempts=1800)

def records():
    result=subprocess.run([str(dump),broker,topic],capture_output=True,text=True,timeout=90)
    assert result.returncode==0,(result.stderr,run)
    rows=[json.loads(base64.b64decode(json.loads(line)['value'])) for line in result.stdout.splitlines()]
    (run/'last-records.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2)+'\n')
    assert all(row['database'] in [src,dst,recreated] for row in rows if row.get('database')),rows
    return rows

def has(rows,db,table,id,n):
    return any(row['database']==db and row['table']==table and row['type'] in ['INSERT','UPDATE']
               and any(v['id']==str(id) and v['n']==str(n) for v in row.get('data') or []) for row in rows)

def check(text):checks.append(text);print('PASS: Kafka database names',text,flush=True)

try:
    print('Database-name Kafka artifacts:',run,flush=True)
    server=launch(binary=binary)
    api('POST',body=dict(changefeed_id='main',sink_uri=sink,filter=dict(rules=[src+'.*',dst+'.*',recreated+'.*']),snapshot=False),expected=201)
    sql(f'CREATE DATABASE `{src}`;CREATE DATABASE `{dst}`;'
        f'CREATE TABLE `{src}`.Keep(id INT PRIMARY KEY,n INT);INSERT INTO `{src}`.Keep VALUES(1,10)')
    caught();rows=records()
    assert has(rows,src,'Keep',1,10)
    assert any(r['database']==src and r['isDdl'] and r['type']=='CREATE' and r['table']=='Keep' for r in rows)
    assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema IN('{src}','{dst}')",True)=='0'
    check('case-sensitive discovery publishes original database names in real CREATE and row records without SQL shadow tables')

    sql(f'RENAME TABLE `{src}`.Keep TO `{dst}`.Moved;UPDATE `{dst}`.Moved SET n=11;'
        f'CREATE TABLE `{src}`.A(id INT PRIMARY KEY,n INT);CREATE TABLE `{dst}`.B(id INT PRIMARY KEY,n INT);'
        f'INSERT INTO `{src}`.A VALUES(2,20);INSERT INTO `{dst}`.B VALUES(3,30);'
        f'RENAME TABLE `{src}`.A TO `{dst}`.A2,`{dst}`.B TO `{src}`.B2;'
        f'UPDATE `{dst}`.A2 SET n=21;UPDATE `{src}`.B2 SET n=31')
    caught();rows=records()
    assert has(rows,dst,'Moved',1,11) and has(rows,dst,'A2',2,21) and has(rows,src,'B2',3,31)
    renames=[r for r in rows if r['isDdl'] and r['type']=='RENAME']
    assert len(renames)>=2 and any(dst in r['sql'] for r in renames),renames
    check('single and multi-table cross-database RENAME publish original identifiers before rows at the new names')

    api('POST','/main/pause');stop(server,crash=True)
    sql(f'CREATE TABLE `{dst}`.Offline(id INT PRIMARY KEY,n INT);INSERT INTO `{dst}`.Offline VALUES(4,40);'
        f'DROP DATABASE `{src}`;CREATE DATABASE `{recreated}`;'
        f'CREATE TABLE `{recreated}`.Fresh(id INT PRIMARY KEY,n INT);INSERT INTO `{recreated}`.Fresh VALUES(5,50)')
    server=launch(binary=binary);api('POST','/main/resume');caught();rows=records()
    assert has(rows,dst,'Offline',4,40) and has(rows,recreated,'Fresh',5,50)
    assert info('main')['rows_copied']==0
    check('restart replays offline DDL and source database replacement with the new original name and no snapshot replay')
    api('DELETE','/main');receipt['completed']=True
finally:
    cleanup()
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==digest,
                   owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
