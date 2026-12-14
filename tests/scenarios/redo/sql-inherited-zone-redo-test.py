#!/usr/bin/env python3
"""UTC Rust redo extensions retain their format across replay session changes."""
import shared_sql_target as target
target.start()
from control_test import *
import hashlib
import sqlite3

consumer=Path(os.environ.get('SQL_ZONE_BINARY',root/'target/debug/ticdc-rs')).resolve()
producer=Path(os.environ.get('SQL_ZONE_CAPTURE_BINARY',consumer)).resolve()
checks=[];commands=[];archive=run/'archive';db='inherited_redo_'+re.sub('[^A-Za-z0-9]','_',run.name)
receipt=dict(completed=False,checks=checks,commands=commands,binary_sha256=hashlib.sha256(consumer.read_bytes()).hexdigest(),producer_sha256=hashlib.sha256(producer.read_bytes()).hexdigest())
capture_env=dict(base,TZ='UTC',SNAPSHOT='1',SORTER_DIR=str(run/'sorter'))
offline=dict(base,TZ='Asia/Shanghai',UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')

def check(text):checks.append(text);print('PASS:',label,'inherited SQL zone redo',text,flush=True)
def capture():
    log=open(run/f'capture-{len(servers)}.log','w')
    proc=subprocess.Popen([str(producer),'redo','capture','--storage',archive.as_uri(),'--no-apply','--filter',db+'.*'],env=capture_env,stdout=log,stderr=log)
    servers.append((proc,log));ts=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    def ready():
        assert proc.poll() is None,(proc.returncode,run)
        try:
            with sqlite3.connect(archive/'archive.sqlite') as c:meta=json.loads(c.execute('SELECT json FROM state').fetchone()[0])
            return meta['capture']['snapshot_done'] and meta['resolved']>=ts
        except (sqlite3.Error,TypeError):return False
    wait(ready,'UTC-extension archive frontier',attempts=1800);stop(proc)
    with sqlite3.connect(archive/'archive.sqlite') as c:meta=json.loads(c.execute('SELECT json FROM state').fetchone()[0])
    assert meta['capture'].get('native_timezone') is None,meta
    receipt['archive_capture']=meta['capture']
def apply():
    result=subprocess.run([str(consumer),'redo','apply','--storage',archive.as_uri(),'--sink-uri',base['DOWNSTREAM']],env=offline,text=True,capture_output=True,timeout=180)
    log=run/f'apply-{len(commands)}.log';log.write_text(result.stdout+result.stderr)
    commands.append(dict(exit_code=result.returncode,log=str(log)));assert result.returncode==0,(result.stderr[-4000:],run)
def same(fields):
    query=f"SET time_zone='+00:00';SELECT {fields} FROM {db}.t ORDER BY id"
    left,right=sql(query),sql(query,True);assert left==right,(left,right,run);return right

try:
    print('Inherited SQL zone redo artifacts:',run,flush=True)
    sql("SET GLOBAL time_zone='+08:00'",True)
    sql(f"SET time_zone='Asia/Shanghai';CREATE DATABASE {db};CREATE TABLE {db}.t(id INT PRIMARY KEY,n INT,stamp TIMESTAMP(6) DEFAULT '2001-09-09 09:46:00.123456');INSERT INTO {db}.t(id,n) VALUES(1,10),(2,20)")
    capture();apply();same('id,n,CAST(stamp AS CHAR)')
    check('a UTC-format Rust archive replays literal TIMESTAMP defaults and rows in an Asia/Shanghai process with an inherited +08:00 target')
    sql(f"SET time_zone='Asia/Shanghai';SET @@timestamp=1000000000.123456;ALTER TABLE {db}.t ADD d DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6)")
    capture();apply();receipt['ddl_rows']=same('id,n,CAST(stamp AS CHAR),CAST(d AS CHAR)')
    assert sql(f'SELECT CAST(d AS CHAR) FROM {db}.t WHERE id=1',True)=='2001-09-09 09:46:40.123456'
    check('reopening the original capture and replaying historical DDL keeps the UTC extension clock instead of reinterpreting it in the newly inherited target session')
    apply();same('id,n,CAST(stamp AS CHAR),CAST(d AS CHAR)')
    check('a second independent replay retains the acknowledged archive progress')
    receipt['completed']=True
finally:
    cleanup();target.stop()
    receipt.update(binary_unchanged=hashlib.sha256(consumer.read_bytes()).hexdigest()==receipt['binary_sha256'],producer_unchanged=hashlib.sha256(producer.read_bytes()).hexdigest()==receipt['producer_sha256'],owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)
