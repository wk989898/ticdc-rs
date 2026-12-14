#!/usr/bin/env python3
"""Historical SQL DDL clocks in redo with Rust and unmodified Go recovery."""
from control_test import *
import hashlib
import sqlite3

binary=Path(os.environ.get('SQL_TIMESTAMP_BINARY',root/'target/debug/ticdc-rs')).resolve()
digest=hashlib.sha256(binary.read_bytes()).hexdigest()
db='timestamp_redo_'+re.sub('[^A-Za-z0-9]','_',run.name)
archive=run/'archive';uri=archive.as_uri();checks=[];commands=[]
receipt=dict(completed=False,checks=checks,commands=commands,binary_sha256=digest,target_backend=label)
base.pop('SINK_URI',None)
base.update(TZ='Asia/Shanghai',DOWNSTREAM=base['DOWNSTREAM']+'?time-zone=Asia%2FShanghai',SNAPSHOT='1',SORTER_DIR=str(run/'sorter'))
offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')

def capture():
    log=open(run/f'capture-{len(servers)}.log','w')
    proc=subprocess.Popen([str(binary),'redo','capture','--storage',uri,'--no-apply','--filter',db+'.*'],env=base,stdout=log,stderr=log)
    servers.append((proc,log));return proc

def caught(proc):
    ts=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    def ready():
        assert proc.poll() is None,(proc.returncode,run)
        try:
            with sqlite3.connect(archive/'archive.sqlite') as conn:
                row=conn.execute('SELECT json FROM state').fetchone();value=json.loads(row[0]) if row else None
            return value and value['capture']['snapshot_done'] and value['resolved']>=ts
        except sqlite3.Error:return False
    wait(ready,'timestamp redo frontier',attempts=1800)

def apply(sink=None):
    args=[str(binary),'redo','apply','--format=json','--storage',uri]
    if sink:args+=['--sink-uri',sink]
    result=subprocess.run(args,env=offline,text=True,capture_output=True,timeout=180)
    (run/f'apply-{len(commands)}.log').write_text(result.stdout+result.stderr)
    commands.append(dict(action='rust-apply',exit_code=result.returncode))
    assert result.returncode==0,(result.stderr[-4000:],run)

def rows(target=False,fields='id,n,CAST(literal_ts AS CHAR),CAST(wall AS CHAR),CAST(stamp AS CHAR)'):
    return sql(f"SET time_zone='+00:00';SELECT {fields} FROM {db}.t ORDER BY id",target)

def verify():
    source,target=rows(),rows(True);assert source==target,(source,target,run)
    # MySQL I_S retains the creation-zone spelling of TIMESTAMP defaults.
    # SHOW CREATE follows the session zone; also probe actual DEFAULT insertion.
    defaults=[];inserted=[]
    for target in [False,True]:
        ddl=sql(f"SET time_zone='+00:00';SHOW CREATE TABLE {db}.t",target)
        match=re.search(r"`literal_ts`.*?DEFAULT '([^']+)'",ddl)
        assert match,(ddl,run)
        defaults.append(match[1])
        inserted.append(sql(f"SET time_zone='+00:00';BEGIN;INSERT INTO {db}.t(id,n) VALUES(2147483647,99);SELECT CAST(literal_ts AS CHAR) FROM {db}.t WHERE id=2147483647;ROLLBACK",target))
    assert defaults[0]==defaults[1]==inserted[0]==inserted[1],(defaults,inserted,run)
    receipt.setdefault('literal_default_proofs',[]).append(dict(utc_show_create=defaults,utc_inserted_defaults=inserted))

def check(text):checks.append(text);print('PASS:',label,'redo SQL timestamp',text,flush=True)

try:
    print('SQL timestamp redo artifacts:',run,flush=True)
    sql(f"SET time_zone='Asia/Shanghai';CREATE DATABASE {db};CREATE TABLE {db}.t(id INT PRIMARY KEY,n INT,literal_ts TIMESTAMP(6) DEFAULT '2001-09-09 09:46:00.123456');INSERT INTO {db}.t(id,n) VALUES(1,10),(2,20)")
    proc=capture();caught(proc);stop(proc);apply()
    assert rows(fields='id,n,CAST(literal_ts AS CHAR)')==rows(True,fields='id,n,CAST(literal_ts AS CHAR)')
    check('offline snapshot replay uses the named sink zone for literal TIMESTAMP DDL and UTC row values')

    sql(f"SET time_zone='Asia/Shanghai';SET @@timestamp=1000000000.123456;ALTER TABLE {db}.t ADD wall DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6),ADD stamp TIMESTAMP(6) DEFAULT CURRENT_TIMESTAMP(6)")
    proc=capture();caught(proc);stop(proc);apply(base['DOWNSTREAM'].split('?')[0]);verify()
    assert sql(f'SELECT CAST(wall AS CHAR) FROM {db}.t WHERE id=1',True)=='2001-09-09 09:46:40.123456'
    check('reopened capture preserves its recorded zone and OriginDefaultValue when offline recovery uses a UTC sink, backfilling mixed DATETIME/TIMESTAMP from the source instant')

    sql(f"SET time_zone='Asia/Shanghai';SET @@timestamp=1000000001.654321;ALTER TABLE {db}.t ALTER COLUMN literal_ts SET DEFAULT '2003-04-05 06:07:08.654321';INSERT INTO {db}.t(id,n) VALUES(3,30)")
    proc=capture();caught(proc);stop(proc);apply();verify()
    check('subsequent literal-default ALTER and DML keep their source schema and values after the prior replay clock is cleared')

    receipt['completed']=True
finally:
    cleanup()
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==digest,
                   owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
