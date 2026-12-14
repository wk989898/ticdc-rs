#!/usr/bin/env python3
"""Original database names in native redo records and offline SQL recovery."""
from control_test import *
import hashlib
import sqlite3

binary=Path(os.environ.get('DATABASE_NAMES_BINARY',root/'target/debug/ticdc-rs')).resolve()
digest=hashlib.sha256(binary.read_bytes()).hexdigest()
stem='names_'+re.sub('[^A-Za-z0-9]','_',run.name)
src,dst=stem+'_MiXeD_库',stem+'_Other_É'
recreated=stem+'_MIXED_库'
archive=run/'archive';uri=archive.as_uri();checks=[];commands=[]
receipt=dict(completed=False,checks=checks,commands=commands,binary_sha256=digest,target_backend=label)
base.pop('SINK_URI',None)
base.update(SNAPSHOT='1',SORTER_DIR=str(run/'sorter'))
offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')

def capture():
    log=open(run/f'capture-{len(servers)}.log','w')
    args=[str(binary),'redo','capture','--storage',uri,'--no-apply']
    for name in [src,dst,recreated]:args+=['--filter',name+'.*']
    proc=subprocess.Popen(args,env=base,stdout=log,stderr=log);servers.append((proc,log));return proc

def caught(proc):
    ts=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    def ready():
        assert proc.poll() is None,(proc.returncode,run)
        try:
            with sqlite3.connect(archive/'archive.sqlite') as db:
                row=db.execute('SELECT json FROM state').fetchone()
                value=json.loads(row[0]) if row else None
            return value and value['capture']['snapshot_done'] and value['resolved']>=ts
        except sqlite3.Error:return False
    wait(ready,'original-name redo source barrier',attempts=1800)

def apply():
    result=subprocess.run([str(binary),'redo','apply','--format=json','--storage',uri],env=offline,text=True,capture_output=True,timeout=180)
    commands.append(dict(action='rust-apply',exit_code=result.returncode))
    (run/f'apply-{len(commands)}.log').write_text(result.stdout+result.stderr)
    assert result.returncode==0,(result.stderr[-4000:],run)

def same(db,table):
    query=f'SELECT * FROM `{db}`.`{table}` ORDER BY id'
    assert sql(query)==sql(query,True),(query,run)

def verify():
    same(dst,'Moved');same(src,'B2');same(dst,'A2');same(dst,'Offline')
    assert sql(f"SELECT COUNT(*) FROM information_schema.schemata WHERE BINARY schema_name IN('{src.lower()}','{dst.lower()}')",True)=='0'

def check(text):checks.append(text);print('PASS:',label,'redo database names',text,flush=True)

try:
    print('Database-name redo artifacts:',run,flush=True)
    proc=capture();caught(proc)
    sql(f'CREATE DATABASE `{src}`;CREATE DATABASE `{dst}`;'
        f'CREATE TABLE `{src}`.Keep(id INT PRIMARY KEY,n INT);INSERT INTO `{src}`.Keep VALUES(1,10),(2,20)')
    caught(proc);stop(proc);apply();same(src,'Keep')
    check('incremental CREATE records retain original database names through case-sensitive filters and offline SQL application')

    sql(f'RENAME TABLE `{src}`.Keep TO `{dst}`.Moved;UPDATE `{dst}`.Moved SET n=21 WHERE id=2;'
        f'CREATE TABLE `{src}`.A(id INT PRIMARY KEY,n INT);CREATE TABLE `{dst}`.B(id INT PRIMARY KEY,n INT);'
        f'INSERT INTO `{src}`.A VALUES(3,30);INSERT INTO `{dst}`.B VALUES(4,40);'
        f'RENAME TABLE `{src}`.A TO `{dst}`.A2,`{dst}`.B TO `{src}`.B2;'
        f'CREATE TABLE `{dst}`.Offline(id INT PRIMARY KEY,n INT);INSERT INTO `{dst}`.Offline VALUES(5,50)')
    proc=capture();caught(proc);stop(proc);apply();verify()
    check('reopened capture resolves offline single and multi-table cross-database renames before encoding native redo records')


    sql(f'DROP DATABASE `{src}`;CREATE DATABASE `{recreated}`;'
        f'CREATE TABLE `{recreated}`.Fresh(id INT PRIMARY KEY,n INT);INSERT INTO `{recreated}`.Fresh VALUES(7,70)')
    proc=capture();caught(proc);stop(proc);apply();same(recreated,'Fresh');same(dst,'Moved')
    check('offline DROP and same-name CREATE replace the cached schema ID and spelling before subsequent table data')
    receipt['completed']=True
finally:
    cleanup()
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==digest,
                   owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
