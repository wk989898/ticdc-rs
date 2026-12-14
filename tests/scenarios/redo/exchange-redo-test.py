#!/usr/bin/env python3
"""Atomic two-table redo EXCHANGE, offline proofs, recovery and cold S3 replay."""
from force_test import *
import sqlite3,shutil
base.pop('SINK_URI',None);base.pop('FORCE_REPLICATE',None)
base.update(SNAPSHOT='1',SNAPSHOT_BATCH_SIZE='2',SORTER_DIR=str(run/'sorter'),SORTER_MEMORY_QUOTA_BYTES=str(2<<20),REDO_CACHE_DIR=str(run/'writer-cache'))
is_s3=os.environ.get('EXCHANGE_STORAGE_KIND')=='s3';kind='S3' if is_s3 else 'file'
db='exchange_redo_'+run.name.replace('.','_').replace('-','_')+'_Mixed_É';archive=run/'archive'
if is_s3:
    from s3_test import Storage
    store=Storage(os.environ['S3_TEST_ENDPOINT'],os.environ['S3_TEST_BUCKET'],os.environ['AWS_ACCESS_KEY_ID'],os.environ['AWS_SECRET_ACCESS_KEY'])
def location():return store.uri('exchange/'+run.name+'/'+archive.name) if is_s3 else archive.as_uri()
def check(text):print(f'PASS: {label} EXCHANGE redo {kind} {text}',flush=True)
def meta():
    if is_s3:return store.meta(location())
    with sqlite3.connect(archive/'archive.sqlite') as c:row=c.execute('SELECT json FROM state WHERE id=1').fetchone()
    return json.loads(row[0]) if row else None
def capture(rule):
    log=open(run/f'capture-{len(servers)}.log','w')
    proc=subprocess.Popen([str(root/'target/debug/ticdc-rs'),'redo','capture','--storage',location(),'--filter',rule,'--no-apply'],env=base,stdout=log,stderr=log)
    servers.append((proc,log));return proc
def captured(proc):
    barrier=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def done():
        assert proc.poll() is None,(proc.returncode,run)
        try:
            m=meta();return m and m['capture']['snapshot_done'] and m['resolved']>=barrier
        except Exception:return False
    wait(done,'complete EXCHANGE archive',attempts=1800)
def cold():
    if is_s3:
        shutil.rmtree(run/'writer-cache',ignore_errors=True);shutil.rmtree(run/'reader-cache',ignore_errors=True)
def apply(error=None,until=None):
    offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1',REDO_CACHE_DIR=str(run/'reader-cache'))
    args=[str(root/'target/debug/ticdc-rs'),'redo','apply','--format=json','--storage',location(),'--downstream-uri',base['DOWNSTREAM']]
    if until is not None:args+=['--until-ts',str(until)]
    p=subprocess.run(args,env=offline,text=True,capture_output=True,timeout=180)
    (run/f'apply-{time.time_ns()}.log').write_text(p.stdout+p.stderr)
    if error:assert p.returncode!=0 and error in p.stderr,(p.returncode,p.stderr,run)
    else:assert p.returncode==0,(p.returncode,p.stderr,run)
def cp():return int(sql(f"SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id='{meta()['id']}'",True))
def create(prefix):
    pt,nt=db+'.'+prefix+'_pt',db+'.'+prefix+'_nt'
    sql(f"CREATE TABLE {pt}(id INT PRIMARY KEY,n INT,s VARCHAR(30)) COLLATE utf8mb4_bin PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE); CREATE TABLE {nt} LIKE {pt}; ALTER TABLE {nt} REMOVE PARTITIONING; INSERT INTO {pt} VALUES(1,1,'part'),(20,20,'other'); INSERT INTO {nt} VALUES(2,2,'normal')")
    return pt,nt
try:
    print(f'EXCHANGE redo {kind} artifacts: {run}',flush=True);sql(f'CREATE DATABASE {db}')
    pt,nt=create('a');proc=capture(db+'.a_*');captured(proc);baseline=meta()['capture']['baseline']
    sql(f"ALTER TABLE {pt} EXCHANGE PARTITION p0 WITH TABLE {nt}; UPDATE {pt} SET n=12 WHERE id=2; UPDATE {nt} SET n=11 WHERE id=1; ALTER TABLE {pt} EXCHANGE PARTITION p0 WITH TABLE {nt}")
    captured(proc);stop(proc)
    if not is_s3:
        with sqlite3.connect(archive/'archive.sqlite') as c:assert c.execute('SELECT COUNT(*) FROM events WHERE kind=1').fetchone()[0]==5
    check('each exchange publishes one complete two-table DDL with bounded typed proofs and no invented row DML')
    cold();apply(until=baseline);sql(f'UPDATE {pt} SET n=-99 WHERE id=1',True)
    cold();apply('DDL derived-value');old=cp();pending=int(sql(f"SELECT ts FROM tidb_cdc.redo_pending WHERE id='{meta()['id']}'",True));assert old<pending
    assert sql(f'SELECT id,n FROM {nt}',True)=='1\t-99'
    assert sql(f"SELECT ts FROM tidb_cdc.exchange_intents WHERE feed='redo:managed:{meta()['id']}'",True)==str(pending)
    check('offline replay detects ordinary row drift after native commit and retains both the original redo checkpoint and physical witness')
    cold();apply('DDL derived-value');assert cp()==old and sql(f'SELECT id,n FROM {nt}',True)=='1\t-99'
    check('a fresh offline process recognizes the committed swap and cannot silently exchange the tables a second time')
    sql(f'UPDATE {nt} SET n=1 WHERE id=1',True);cold();apply();compare(pt,'id,n,HEX(s)');compare(nt,'id,n,HEX(s)');assert cp()==meta()['resolved']
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.exchange_intents WHERE feed='redo:managed:{meta()['id']}'",True)=='0'
    check('repairing target data resumes the same intent, both later DML subscriptions and the second exchange without source access')
    first=cp();cold();apply();assert cp()==first
    if is_s3:assert not store.root(location())['readers']
    check('completed replay is idempotent after cache deletion and leaves no unfinished identity intent or S3 reader pin')
    archive=run/'outside';pt,nt=create('outside');sql(f'DELETE FROM {nt}; INSERT INTO {nt} VALUES '+','.join(f"({i},{i},'outside')" for i in range(30,630)))
    proc=capture(db+'.outside_*');captured(proc)
    sql(f'ALTER TABLE {pt} EXCHANGE PARTITION p0 WITH TABLE {nt} WITHOUT VALIDATION');captured(proc);stop(proc);cold();apply();compare(pt,'id,n,HEX(s)');compare(nt,'id,n,HEX(s)')
    check('offline partition proof spans 600 misplaced rows across multiple bounded pages after WITHOUT VALIDATION')
    archive=run/'one-side';pt,nt=create('one_side');proc=capture(pt);captured(proc)
    before=meta()['capture']['catalog']['tables'][0]['schema']
    sql(f'ALTER TABLE {pt} EXCHANGE PARTITION p0 WITH TABLE {nt}')
    assert proc.wait(timeout=120)!=0
    assert 'requires both participating tables' in Path(servers[-1][1].name).read_text()
    assert meta()['capture']['catalog']['tables'][0]['schema']==before
    check('a one-sided capture fails before publishing an exchange schema or incomplete two-table proof transaction')
finally:cleanup()
