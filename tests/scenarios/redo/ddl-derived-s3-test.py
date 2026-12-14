#!/usr/bin/env python3
"""DDL-only typed evidence survives loss of all local S3 caches."""
from force_test import *
from s3_test import Storage
import shutil

store=Storage(os.environ['S3_TEST_ENDPOINT'],os.environ['S3_TEST_BUCKET'],os.environ['AWS_ACCESS_KEY_ID'],os.environ['AWS_SECRET_ACCESS_KEY'])
uri=store.uri('ddl-values/'+run.name)
db='ddl_s3_'+run.name.replace('.','_').replace('-','_')
base.pop('SINK_URI',None);base.pop('FORCE_REPLICATE',None)
base.update(SNAPSHOT='1',SNAPSHOT_BATCH_SIZE='3',SORTER_DIR=str(run/'sorter'),SORTER_MEMORY_QUOTA_BYTES=str(2<<20),REDO_CACHE_DIR=str(run/'writer-cache'))
offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1',REDO_CACHE_DIR=str(run/'reader-cache'))
def check(text):print(f'PASS: {label} S3 DDL values {text}',flush=True)
def meta():return store.meta(uri)
def capture(rule):
    log=open(run/f'capture-{len(servers)}.log','w')
    proc=subprocess.Popen([str(root/'target/debug/ticdc-rs'),'redo','capture','--storage',uri,'--filter',rule,'--no-apply'],env=base,stdout=log,stderr=log)
    servers.append((proc,log));return proc
def captured(proc):
    ts=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def done():
        assert proc.poll() is None,(proc.returncode,run)
        try:
            m=meta();return m and m['capture']['snapshot_done'] and m['resolved']>=ts
        except store.s3.exceptions.NoSuchKey:return False
    wait(done,'S3 DDL proof publication',attempts=1800)
def apply(error=None):
    result=subprocess.run([str(root/'target/debug/ticdc-rs'),'redo','apply','--format=json','--storage',uri,'--downstream-uri',base['DOWNSTREAM']],env=offline,text=True,capture_output=True,timeout=180)
    (run/f'apply-{time.time_ns()}.log').write_text(result.stdout+result.stderr)
    if error:assert result.returncode!=0 and error in result.stderr,(result.returncode,result.stderr,run)
    else:assert result.returncode==0,(result.stderr,run)
def cold():
    for name in ['writer-cache','reader-cache']:
        shutil.rmtree(run/name,ignore_errors=True)
def checkpoint():return int(sql(f"SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id='{meta()['id']}'",True))
try:
    print(f'S3 DDL derived-value artifacts: {run}',flush=True)
    sql(f'''CREATE DATABASE {db}; CREATE TABLE {db}.a(id INT PRIMARY KEY,s VARCHAR(30),j JSON) COLLATE utf8mb4_bin;
      CREATE TABLE {db}.b(id INT PRIMARY KEY,s VARCHAR(30)) COLLATE utf8mb4_bin;
      INSERT INTO {db}.a VALUES(1,'é',JSON_OBJECT('k','中文😀','d',CAST('1.0' AS JSON),'u',CAST(7 AS UNSIGNED)));
      INSERT INTO {db}.b VALUES(2,'ordinary')''')
    proc=capture(db+'.*');captured(proc)
    sql(f'''ALTER TABLE {db}.a ADD g JSON AS(JSON_OBJECT('v',CAST(JSON_UNQUOTE(JSON_EXTRACT(j,'$.k')) AS CHAR(30)),
      'u',JSON_EXTRACT(j,'$.u'),'d',JSON_EXTRACT(j,'$.d'))) VIRTUAL;
      RENAME TABLE {db}.a TO {db}.tmp,{db}.b TO {db}.a,{db}.tmp TO {db}.b''')
    captured(proc);stop(proc);cold();apply()
    compare(db+'.a','id,HEX(s)');compare(db+'.b',"id,HEX(s),j,g,JSON_TYPE(JSON_EXTRACT(g,'$.u')),JSON_TYPE(JSON_EXTRACT(g,'$.d'))")
    first=checkpoint();assert first==meta()['resolved']
    cold();apply();assert checkpoint()==first
    assert not store.root(uri)['readers']
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.redo_pending WHERE id='{meta()['id']}'",True)=='0'
    (run/'cold-proof.json').write_text(json.dumps(dict(archive=meta()['id'],target_checkpoint=first,resolved=meta()['resolved'],source=sql(f'SELECT id,HEX(s),g FROM {db}.b'),target=sql(f'SELECT id,HEX(s),g FROM {db}.b',True)),ensure_ascii=False,indent=2))
    check('cold source-independent replay preserves typed JSON and generated results across a mixed-schema cyclic RENAME with both writer and reader caches deleted')

    uri=store.uri('ddl-incompatible/'+run.name);table=db+'.incompatible'
    sql(f"CREATE TABLE {table}(id INT PRIMARY KEY,s VARCHAR(30)) COLLATE utf8mb4_bin; INSERT INTO {table} VALUES(1,'中文')")
    proc=capture(table);captured(proc)
    sql(f'ALTER TABLE {table} ADD g VARCHAR(30) AS(CAST(s AS CHAR(30) CHARACTER SET latin1)) VIRTUAL')
    captured(proc);stop(proc);cold()
    if is_mysql:
        apply('DDL derived-value');old=checkpoint()
        pending=sql(f"SELECT ts FROM tidb_cdc.redo_pending WHERE id='{meta()['id']}'",True);assert old<int(pending)
        cold();apply('DDL derived-value');assert checkpoint()==old
        assert sql(f"SELECT ts FROM tidb_cdc.redo_pending WHERE id='{meta()['id']}'",True)==pending
    else:apply();compare(table,'id,HEX(s),HEX(g)')
    assert not store.root(uri)['readers']
    check('a cold retry of incompatible DDL-only values retains the target intent and old checkpoint while compatible TiDB results replay exactly')
finally:cleanup()
