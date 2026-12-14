#!/usr/bin/env python3
"""CHAR expression results in native redo, independent replay and rollback."""
from force_test import *
import sqlite3

base.pop('SINK_URI', None); base.pop('FORCE_REPLICATE', None)
base.update(SNAPSHOT='1', SNAPSHOT_BATCH_SIZE='3', SORTER_DIR=str(run/'sorter'))
db='cast_redo_'+run.name.replace('.','_').replace('-','_')
archive=run/'archive'
offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')

def check(text): print(f'PASS: {label} CHAR redo {text}',flush=True)
def meta():
    with sqlite3.connect(archive/'archive.sqlite') as connection:
        row=connection.execute('SELECT json FROM state WHERE id=1').fetchone()
    return json.loads(row[0]) if row else None
def capture(rule,force=False):
    log=open(run/f'capture-{len(servers)}.log','w')
    proc=subprocess.Popen([str(root/'target/debug/ticdc-rs'),'redo','capture','--storage',archive.as_uri(),'--filter',rule,'--force-replicate',str(force).lower(),'--no-apply'],env=base,stdout=log,stderr=log)
    servers.append((proc,log)); return proc
def captured(proc):
    barrier=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        assert proc.poll() is None,(proc.returncode,run)
        try:
            state=meta()
            return state and state['capture']['snapshot_done'] and state['resolved']>=barrier
        except sqlite3.Error:return False
    wait(ready,'CHAR redo published barrier',attempts=1200)
def apply(error=None):
    result=subprocess.run([str(root/'target/debug/ticdc-rs'),'redo','apply','--format=json','--storage',archive.as_uri(),'--downstream-uri',base['DOWNSTREAM']],env=offline,text=True,capture_output=True,timeout=180)
    (run/f'apply-{archive.name}-{time.time_ns()}.log').write_text(result.stdout+result.stderr)
    if error:assert result.returncode!=0 and error in result.stderr,(result.returncode,result.stderr,run)
    else:assert result.returncode==0,(result.stderr,run)
def checkpoint():return int(sql(f"SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id='{meta()['id']}'",True))

def wide_results():
    global archive
    archive=run/'wide-results';table=db+'.wide_results'
    sql(f'''CREATE TABLE {table}(id INT PRIMARY KEY,n INT,
      g LONGTEXT AS(CONCAT(CAST(n AS CHAR),REPEAT('x',393216))) VIRTUAL);
      INSERT INTO {table}(id,n) VALUES '''+','.join(f'({i},1)' for i in range(1,65)))
    base.update(SNAPSHOT_BATCH_SIZE='64',SORTER_MEMORY_QUOTA_BYTES=str(2<<20),SORTER_DISK_QUOTA_BYTES=str(128<<20))
    index=len(servers);proc=capture(table);captured(proc)
    log=(run/f'capture-{index}.log').read_text()
    import re
    copies=[int(n) for n in re.findall('redo snapshot copied=(\\d+)',log)]
    increments=[n-p for n,p in zip(copies,[0]+copies)]
    assert len(copies)>=64 and max(increments)==1,(copies,run)
    sql(f'''SET tidb_enable_1pc=OFF; SET tidb_enable_async_commit=OFF;
      BEGIN; UPDATE {table} SET n=2; COMMIT''')
    captured(proc);stop(proc);apply()
    compare(table,'id,n,LENGTH(g),SHA2(g,256)')
    assert checkpoint()==meta()['resolved']
    (run/'wide-results.json').write_text(json.dumps(dict(rows=64,derived_bytes=64*393217,hex_verification_bytes=64*393217*2,memory_quota_bytes=2<<20,snapshot_row_limit=64,max_snapshot_batch_rows=max(increments),resolved=meta()['resolved'],target_checkpoint=checkpoint()),indent=2))
    check('CHAR verification values participate in the snapshot byte budget and a 48 MiB derived-value 2PC replays from a 2 MiB capture budget without partial publication')

try:
    print(f'CHAR redo artifacts: {run}',flush=True)
    table=db+'.a'
    sql(f'''CREATE DATABASE {db}; CREATE TABLE {table}(id INT PRIMARY KEY,s VARCHAR(30) COLLATE utf8mb4_bin,j JSON,
      g VARCHAR(30) AS(CAST(JSON_UNQUOTE(JSON_EXTRACT(j,'$.k')) AS CHAR(30))) VIRTUAL,
      gs VARCHAR(30) AS(CAST(s AS CHAR(30) CHARACTER SET latin1)) STORED,
      eq INT AS(CAST(s AS CHAR(30) CHARACTER SET latin1)='A') VIRTUAL,
      gf FLOAT AS(CAST(id AS CHAR)*1e-1) VIRTUAL,
      gd DOUBLE AS(CAST(CAST(id AS CHAR) AS DOUBLE)*1e-1) VIRTUAL,
      deci DECIMAL(65,30) AS(CAST(CAST(id AS CHAR) AS DECIMAL(65,30))+0.000000000000000000000000000001) VIRTUAL,
      KEY latin ((CAST(s AS CHAR(30) CHARACTER SET latin1)))) COLLATE utf8mb4_bin''')
    for start in range(1,513,128):
        sql(f'INSERT INTO {table}(id,s,j) VALUES '+','.join(f"({i},'é-{i}',JSON_OBJECT('k','中文😀-{i}'))" for i in range(start,start+128)))
    proc=capture(table)
    def partial():
        assert proc.poll() is None,(proc.returncode,run)
        try:return 0<meta()['capture']['copied']<512
        except (sqlite3.Error,TypeError):return False
    wait(partial,'partial CHAR redo snapshot'); stop(proc,crash=True)
    baseline=meta()['capture']['baseline']
    assert not meta()['capture']['snapshot_done'] and meta()['resolved']<baseline
    sql(f'''ALTER TABLE {table} DROP INDEX latin;
      ALTER TABLE {table} ADD KEY legacy ((CAST(s AS CHAR(16) CHARACTER SET utf8)));
      UPDATE {table} SET s='a',j=JSON_OBJECT('k','离线😀') WHERE id=1''')
    proc=capture(table);captured(proc)
    assert meta()['capture']['baseline']==baseline and meta()['capture']['copied']==512
    sql(f'''SET tidb_enable_1pc=OFF; SET tidb_enable_async_commit=OFF;
      BEGIN; UPDATE {table} SET id=600,s='é-cdc',j=JSON_OBJECT('k','变化😀') WHERE id=2;
      UPDATE {table} SET s=NULL,j=NULL WHERE id=3; DELETE FROM {table} WHERE id=4; COMMIT;
      ALTER TABLE {table} RENAME INDEX legacy TO renamed''')
    captured(proc);stop(proc)
    check('partial 512-row capture retains source verification values and its original TSO across offline CHAR index DDL, Unicode and 2PC')
    fields='id,HEX(s),j,HEX(g),HEX(gs),eq,gd,CAST(deci AS CHAR)'
    apply();compare(table,fields)
    check('source-independent Rust replay verifies CHAR charsets, aliases, binary comparison and generated values before committing')
    apply();compare(table,fields)
    check('a second independent replay retains exactly the same generated values, index definitions and row multiplicities')

    archive=run/'bad-snapshot';table=db+'.bad_snapshot'
    sql(f'''CREATE TABLE {table}(id INT PRIMARY KEY,s VARCHAR(30),g VARCHAR(30) AS(CAST(s AS CHAR(30) CHARACTER SET latin1)) VIRTUAL) COLLATE utf8mb4_bin;
      INSERT INTO {table}(id,s) VALUES(1,'中文')''')
    proc=capture(table);captured(proc);stop(proc)
    if is_mysql:
        apply('CHAR expression semantics mismatch')
        assert sql(f'SELECT COUNT(*) FROM {table}',True)=='0'
        assert checkpoint()<meta()['capture']['baseline']
        first=checkpoint();apply('CHAR expression semantics mismatch');assert checkpoint()==first
    else:apply();compare(table,'id,HEX(s),HEX(g)')
    check('incompatible latin1 snapshot results fail repeatably before target rows or the source baseline commit, while compatible TiDB replay preserves Unicode')

    archive=run/'bad-cdc';table=db+'.physical'
    sql(f'''CREATE TABLE {table}(n INT,s VARCHAR(30) COLLATE utf8mb4_bin,
      gj JSON AS(JSON_OBJECT('v',CAST(s AS CHAR(30) CHARACTER SET latin1),'n',CAST(1 AS DOUBLE))) VIRTUAL,
      KEY fx ((CAST(s AS CHAR(30) CHARACTER SET latin1)))) COLLATE utf8mb4_bin
      PARTITION BY RANGE(n)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE);
      INSERT INTO {table}(n,s) VALUES(1,'é'),(1,'é')''')
    proc=capture(table,True);captured(proc)
    bad_start=int(sql(f'''SET tidb_enable_1pc=OFF; SET tidb_enable_async_commit=OFF;
      BEGIN; UPDATE {table} SET n=11,s='中文' WHERE _tidb_rowid=(SELECT handle FROM(SELECT MIN(_tidb_rowid) handle FROM {table}) t);
      SELECT @@tidb_current_ts; COMMIT'''))
    captured(proc);stop(proc)
    if is_mysql:
        apply('CHAR expression semantics mismatch')
        assert sql(f'SELECT COUNT(*) FROM {table} WHERE n=1 AND s=\'é\'',True)=='2'
        assert sql(f'SELECT COUNT(*) FROM {table} WHERE n=11',True)=='0'
        assert checkpoint()<bad_start
    else:apply();compare(table,'n,HEX(s),gj,JSON_TYPE(JSON_EXTRACT(gj,\'$.n\'))')
    check('independent replay preserves typed JSON and forced duplicate preimages, rolling back a cross-partition 2PC with incompatible CHAR results')
    wide_results()
finally:
    cleanup()
