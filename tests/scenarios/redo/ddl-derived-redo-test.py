#!/usr/bin/env python3
"""Independent bounded DDL result proofs, native compatibility and recovery."""
from force_test import *
import sqlite3,shutil,re,hashlib
base.pop('SINK_URI',None);base.pop('FORCE_REPLICATE',None)
base.update(SNAPSHOT='1',SNAPSHOT_BATCH_SIZE='64',SORTER_DIR=str(run/'sorter'),SORTER_MEMORY_QUOTA_BYTES=str(2<<20),SORTER_DISK_QUOTA_BYTES=str(128<<20))
offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')
db='ddl_redo_'+run.name.replace('.','_').replace('-','_');archive=run/'archive'
def check(text):print(f'PASS: {label} DDL redo values {text}',flush=True)
def meta():
    with sqlite3.connect(archive/'archive.sqlite') as c:row=c.execute('SELECT json FROM state WHERE id=1').fetchone()
    return json.loads(row[0]) if row else None
def capture(rule,force=False,quota=512<<20):
    log=open(run/f'capture-{len(servers)}.log','w')
    p=subprocess.Popen([str(root/'target/debug/ticdc-rs'),'redo','capture','--storage',archive.as_uri(),'--filter',rule,'--force-replicate',str(force).lower(),'--disk-quota-bytes',str(quota),'--no-apply'],env=base,stdout=log,stderr=log)
    servers.append((p,log));return p
def captured(proc):
    barrier=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def done():
        assert proc.poll() is None,(proc.returncode,run)
        try:
            m=meta();return m and m['capture']['snapshot_done'] and m['resolved']>=barrier
        except sqlite3.Error:return False
    wait(done,'published complete DDL proof',attempts=1800)
def apply(error=None,until=None):
    args=[str(root/'target/debug/ticdc-rs'),'redo','apply','--format=json','--storage',archive.as_uri(),'--downstream-uri',base['DOWNSTREAM']]
    if until is not None:args+=['--until-ts',str(until)]
    p=subprocess.run(args,env=offline,text=True,capture_output=True,timeout=240)
    (run/f'apply-{archive.name}-{time.time_ns()}.log').write_text(p.stdout+p.stderr)
    if error:assert p.returncode!=0 and error in p.stderr,(p.returncode,p.stderr,run)
    else:assert p.returncode==0,(p.stderr,run)
def cp():return int(sql(f"SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id='{meta()['id']}'",True))
def retained():
    ts=int(sql(f"SELECT ts FROM tidb_cdc.redo_pending WHERE id='{meta()['id']}'",True));assert cp()<ts;return ts

try:
    print(f'DDL redo derived-value artifacts: {run}',flush=True)
    table=db+'.a'
    sql(f'CREATE DATABASE {db}; CREATE TABLE {table}(id INT PRIMARY KEY,n INT,s VARCHAR(30),j JSON,payload BLOB) COLLATE utf8mb4_bin')
    sql(f'INSERT INTO {table} VALUES '+','.join(f"({i},{i},'é-{i}',JSON_OBJECT('k','中文😀-{i}','d',CAST('1.0' AS JSON),'u',CAST(7 AS UNSIGNED)),REPEAT('x',4096))" for i in range(1,65)))
    proc=capture(db+'.*');captured(proc)
    sql(f'''ALTER TABLE {table} ADD g VARCHAR(30) AS(CAST(JSON_UNQUOTE(JSON_EXTRACT(j,'$.k')) AS CHAR(30))) VIRTUAL;
      ALTER TABLE {table} ADD KEY hidden ((CAST(s AS CHAR(16) CHARACTER SET latin1)));
      RENAME TABLE {table} TO {db}.renamed''')
    table=db+'.renamed';captured(proc);stop(proc)
    main_archive=archive
    with sqlite3.connect(archive/'archive.sqlite') as c:
        assert c.execute('SELECT COUNT(*) FROM events WHERE kind=1').fetchone()[0]==64
        assert c.execute('SELECT COUNT(*) FROM events WHERE kind=2').fetchone()[0]>6
    check('DDL-only changes publish typed row proofs in the same complete source transaction without inventing row DML')
    apply();compare(table,'id,n,HEX(s),j,HEX(g),SHA2(payload,256)');first=cp()
    check('source-independent replay verifies existing generated values, unsigned/DOUBLE JSON and hidden indexes before acknowledging DDL')
    apply();assert cp()==first;compare(table,'id,n,HEX(s),j,HEX(g),SHA2(payload,256)')
    check('replaying completed DDL proof transactions is idempotent and leaves no unfinished intent')

    archive=run/'incompatible';table=db+'.incompatible'
    sql(f"CREATE TABLE {table}(id INT PRIMARY KEY,s VARCHAR(30)) COLLATE utf8mb4_bin; INSERT INTO {table} VALUES(1,'中文')")
    proc=capture(table);captured(proc)
    sql(f'ALTER TABLE {table} ADD g VARCHAR(30) AS(CAST(s AS CHAR(30) CHARACTER SET latin1)) VIRTUAL')
    captured(proc);stop(proc)
    if is_mysql:
        apply('DDL derived-value');ts=retained();old=cp();apply('DDL derived-value');assert retained()==ts and cp()==old
    else:apply();compare(table,'id,HEX(s),HEX(g)')
    check('offline DDL-only latin1 incompatibility retains the committed-schema intent and old checkpoint across retries while TiDB preserves Unicode')

    archive=run/'duplicates';table=db+'.duplicates'
    sql(f'''CREATE TABLE {table}(n INT,s VARCHAR(30),j JSON) COLLATE utf8mb4_bin;
      INSERT INTO {table} VALUES(1,'é',JSON_OBJECT('x',1)),(1,'é',JSON_OBJECT('x',1)),
      (1,'é',JSON_OBJECT('x',CAST('1.0' AS JSON))),(2,'é',JSON_OBJECT('x',CAST(7 AS UNSIGNED))),
      (NULL,NULL,NULL),(NULL,NULL,CAST('null' AS JSON))''')
    proc=capture(table,True);captured(proc);baseline=meta()['capture']['baseline']
    sql(f'''ALTER TABLE {table} ADD g JSON AS(JSON_OBJECT('v',CAST(s AS CHAR(30) CHARACTER SET latin1),
      'kind',JSON_TYPE(JSON_EXTRACT(j,'$.x')),'x',JSON_EXTRACT(j,'$.x'))) VIRTUAL''')
    captured(proc);stop(proc);apply(until=baseline)
    sql(f'''DELETE FROM {table} WHERE JSON_TYPE(JSON_EXTRACT(j,'$.x'))='DOUBLE' LIMIT 1;
      INSERT INTO {table}(n,s,j) VALUES(1,'é',JSON_OBJECT('x',1))''',True)
    apply('DDL derived-value');retained();assert sql(f'SELECT COUNT(*) FROM {table}',True)=='6'
    check('offline proofs reject altered duplicate distributions and JSON numeric types even when total row counts agree')
    sql(f'''DELETE FROM {table} WHERE n=1 AND JSON_TYPE(JSON_EXTRACT(j,'$.x'))='INTEGER' LIMIT 1;
      INSERT INTO {table}(n,s,j) VALUES(1,'é',JSON_OBJECT('x',CAST('1.0' AS JSON)))''',True)
    apply();compare(table,"n,HEX(s),j,g,JSON_TYPE(JSON_EXTRACT(j,'$.x')),JSON_TYPE(JSON_EXTRACT(g,'$.x'))")
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.redo_pending WHERE id='{meta()['id']}'",True)=='0'
    check('repairing only target row multiplicities resumes the same DDL proof and preserves SQL NULL, JSON null and unsigned scalar kinds')

    archive=run/'wide';table=db+'.wide'
    sql(f'CREATE TABLE {table}(id INT PRIMARY KEY,n INT); INSERT INTO {table} VALUES '+','.join(f'({i},1)' for i in range(1,65)))
    proc=capture(table,quota=8<<20);captured(proc);old=meta()['resolved']
    sql(f"ALTER TABLE {table} ADD g LONGTEXT AS(CONCAT(CAST(n AS CHAR),REPEAT('x',393216))) VIRTUAL")
    assert proc.wait(timeout=180)!=0
    assert 'quota exhausted' in Path(servers[-1][1].name).read_text()
    assert meta()['resolved']>=old and not any(col.get('name',{}).get('O')=='g' for member in meta()['capture']['catalog']['tables'] for col in member['schema'].get('cols',[]))
    check('an archive quota smaller than the DDL evidence fails before publishing its new schema or any partial proof transaction')
    proc=capture(table);captured(proc);stop(proc)
    with sqlite3.connect(archive/'archive.sqlite') as c:
        assert c.execute('SELECT COUNT(*) FROM events WHERE kind=1').fetchone()[0]==64
        size,records=c.execute('SELECT MAX(size),COUNT(*) FROM events WHERE kind=2').fetchone();assert size<1<<20 and records>=65,(size,records)
    apply();compare(table,'id,n,LENGTH(g),SHA2(g,256)');assert cp()==meta()['resolved']
    (run/'wide-proof.json').write_text(json.dumps(dict(rows=64,derived_verification_bytes=64*393217*2,memory_quota_bytes=2<<20,max_record_bytes=size,ddl_records=records,target_checkpoint=cp(),resolved=meta()['resolved']),indent=2))
    check('48 MiB of DDL-only derived values stream and replay within a 2 MiB budget after quota recovery with no synthetic DML')

    archive=run/'missing-declaration';shutil.copytree(main_archive,archive)
    changed=0
    with sqlite3.connect(archive/'archive.sqlite') as c:
        for (name,) in c.execute('SELECT name FROM segments').fetchall():
            p=archive/name;raw=p.read_bytes()
            updated,count=re.subn(rb',"ddl_totals":\[[0-9,null]+\]',lambda m:b' '*len(m[0]),raw)
            if count:
                assert len(updated)==len(raw);p.write_bytes(updated);c.execute('UPDATE segments SET sha=? WHERE name=?',(hashlib.sha256(updated).hexdigest(),name));changed+=count
    assert changed>0
    sql(f'DROP DATABASE {db}',True)
    sql(f"DELETE FROM tidb_cdc.redo_checkpoints WHERE id='{meta()['id']}'; DELETE FROM tidb_cdc.redo_pending WHERE id='{meta()['id']}'",True)
    apply('archive lacks DDL derived-value evidence')
    assert sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{db}' AND table_name='a' AND column_name='g'",True)=='0'
    assert sql(f'SELECT COUNT(*) FROM {db}.a',True)=='64'
    check('missing declared evidence is rejected before executing the generated-column DDL while preceding ordinary snapshot records remain readable')
finally:cleanup()
