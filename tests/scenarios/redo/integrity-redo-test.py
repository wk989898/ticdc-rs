#!/usr/bin/env python3
"""Source CRC corruption must never become a complete file/S3 redo transaction."""
from integrity_test import *
import shutil,sqlite3
is_s3=os.environ.get('INTEGRITY_STORAGE_KIND')=='s3'
kind='S3' if is_s3 else 'file'
base.pop('SINK_URI',None);base.pop('FORCE_REPLICATE',None)
base.update(SNAPSHOT='1',SORTER_DIR=str(run/'sorter'),REDO_CACHE_DIR=str(run/'writer-cache'),INTEGRITY_CHECK_LEVEL='correctness',CORRUPTION_HANDLE_LEVEL='error')
db='crc_redo_'+run.name.replace('.','_').replace('-','_')
old_setting=sql('SELECT @@global.tidb_enable_row_level_checksum')
archive=run/'archive'
if is_s3:
    from s3_test import Storage
    store=Storage(os.environ['S3_TEST_ENDPOINT'],os.environ['S3_TEST_BUCKET'],os.environ['AWS_ACCESS_KEY_ID'],os.environ['AWS_SECRET_ACCESS_KEY'])
    uri=store.uri('integrity/'+run.name)
else:uri=archive.as_uri()
def check(text):print(f'PASS: {label} integrity redo {kind} {text}',flush=True)
def meta():
    if is_s3:return store.meta(uri)
    with sqlite3.connect(archive/'archive.sqlite') as c:row=c.execute('SELECT json FROM state WHERE id=1').fetchone()
    return json.loads(row[0]) if row else None
def capture(rule,handle='error'):
    log=open(run/f'capture-{len(servers)}.log','w')
    proc=subprocess.Popen([str(root/'target/debug/ticdc-rs'),'redo','capture','--storage',uri,'--filter',rule,'--no-apply'],env=dict(base,CORRUPTION_HANDLE_LEVEL=handle),stdout=log,stderr=log)
    servers.append((proc,log));return proc
def captured(proc):
    barrier=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def done():
        assert proc.poll() is None,(proc.returncode,run)
        try:
            v=meta();return v and v['capture']['snapshot_done'] and v['resolved']>=barrier
        except sqlite3.Error:return False
        except Exception:
            if is_s3:return False
            raise
    wait(done,'complete checksum-verified redo',attempts=1800)
def apply():
    offline=dict(base,PD='http://127.0.0.1:1',UPSTREAM='mysql://root@127.0.0.1:1',STATUS='http://127.0.0.1:1',REDO_CACHE_DIR=str(run/'reader-cache'))
    p=subprocess.run([str(root/'target/debug/ticdc-rs'),'redo','apply','--format=json','--storage',uri,'--downstream-uri',base['DOWNSTREAM']],env=offline,capture_output=True,text=True,timeout=180)
    (run/f'apply-{time.time_ns()}.log').write_text(p.stdout+p.stderr);assert p.returncode==0,(p.stderr,run)
def rejected(proc):
    assert proc.wait(timeout=120)!=0
    assert 'row checksum mismatch' in Path(servers[-1][1].name).read_text()
    mutations=[v for v in proxy.mutations() if v['commit_ts']>0];assert mutations,run
    ts=mutations[-1]['commit_ts'];assert meta()['resolved']<ts,(meta(),ts)
    return ts
def cold():
    if is_s3:
        for name in ['writer-cache','reader-cache']:shutil.rmtree(run/name,ignore_errors=True)
try:
    print(f'Row integrity redo {kind} artifacts: {run}',flush=True)
    sql('SET GLOBAL tidb_enable_row_level_checksum=ON')
    sql(f"CREATE DATABASE {db}; CREATE TABLE {db}.a(id INT PRIMARY KEY,n INT,s VARCHAR(30)) COLLATE utf8mb4_bin; INSERT INTO {db}.a VALUES(1,1,'é')")
    proxy=Proxy();proc=capture(db+'.a');captured(proc)
    sql(f'''UPDATE {db}.a SET n=2; ALTER TABLE {db}.a ADD g VARCHAR(30) AS(CAST(s AS CHAR(30))) VIRTUAL;
      ALTER TABLE {db}.a ADD d DECIMAL(65,30) DEFAULT -0.123456789012345678901234567890 FIRST;
      UPDATE {db}.a SET n=3; ALTER TABLE {db}.a DROP COLUMN d''')
    captured(proc);stop(proc);cold();apply();compare(db+'.a','id,n,HEX(s),HEX(g)')
    assert meta()['capture']['integrity']==integrity()
    check('healthy CRC-verified CDC and generated-value DDL replay without source endpoints after a clean capture restart')

    proc=capture(db+'.a');captured(proc);proxy.write(True,db+'.a');sql(f'UPDATE {db}.a SET n=4');bad_current=rejected(proc)
    apply();assert sql(f'SELECT n FROM {db}.a',True)=='3'
    check('a corrupted current checksum terminates capture before publishing the source transaction or advancing resolved, leaving independent replay at the previous data')
    proxy.write(False);proc=capture(db+'.a');captured(proc);stop(proc);cold();apply();compare(db+'.a','id,n,HEX(s),HEX(g)')
    check('restarting capture from unchanged source storage recovers the same archive frontier and independently replays the valid transaction')

    proc=capture(db+'.a');captured(proc);proxy.write(True,db+'.a',field='old_value');sql(f'DELETE FROM {db}.a');bad_old=rejected(proc)
    apply();assert sql(f'SELECT n FROM {db}.a',True)=='4'
    proxy.write(False);proc=capture(db+'.a');captured(proc);stop(proc);cold();apply();assert sql(f'SELECT COUNT(*) FROM {db}.a',True)=='0'
    check('a corrupted DELETE preimage cannot enter a complete redo transaction and a source recapture later delivers exactly one valid delete')

    archive=run/'warn'
    uri=store.uri('integrity-warn/'+run.name) if is_s3 else archive.as_uri()
    table=db+'.warn';sql(f"CREATE TABLE {table}(id INT PRIMARY KEY,n INT,s VARCHAR(30)); INSERT INTO {table} VALUES(1,1,'é')")
    proc=capture(table,handle='warn');captured(proc);proxy.write(True,table);sql(f'UPDATE {table} SET n=2');captured(proc);stop(proc)
    assert 'integrity warning: row checksum mismatch' in Path(servers[-1][1].name).read_text()
    cold();apply();compare(table,'id,n,HEX(s)');assert meta()['capture']['integrity']==integrity(handle='warn')
    if is_s3:assert not store.root(uri)['readers']
    events=proxy.verify();(run/'corruption-summary.json').write_text(json.dumps(dict(events=len(events),rejected_current_tso=bad_current,rejected_old_tso=bad_old,storage=kind,source_storage_unchanged=True),indent=2)+'\n')
    check('warn mode records corruption, durably publishes the unchanged logical row and supports independent replay with no stale reader pin')
finally:
    cleanup()
    sql('SET GLOBAL tidb_enable_row_level_checksum='+('ON' if old_setting in ['1','ON'] else 'OFF'))
