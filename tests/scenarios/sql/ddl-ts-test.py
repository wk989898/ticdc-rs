#!/usr/bin/env python3
"""Native DDL-ts ordering, crash windows, physical IDs and managed cleanup."""
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import urllib.error
import urllib.request

import control_test as c
import shared_sql_target as target

binary=Path(os.environ['DDL_TS_BINARY']).resolve()
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
digest=sha(binary);scope='ddlts_'+hashlib.sha256(c.run.name.encode()).hexdigest()[:12]
trace=c.run/'wire.jsonl';arm=c.run/'faults.json';checks=[];resources=[]
receipt=dict(completed=False,backend=c.label,binary=dict(path=str(binary),sha256=digest),checks=checks)
where=f"ticdc_cluster_id='{c.cdc_cluster}' AND changefeed='default/main'"
def request(method,path,body=None):
    req=urllib.request.Request(f'http://127.0.0.1:{c.port}/api/v2/'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    try:r=urllib.request.urlopen(req,timeout=45)
    except urllib.error.HTTPError as error:r=error
    value=json.load(r);assert r.code==200,(path,r.code,value,c.run);return value
def point():return int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
def caught(feed='main'):
    barrier=point()
    def ready():
        value=request('GET','changefeeds/'+feed);assert value['state']=='normal',(value,c.run)
        return value.get('checkpoint_ts',value.get('checkpoint_tso',0))>=barrier
    c.wait(ready,'native DDL-ts checkpoint',attempts=1800)
def entries():return [json.loads(line)for line in trace.read_text().splitlines()]
def check(text):checks.append(text);print('PASS:',c.label,'DDL-ts',text,flush=True)
def rows():
    raw=c.sql(f'SELECT table_id,ddl_ts,CAST(finished AS UNSIGNED),CAST(is_syncpoint AS UNSIGNED) FROM tidb_cdc.ddl_ts_v1 WHERE {where} ORDER BY table_id',True)
    return {int(r[0]):dict(ts=int(r[1]),finished=int(r[2]),syncpoint=int(r[3]))for line in raw.splitlines()if len(r:=line.split('\t'))==4}
def physical(table):
    with urllib.request.urlopen(c.base['STATUS']+'/schema/'+scope+'/'+table,timeout=5)as response:info=json.load(response)
    parts=info.get('partition')or{}
    return [p['id']for p in parts.get('definitions',[])]or[info['id']]
def job_ts(query):
    raw=c.sql('SELECT HEX(job_meta) FROM mysql.tidb_ddl_history ORDER BY job_id DESC LIMIT 20')
    jobs=[json.loads(bytes.fromhex(line))for line in raw.splitlines()]
    history=next(j for j in jobs if j['query']==query)
    # Native event.parseJob replaces the Done payload's zero FinishedTS with
    # the job-table write's commit TSO, not the later history/synced TSO.
    with urllib.request.urlopen(c.base['STATUS']+f'/mvcc/key/mysql/tidb_ddl_job/{history["id"]}?decode=true',timeout=10)as response:mvcc=json.load(response)
    assert 'decode_error'not in mvcc,(mvcc,c.run)
    done=[]
    for write in mvcc['info']['writes']:
        decoded=mvcc['data'].get(str(write['start_ts']),{})
        if decoded.get('job_meta'):
            job=json.loads(decoded['job_meta'])
            if job['state']==4:done.append(write)
    assert len(done)==1,(done,mvcc,c.run)
    path=c.run/f'source-mvcc-{history["id"]}.json';path.write_text(json.dumps(mvcc,indent=2)+'\n')
    receipt.setdefault('source_events',[]).append(dict(job_id=history['id'],done_commit_ts=done[0]['commit_ts'],history_finished_ts=history['binlog']['FinishedTS'],mvcc=dict(path=str(path),sha256=sha(path))))
    return done[0]['commit_ts']
def sql_ddl(statement):
    c.sql(statement);ts=job_ts(statement);caught();return ts
def user_ddl(fragment,start=0):return [e for e in entries()[start:]if e['kind']=='request'and e.get('command')==3 and e['sql'].startswith('/*ticdc-rs:')and fragment in e['sql']]
def same(table):
    query=f'SELECT * FROM {scope}.{table} ORDER BY 1';assert c.sql(query)==c.sql(query,True),(query,c.run)
def committed(ids,ts):
    value=rows();assert all(value[i]==dict(ts=ts,finished=1,syncpoint=0)for i in ids),(ids,ts,value,c.run);return value

try:
    target.start()
    log=open(c.run/'proxy.log','w');proxy=subprocess.Popen(['python3',str(c.root/'tests/scenarios/support/sql_timeout_proxy.py'),str(17100+c.offset),str(c.down_port),str(arm),str(trace)],env=dict(os.environ,SQL_PROXY_TRACE_FULL='1'),stdout=log,stderr=log);resources.append((proxy,log));c.wait(trace.exists,'native DDL-ts relay')
    setup=f'CREATE DATABASE {scope};CREATE TABLE {scope}.t(id INT PRIMARY KEY,n INT);CREATE TABLE {scope}.w(v INT);CREATE TABLE {scope}.p(id INT PRIMARY KEY) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(100),PARTITION p1 VALUES LESS THAN(200))'
    c.sql(setup);c.sql(setup,True)
    c.sql('CREATE DATABASE tidb_cdc;CREATE TABLE tidb_cdc.ddl_ts_v1(ticdc_cluster_id VARCHAR(255),changefeed VARCHAR(255),ddl_ts VARCHAR(18),table_id BIGINT,finished BOOL,is_syncpoint BOOL,PRIMARY KEY(ticdc_cluster_id,changefeed,table_id))',True)
    c.sql(f"INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('{c.cdc_cluster}','default/main','123',0,0,0),('{c.cdc_cluster}','default/main','124',999,1,0),('{c.cdc_cluster}','default/main-extra','125',777,1,0),('other-cluster','default/main','126',777,1,0)",True)
    proc=c.launch(binary=binary)
    uri=re.sub(r':\d+$',':'+str(17100+c.offset),c.base['DOWNSTREAM'])+'?worker-count=1&safe-mode=true'
    request('POST','changefeeds',dict(changefeed_id='main',sink_uri=uri,start_ts=point(),replica_config=dict(force_replicate=True,filter=dict(rules=[scope+'.*']))))
    c.sql(f'BEGIN;INSERT INTO {scope}.t VALUES(1,10);INSERT INTO {scope}.w VALUES(7),(7);COMMIT');caught();same('t');same('w')
    assert rows()=={},(rows(),c.run)
    assert c.sql("SELECT COUNT(*) FROM tidb_cdc.ddl_ts_v1 WHERE table_id=777",True)=='2'
    check('a new catalog feed clears stale canonical recovery rows before its first checkpoint and preserves both sibling feed and cluster identities')
    table_id=physical('t')[0]

    # Keep the accepted ALTER's response in the relay while its durable pre
    # marker is still visible, then kill the actual capture before completion.
    arm.write_text(json.dumps(dict(mode='delay',match='ticdc-rs:',prefixes=['ALTER TABLE'],commands=[3],once=True,delay_ms=5000)))
    statement=f'ALTER TABLE {scope}.t ADD c INT DEFAULT 9';c.sql(statement);ts=job_ts(statement)
    c.wait(lambda:any(e['kind']=='response_delay'for e in entries()),'accepted ALTER response held')
    first=rows();assert first[table_id]==dict(ts=ts,finished=0,syncpoint=0),(first,ts,c.run)
    cp=int(c.sql(f"SELECT ts FROM tidb_cdc.checkpoints WHERE feed='{c.key('main')}'",True));assert cp<ts
    c.stop(proc,crash=True);receipt['unfinished_crash']=dict(source_ts=ts,checkpoint=cp,rows=first)
    proc=c.launch(binary=binary);caught();same('t');same('w');committed([table_id],ts)
    assert c.sql(f'SELECT COUNT(*) FROM {scope}.w WHERE v=7',True)=='2'
    check('a real accepted ALTER exposes finished=0 below its source checkpoint; crash recovery retains exact rows and completes that marker')
    kept=rows();start=len(entries());c.stop(proc);proc=c.launch(binary=binary);caught()
    assert rows()==kept,(rows(),kept,c.run)
    assert not any(e['kind']=='request'and e.get('command')==3 and e.get('sql','').startswith('DELETE FROM tidb_cdc.ddl_ts_v1')for e in entries()[start:])
    check('restarting an existing Rust baseline preserves its finished native rows without initialization cleanup')

    # Fail the catalog transaction only after the independent native control
    # commit. SIGSTOP in the relay makes that otherwise brief window stable.
    start=len(entries());arm.write_text(json.dumps(dict(mode='ddl_ts_errors',errors=[dict(match='INSERT INTO tidb_cdc.schema_history',code=9999,stop_pid=proc.pid)])))
    statement=f'TRUNCATE TABLE {scope}.t';c.sql(statement);ts=job_ts(statement)
    c.wait(lambda:any(e['kind']=='stopped_client_after_error'and e['pid']==proc.pid for e in entries()[start:]),'capture stopped after catalog error')
    new_id=physical('t')[0];assert new_id!=table_id
    complete=committed([0,new_id],ts);assert table_id not in complete
    cp=int(c.sql(f"SELECT ts FROM tidb_cdc.checkpoints WHERE feed='{c.key('main')}'",True));assert cp<ts
    c.stop(proc,crash=True);receipt['completed_crash']=dict(source_ts=ts,checkpoint=cp,rows=complete,old_id=table_id,new_id=new_id)
    proc=c.launch(binary=binary);caught();same('t');same('w')
    truncate=user_ddl('TRUNCATE TABLE',start);assert len(truncate)==1,(truncate,c.run)
    assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed='{c.key('main')}'",True)=='0'
    check('finished=1 survives a failed Rust catalog transaction; restart validates it, avoids a second TRUNCATE and commits the pending checkpoint')
    c.sql(f'INSERT INTO {scope}.t(id,n) VALUES(2,20)');caught();same('t')

    old_parts=physical('p');ts=sql_ddl(f'ALTER TABLE {scope}.p ADD PARTITION(PARTITION p2 VALUES LESS THAN(300))');parts=physical('p')
    assert len(parts)==len(old_parts)+1;committed([0]+parts,ts)
    ts=sql_ddl(f'ALTER TABLE {scope}.p TRUNCATE PARTITION p0');next_parts=physical('p');value=committed([0]+next_parts,ts)
    assert all(i not in value for i in set(parts)-set(next_parts)),value
    receipt['partition_ids']=dict(before=old_parts,added=parts,truncated=next_parts)
    check('partition DDL records source physical IDs plus trigger 0 and removes replaced IDs in the finished transaction')

    ts=sql_ddl(f'RENAME TABLE {scope}.t TO {scope}.renamed');assert physical('renamed')==[new_id];committed([0,new_id],ts);same('renamed')
    check('RENAME retains the source table identity and advances the native trigger and table rows together')

    request('POST','changefeeds/main/pause',{});cp=request('GET','changefeeds/main')['checkpoint_ts'];assert rows()
    request('POST','changefeeds/main/resume',dict(overwrite_checkpoint_ts=cp));caught();assert rows()=={},(rows(),c.run);same('renamed');same('w')
    check('overwrite resume clears native recovery rows before reopening the explicitly selected baseline')
    ts=sql_ddl(f'ALTER TABLE {scope}.renamed ADD d INT DEFAULT 8');committed([new_id],ts);same('renamed')

    c.sql(f"INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('{c.cdc_cluster}','default/main-extra','123',999,1,0)",True)
    request('DELETE','changefeeds/main');assert rows()=={}
    assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.ddl_ts_v1 WHERE ticdc_cluster_id='{c.cdc_cluster}' AND changefeed='default/main-extra'",True)=='2'
    check('remove cleans only the selected canonical changefeed identity and leaves a sibling identity intact')

    off=scope+'_off';setup=f'CREATE DATABASE {off};CREATE TABLE {off}.t(id INT PRIMARY KEY)';c.sql(setup);c.sql(setup,True)
    c.sql(f"INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('{c.cdc_cluster}','default/off','127',777,0,0)",True)
    request('POST','changefeeds',dict(changefeed_id='off',sink_uri=uri+'&enable-ddl-ts=false',start_ts=point(),replica_config=dict(filter=dict(rules=[off+'.*']))));caught('off')
    off_where=f"ticdc_cluster_id='{c.cdc_cluster}' AND changefeed='default/off'"
    assert c.sql(f'SELECT COUNT(*) FROM tidb_cdc.ddl_ts_v1 WHERE {off_where}',True)=='0'
    off_start=len(entries());c.sql(f'ALTER TABLE {off}.t ADD n INT DEFAULT 1');caught('off')
    c.sql(f'INSERT INTO {off}.t(id) VALUES(1)');caught('off')
    assert c.sql(f'SELECT id,n FROM {off}.t')==c.sql(f'SELECT id,n FROM {off}.t',True)=='1\t1'
    # Even with publication disabled, a completed native marker from a prior
    # producer must protect a durable Rust intent against repeated TRUNCATE.
    start=len(entries());arm.write_text(json.dumps(dict(mode='ddl_ts_errors',errors=[dict(match='INSERT INTO tidb_cdc.schema_history',code=9999,stop_pid=proc.pid)])))
    statement=f'TRUNCATE TABLE {off}.t';c.sql(statement);ts=job_ts(statement)
    c.wait(lambda:any(e['kind']=='stopped_client_after_error'and e['pid']==proc.pid for e in entries()[start:]),'disabled publisher stopped after catalog error')
    assert c.sql(f'SELECT COUNT(*) FROM tidb_cdc.ddl_ts_v1 WHERE {off_where}',True)=='0'
    off_checkpoint=int(c.sql(f"SELECT ts FROM tidb_cdc.checkpoints WHERE feed='{c.key('off')}'",True));assert off_checkpoint<ts
    assert c.sql(f"SELECT ts FROM tidb_cdc.pending_ddl WHERE feed='{c.key('off')}'",True)==str(ts)
    with urllib.request.urlopen(c.base['STATUS']+'/schema/'+off+'/t',timeout=5)as response:off_id=json.load(response)['id']
    c.sql(f"INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('{c.cdc_cluster}','default/off','{ts}',0,1,0),('{c.cdc_cluster}','default/off','{ts}',{off_id},1,0)",True)
    c.stop(proc,crash=True);proc=c.launch(binary=binary);caught('off')
    assert len(user_ddl('TRUNCATE TABLE',start))==1
    c.sql(f'INSERT INTO {off}.t(id)VALUES(2)');caught('off')
    assert c.sql(f'SELECT id,n FROM {off}.t')==c.sql(f'SELECT id,n FROM {off}.t',True)=='2\t1'
    assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.ddl_ts_v1 WHERE {off_where} AND ddl_ts='{ts}' AND finished=1",True)=='2'
    assert not any(e['kind']=='request'and e.get('command')==3 and 'INSERT INTO tidb_cdc.ddl_ts_v1'in e['sql']for e in entries()[off_start:])
    receipt['disabled_recovery']=dict(source_ts=ts,physical_id=off_id,checkpoint_before=off_checkpoint,completed_native_rows=2,user_truncate_executions=1,metadata_publications=0)
    check('enable-ddl-ts=false still reads a completed native marker to recover an existing intent without repeating TRUNCATE or publishing metadata')
    c.sql(f"INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('{c.cdc_cluster}','default/off','128',777,0,0)",True)
    request('DELETE','changefeeds/off');check('enable-ddl-ts=false retains SQL DDL delivery without publishing native recovery markers')
    assert c.sql(f'SELECT COUNT(*) FROM tidb_cdc.ddl_ts_v1 WHERE {off_where}',True)=='0'
    check('enable-ddl-ts=false still clears stale native rows on creation and removal')

    c.sql(f"INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('{c.cdc_cluster}','default/single','128',777,0,0)",True)
    c.api('POST',body=dict(changefeed_id='single',table=off+'.t',snapshot=False,start_ts=point()),expected=201)
    caught('single')
    assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.ddl_ts_v1 WHERE ticdc_cluster_id='{c.cdc_cluster}' AND changefeed='default/single'",True)=='0'
    c.sql(f'INSERT INTO {off}.t(id)VALUES(3)');caught('single');same_query=f'SELECT id,n FROM {off}.t ORDER BY id'
    assert c.sql(same_query)==c.sql(same_query,True)=='2\t1\n3\t1'
    c.api('DELETE','/single')
    check('the managed single-table startup path also clears stale markers and delivers subsequent rows')
    events=entries();metadata=[e for e in events if e['kind']=='request'and'tidb_cdc.ddl_ts_v1'in e.get('sql','')]
    assert metadata and not any(e.get('command')==22 for e in metadata)
    assert any(e.get('sql','').startswith('SELECT table_id, ddl_ts, finished, is_syncpoint')for e in metadata)
    receipt['metadata_queries']=len(metadata);receipt['metadata_prepares']=0
    c.stop(proc);receipt['completed']=True
finally:
    # A failed assertion may leave the deliberately stopped capture alive.
    for proc,_ in c.servers:
        if proc.poll()is None:proc.send_signal(signal.SIGCONT)
    c.cleanup()
    for proc,log in reversed(resources):
        if proc.poll()is None:proc.terminate();proc.wait(timeout=15)
        log.close()
    target.stop()
    receipt.update(binary_unchanged=sha(binary)==digest,owned_processes_stopped=all(p.poll()is not None for p,_ in c.servers+resources)and target.proc is None and target.cid is None)
    if trace.exists():receipt['wire']=dict(path=str(trace),sha256=sha(trace))
    (c.run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',c.run/'verification.json',flush=True)
