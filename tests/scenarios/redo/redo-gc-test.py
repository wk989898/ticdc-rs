#!/usr/bin/env python3
"""Real SQL replay pins, retained ranges, preloaded recovery and automatic GC."""
from control_test import *
import sqlite3

db = 'redo_gc_' + run.name.replace('.', '_').replace('-', '_')
archive = run/'archive'
base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
base.update(SORTER_DIR=str(run/'sorter'),SNAPSHOT='1',SNAPSHOT_BATCH_SIZE='4')
offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')

def check(description): print(f'PASS: {label} redo GC {description}',flush=True)
def command(action,*args,ok=True):
    result=subprocess.run([str(root/'target/debug/ticdc-rs'),'redo',action,*(['--format=json'] if action in ['meta','apply'] else []),'--storage',archive.as_uri(),*map(str,args)],env=offline,text=True,capture_output=True,timeout=120)
    assert (result.returncode==0)==ok,(result.returncode,result.stdout,result.stderr,run)
    return json.loads(result.stdout) if ok else result
def meta():
    with sqlite3.connect(archive/'archive.sqlite',timeout=1) as conn:
        row=conn.execute('SELECT json FROM state').fetchone()
        return json.loads(row[0]) if row else None
def capture(*args):
    log=open(run/f'capture-{len(servers)}.log','a')
    proc=subprocess.Popen([str(root/'target/debug/ticdc-rs'),'redo','capture','--storage',archive.as_uri(),'--filter',f'{db}.*',*map(str,args)],env=base,stdout=log,stderr=log)
    servers.append((proc,log))
    def initialized():
        assert proc.poll() is None,log.name
        try:return bool(meta())
        except sqlite3.Error:return False
    wait(initialized,'archive initialized');return proc
def barrier():return int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
def captured(proc,ts=None):
    ts=barrier() if ts is None else ts
    def ready():
        assert proc.poll() is None,(proc.returncode,run)
        state=meta();return state['capture']['snapshot_done'] and state['resolved']>=ts
    wait(ready,'capture frontier',attempts=1800);return ts
def delivered(proc,ts=None):
    ts=captured(proc,ts)
    wait(lambda:meta()['checkpoint']>=ts,'native delivery checkpoint',attempts=1800)
    return ts
def equal(table,fields='id,n,HEX(payload)'):
    query=f'SELECT {fields} FROM {db}.{table} ORDER BY id'
    assert sql(query)==sql(query,True),(query,run)
def row_lock():
    log=open(run/'row-lock.log','w+')
    env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo' if is_mysql else '')
    proc=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',f'SELECT CONNECTION_ID(); BEGIN; SELECT n FROM {db}.a WHERE id=1 FOR UPDATE; SELECT SLEEP(120); ROLLBACK'],env=env,stdout=log,stderr=log)
    locks.append((proc,log))
    def locked():
        log.seek(0);line=log.readline().strip()
        return line.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.{'processlist' if is_mysql else 'cluster_processlist'} WHERE ID={line} AND INFO='SELECT SLEEP(120)'",True)=='1'
    wait(locked,'target row lock');log.seek(0);connection=int(log.readline());lock_connections.append(connection)
    return connection,proc
def unlock(connection,proc):
    sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {connection}',True);lock_connections.remove(connection);proc.wait(timeout=15)
def applying(*args):
    log=open(run/f'apply-{len(servers)}.log','a')
    proc=subprocess.Popen([str(root/'target/debug/ticdc-rs'),'redo','apply','--format=json','--storage',archive.as_uri(),*map(str,args)],env=offline,stdout=log,stderr=log)
    servers.append((proc,log));return proc

try:
    print(f'Redo GC integration artifacts: {run}',flush=True)
    sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.a(id INT PRIMARY KEY CLUSTERED,n INT,payload BLOB); INSERT INTO {db}.a VALUES(1,1,X\'00ff\')')
    proc=capture();delivered(proc);equal('a');stop(proc)
    before=meta();assert before.get('retained_from') is None
    proc=capture('--no-apply')
    sql(f'UPDATE {db}.a SET n=2');captured(proc);stop(proc)
    connection,held=row_lock();applier=applying()
    process='processlist' if is_mysql else 'cluster_processlist'
    wait(lambda:sql(f"SELECT COUNT(*) FROM information_schema.{process} WHERE INSTR(INFO,'DELETE FROM `{db}`.`a`')>0 AND ID!=CONNECTION_ID()",True)!='0','applier blocked in its SQL transaction')
    files={p.name:p.stat().st_size for p in archive.glob('*.log')}
    failure=command('gc',ok=False);assert 'blocked by an active applier' in failure.stderr,failure.stderr
    assert meta().get('retained_from') is None and files=={p.name:p.stat().st_size for p in archive.glob('*.log')}
    unlock(connection,held);assert applier.wait(timeout=45)==0;equal('a')
    check('refuses deletion while an actual offline SQL applier holds a replay pin, without moving the retained floor')
    proc=capture();delivered(proc);stop(proc)
    before=meta();floor=before['checkpoint']
    failure=command('gc','--until-ts',floor+1,ok=False)
    assert 'durable delivery checkpoint' in failure.stderr,failure.stderr
    result=command('gc');assert result['retained_from']==floor and result['bytes']>0 and result['segments']>0,result
    assert meta()['retained_from']==floor>meta()['base']
    assert sum(p.stat().st_size for p in archive.glob('*.log'))<sum(files.values())
    command('apply');equal('a')
    check('deletes only delivered history, durably advances the replay floor and preserves an existing target checkpoint')
    # Existing data is a consistent preloaded baseline at the primary's last
    # checkpoint. Removing only its SQL ledger models a new replay installation.
    sql(f"DELETE FROM tidb_cdc.redo_checkpoints WHERE id='{meta()['id']}'",True)
    failure=command('apply',ok=False);assert 'retained redo range' in failure.stderr,failure.stderr
    failure=command('apply','--start-ts',floor-1,ok=False);assert 'retained redo range' in failure.stderr,failure.stderr
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.redo_checkpoints WHERE id='{meta()['id']}'",True)=='0'
    proc=capture('--no-apply')
    sql(f"ALTER TABLE {db}.a ADD COLUMN extra INT DEFAULT 7; UPDATE {db}.a SET n=3,payload=X'ff00'; INSERT INTO {db}.a(id,n,payload) VALUES(2,4,X'')")
    captured(proc);stop(proc)
    failure=command('apply','--start-ts',meta()['resolved']+1,ok=False);assert 'retained redo range' in failure.stderr,failure.stderr
    restored=command('apply','--start-ts',floor)
    assert restored['checkpoint_tso']==meta()['resolved'];equal('a','id,n,HEX(payload),extra')
    failure=command('apply','--start-ts',meta()['resolved']+1,ok=False)
    assert 'skip an existing target checkpoint' in failure.stderr or 'retained redo range' in failure.stderr,failure.stderr
    check('rejects an empty or stale target ledger after GC and restores a declared preloaded baseline using no source endpoints')
    # A repeated start option initializes new ledgers; it never resets a ledger
    # that has already advanced during --follow retries.
    follow=applying('--follow','--start-ts',floor);proc=capture('--no-apply')
    sql(f'UPDATE {db}.a SET n=n+10');ts=captured(proc)
    wait(lambda:int(sql(f"SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id='{meta()['id']}'",True))>=ts,'preloaded follow catches up')
    stop(proc);stop(follow);equal('a','id,n,HEX(payload),extra')
    check('keeps preloaded --follow monotonic across retries and subsequent source DML')
    auto_db=db+'_auto'
    sql(f'CREATE DATABASE {auto_db}; CREATE TABLE {auto_db}.a(id INT PRIMARY KEY CLUSTERED,n INT,payload BLOB); INSERT INTO {auto_db}.a VALUES(1,0,X\'00\'),(2,0,X\'00\'),(3,0,X\'00\'),(4,0,X\'00\')')
    server=launch()
    created=cli('create','retained','--filter',f'{auto_db}.*','--redo-storage',(run/'managed').as_uri(),'--redo-disk-quota-bytes',str(2<<20),'--redo-retention-seconds','0')
    assert created['replica_config']['consistent']['retention-seconds']==0
    managed=Path(urllib.request.url2pathname(urllib.parse.urlsplit(created['redo']['archive_uri']).path))
    def delivered_managed(ts):
        def ready():
            state=info('retained');assert state['state']=='normal',state
            return state.get('checkpoint_tso',0)>=ts
        wait(ready,'managed delivery',attempts=1800)
    delivered_managed(barrier())
    initial_floor=info('retained')['retained_from_tso']
    for wave in range(17):
        txn=json.loads(sql(f"UPDATE {auto_db}.a SET n=n+1,payload=REPEAT('{chr(65+wave)}',32768); SELECT @@tidb_last_txn_info"))
        ts=txn['commit_ts'];delivered_managed(ts)
        wait(lambda:info('retained')['retained_from_tso']>=ts,'automatic retention reclaims delivered files',attempts=1800)
        if wave==7:
            saved=info('retained')['retained_from_tso'];stop(server,crash=True);server=launch()
            assert info('retained')['retained_from_tso']>=saved
            assert info('retained')['replica_config']['consistent']['retention-seconds']==0
    assert 17*4*32768>2<<20
    assert info('retained')['retained_from_tso']>initial_floor
    assert sum(p.stat().st_size for p in managed.glob('*.log'))<2<<20
    query=f'SELECT id,n,SHA2(payload,256) FROM {auto_db}.a ORDER BY id'
    assert sql(query)==sql(query,True)
    check('automatically reuses a 2 MiB log quota across more than 2 MiB of changed values and survives a controller kill/restart')
    api('POST','/retained/pause');previous=info('retained')['retained_from_tso']
    updated=cli('update','retained','--redo-retention-seconds','none')
    assert updated['replica_config']['consistent'].get('retention-seconds') is None
    api('POST','/retained/resume');sql(f'UPDATE {auto_db}.a SET n=n+1');delivered_managed(barrier())
    assert info('retained')['retained_from_tso']==previous
    api('POST','/retained/pause');cli('update','retained','--redo-retention-seconds','3600')
    api('POST','/retained/resume');sql(f'UPDATE {auto_db}.a SET n=n+1');delivered_managed(barrier())
    assert info('retained')['retained_from_tso']==previous
    api('POST','/retained/pause');cli('update','retained','--redo-retention-seconds','0');api('POST','/retained/resume')
    ts=barrier();delivered_managed(ts);wait(lambda:info('retained')['retained_from_tso']>=ts,'retention reenabled')
    api('DELETE','/retained');assert managed.exists()
    check('updates or disables retention only after draining, never regresses the floor and preserves the archive on removal')
finally:
    cleanup()
