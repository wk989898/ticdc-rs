#!/usr/bin/env python3
"""Redo snapshot publication and real MySQL DDL commit/intent crash windows."""
from control_test import *
import sqlite3

base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
base.update(SNAPSHOT='1',SNAPSHOT_BATCH_SIZE='1',SORTER_MEMORY_QUOTA_BYTES=str(1<<20),SORTER_DIR=str(run/'sorter'))
offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')
db='redo_recovery_'+run.name.replace('.','_').replace('-','_')
archive=run/'archive';uri=archive.as_uri()

def meta():
    with sqlite3.connect(archive/'archive.sqlite') as conn:
        row=conn.execute('SELECT json FROM state').fetchone()
        if row is None:raise sqlite3.OperationalError('archive is not initialized')
        return json.loads(row[0])
def capture():
    log=open(run/f'capture-{len(servers)}.log','w')
    proc=subprocess.Popen([str(root/'target/debug/ticdc-rs'),'redo','capture','--storage',uri,'--filter',f'{db}.*','--no-apply'],env=base,stdout=log,stderr=log)
    servers.append((proc,log));return proc

def captured(proc):
    ts=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        assert proc.poll() is None,(proc.returncode,run)
        try:
            state=meta()
            return state['capture']['snapshot_done'] and state['resolved']>=ts
        except (sqlite3.Error,FileNotFoundError):return False
    wait(ready,'redo snapshot/source frontier',attempts=2400)

def apply_process(*options):
    log=open(run/f'apply-{len(servers)}.log','w')
    proc=subprocess.Popen([str(root/'target/debug/ticdc-rs'),'redo','apply','--format=json','--storage',uri,*map(str,options)],env=offline,stdout=log,stderr=log)
    servers.append((proc,log));return proc

def apply():
    proc=apply_process();assert proc.wait(timeout=120)==0,(proc.returncode,run)

def cp():return int(sql(f"SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id='{meta()['id']}'",True))

def same(table,fields):
    query=f'SELECT {fields} FROM {db}.{table} ORDER BY 1'
    assert sql(query)==sql(query,True),(query,run)

def check(description):print(f'PASS: {label} redo recovery {description}',flush=True)

def lock_pending():
    id=meta()['id'];log=open(run/f'intent-lock-{len(locks)}.log','w+')
    env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo')
    proc=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',f"SELECT CONNECTION_ID(); BEGIN; SELECT ts FROM tidb_cdc.redo_pending WHERE id='{id}' FOR UPDATE; SELECT SLEEP(120); ROLLBACK"],env=env,stdout=log,stderr=log)
    locks.append((proc,log))
    def locked():
        log.seek(0);line=log.readline().strip()
        return line.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={line} AND INFO='SELECT SLEEP(120)'",True)=='1'
    wait(locked,'durable redo intent row lock');log.seek(0);connection=int(log.readline());lock_connections.append(connection)
    return connection,proc

try:
    print(f'Redo recovery artifacts: {run}',flush=True)
    sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.snap(id INT PRIMARY KEY CLUSTERED,n INT,payload BLOB); INSERT INTO {db}.snap VALUES'+','.join(f"({i},{i},REPEAT('s',4096))" for i in range(1,1025)))
    proc=capture()
    def partial():
        assert proc.poll() is None,(proc.returncode,run)
        try:return 5<meta()['capture']['copied']<1024
        except sqlite3.Error:return False
    wait(partial,'partial persistent redo snapshot')
    stop(proc,crash=True)
    state=meta();assert state['resolved']==state['base'] and not state['capture']['snapshot_done']
    # Freeze the partial archive before invoking replay; capture must not
    # finish the snapshot while this assertion is being scheduled.
    applying=apply_process('--until-ts',state['capture']['baseline'])
    assert applying.wait(timeout=30)!=0
    assert 'initial snapshot is incomplete' in Path(servers[-1][1].name).read_text()
    sql(f'UPDATE {db}.snap SET n=9999 WHERE id=1; DELETE FROM {db}.snap WHERE id=2; ALTER TABLE {db}.snap ADD COLUMN extra INT DEFAULT 7')
    proc=capture();captured(proc);stop(proc)
    resumed=meta();assert resumed['capture']['baseline']==state['capture']['baseline']
    state=resumed
    assert state['capture']['copied']==1024 and state['capture']['snapshot_done']
    apply();same('snap','id,n,SHA2(payload,256),extra')
    check('keeps partial snapshots below the public resolved watermark and resumes the original TSO/cursor after kill plus offline DDL')
    if is_mysql:
        proc=capture()
        sql(f'CREATE TABLE {db}.c1(id INT PRIMARY KEY CLUSTERED,n INT); CREATE TABLE {db}.c2 LIKE {db}.c1; INSERT INTO {db}.c1 VALUES(1,100); INSERT INTO {db}.c2 VALUES(2,200)')
        captured(proc);stop(proc);apply()
        # A RENAME that swaps table contents cannot be replayed by comparing
        # names/columns. The atomic metadata witness must prove it committed.
        for kind in ['rename','add','truncate']:
            proc=capture()
            query={
                'rename':f'RENAME TABLE {db}.c1 TO {db}.tmp,{db}.c2 TO {db}.c1,{db}.tmp TO {db}.c2',
                'add':f'ALTER TABLE {db}.c1 ADD COLUMN extra INT DEFAULT 9',
                'truncate':f'TRUNCATE TABLE {db}.c1',
            }[kind]
            sql(query);captured(proc);stop(proc)
            # Limit replay to this DDL's TSO, so an earlier idle resolved
            # interval cannot change the checkpoint during window setup.
            with sqlite3.connect(archive/'archive.sqlite') as conn:
                row=conn.execute('SELECT ts FROM events WHERE kind=2 AND ts>? ORDER BY ts DESC,seq DESC LIMIT 1',(cp().to_bytes(8,'big'),)).fetchone()
                ddl_ts=int.from_bytes(row[0],'big')
            connection,held=read_lock(f'{db}.c1')
            applying=apply_process('--until-ts',ddl_ts)
            def waiting_ddl():
                assert applying.poll() is None,(applying.returncode,run)
                return sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE INSTR(INFO,'{query.split()[0]}')>0 AND STATE='Waiting for table metadata lock'",True)!='0'
            wait(waiting_ddl,'redo DDL metadata lock')
            intent,held_intent=lock_pending();before=cp();unlock(connection,held)
            def committed():
                if kind=='rename':return sql(f'SELECT n FROM {db}.c1',True)=='200'
                if kind=='add':return sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{db}' AND table_name='c1' AND column_name='extra'",True)=='1'
                return sql(f'SELECT COUNT(*) FROM {db}.c1',True)=='0'
            wait(committed,'DDL committed before intent completion')
            assert cp()==before<ddl_ts
            stop(applying,crash=True);unlock(intent,held_intent)
            wait(lambda:sql(f"SELECT IS_FREE_LOCK('ticdc-redo-{meta()['id']}')",True)=='1','DDL owner session released')
            assert cp()==before
            apply()
            same('c1','id,n,extra' if kind!='rename' else 'id,n');same('c2','id,n')
            assert sql(f"SELECT COUNT(*) FROM tidb_cdc.redo_pending WHERE id='{meta()['id']}'",True)=='0'
            check(f'recovers {kind.upper()} after SQL committed but before intent completion/checkpoint, without a second cyclic rename')
finally:cleanup()
