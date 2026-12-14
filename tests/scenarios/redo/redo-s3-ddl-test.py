#!/usr/bin/env python3
"""MySQL implicit DDL commit/intent recovery with completely cold S3 readers."""
from control_test import *
from s3_test import Storage
import shutil

assert is_mysql,'S3 DDL commit-window test requires real MySQL'
store=Storage(os.environ['S3_TEST_ENDPOINT'],os.environ['S3_TEST_BUCKET'],os.environ['AWS_ACCESS_KEY_ID'],os.environ['AWS_SECRET_ACCESS_KEY'])
uri=store.uri('ddl/'+run.name)
db='redo_s3_ddl_'+run.name.replace('.','_').replace('-','_')
base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
base.update(SNAPSHOT='1',SNAPSHOT_BATCH_SIZE='2',SORTER_DIR=str(run/'sorter'),REDO_CACHE_DIR=str(run/'writer-cache'))
offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1',REDO_CACHE_DIR=str(run/'reader-cache'))
def check(text):print(f'PASS: MySQL S3 redo DDL {text}',flush=True)
def meta():return store.meta(uri)
def cp():return int(sql(f"SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id='{meta()['id']}'",True))
def capture(primary=False):
    log=open(run/f'capture-{len(servers)}.log','w')
    args=[str(root/'target/debug/ticdc-rs'),'redo','capture','--storage',uri,'--filter',f'{db}.*']
    if not primary:args+=['--no-apply']
    proc=subprocess.Popen(args,env=base,stdout=log,stderr=log);servers.append((proc,log));return proc
def captured(proc,primary=False):
    ts=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        assert proc.poll() is None,(proc.returncode,run)
        try:
            state=meta();return state and state['capture']['snapshot_done'] and state['resolved']>=ts and (not primary or state['checkpoint']>=ts)
        except store.s3.exceptions.NoSuchKey:return False
    wait(ready,'S3 DDL source frontier',attempts=1800)
def applying(*options):
    log=open(run/f'apply-{len(servers)}.log','w')
    proc=subprocess.Popen([str(root/'target/debug/ticdc-rs'),'redo','apply','--format=json','--storage',uri,*map(str,options)],env=offline,stdout=log,stderr=log);servers.append((proc,log));return proc
def apply():
    proc=applying();assert proc.wait(timeout=120)==0,(proc.returncode,run,Path(servers[-1][1].name).read_text())
def equal(table,fields):
    query=f'SELECT {fields} FROM {db}.{table} ORDER BY 1';assert sql(query)==sql(query,True),(query,run)
def lock_pending():
    id=meta()['id'];log=open(run/f'intent-lock-{len(locks)}.log','w+')
    proc=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',f"SELECT CONNECTION_ID(); BEGIN; SELECT ts FROM tidb_cdc.redo_pending WHERE id='{id}' FOR UPDATE; SELECT SLEEP(120); ROLLBACK"],env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo'),stdout=log,stderr=log);locks.append((proc,log))
    def ready():
        log.seek(0);line=log.readline().strip()
        return line.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={line} AND INFO='SELECT SLEEP(120)'",True)=='1'
    wait(ready,'S3 DDL pending intent lock');log.seek(0);connection=int(log.readline());lock_connections.append(connection);return connection,proc
try:
    print(f'S3 DDL crash artifacts: {run}',flush=True)
    sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.c1(id INT PRIMARY KEY CLUSTERED,n INT); CREATE TABLE {db}.c2 LIKE {db}.c1; INSERT INTO {db}.c1 VALUES(1,100); INSERT INTO {db}.c2 VALUES(2,200)')
    proc=capture();captured(proc);stop(proc);apply()
    previous_seq=store.root(uri)['last_seq']
    for kind in ['rename','add','truncate']:
        proc=capture()
        query=dict(rename=f'RENAME TABLE {db}.c1 TO {db}.tmp,{db}.c2 TO {db}.c1,{db}.tmp TO {db}.c2',add=f'ALTER TABLE {db}.c1 ADD COLUMN extra INT DEFAULT 9',truncate=f'TRUNCATE TABLE {db}.c1')[kind]
        # Commit an earlier DML transaction in the same apply invocation. On
        # crash the SQL checkpoint skips that transaction, so rebuilding with
        # fresh SQLite rowids would shift this DDL's pending/witness identity.
        sql(f'UPDATE {db}.c2 SET n=n+1');sql(query);captured(proc);stop(proc)
        ddl_ts=max(s['max_ts'] for s in store.catalog(uri).values() if '_ddl_' in s['name'] and s['max_ts']>cp())
        connection,held=read_lock(f'{db}.c1');applier=applying('--until-ts',ddl_ts)
        def blocked():
            assert applier.poll() is None,(applier.returncode,run)
            return sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE INSTR(INFO,'{query.split()[0]}')>0 AND STATE='Waiting for table metadata lock'",True)!='0'
        wait(blocked,'S3 applier DDL metadata lock')
        intent,held_intent=lock_pending();before=cp();saved=sql(f"SELECT ts,seq FROM tidb_cdc.redo_pending WHERE id='{meta()['id']}'",True)
        expected_seq=max(s['last_seq'] for s in store.catalog(uri).values() if '_ddl_' in s['name'] and s['max_ts']==ddl_ts)
        assert int(saved.split('\t')[1])==expected_seq
        unlock(connection,held)
        def committed():
            if kind=='rename':return sql(f'SELECT n FROM {db}.c1',True)==sql(f'SELECT n FROM {db}.c1')
            if kind=='add':return sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{db}' AND table_name='c1' AND column_name='extra'",True)=='1'
            return sql(f'SELECT COUNT(*) FROM {db}.c1',True)=='0'
        wait(committed,'S3 DDL SQL committed before pending intent completion')
        assert cp()==before<ddl_ts
        stop(applier,crash=True);unlock(intent,held_intent)
        wait(lambda:sql(f"SELECT IS_FREE_LOCK('ticdc-redo-{meta()['id']}')",True)=='1','killed S3 DDL SQL session released')
        assert cp()==before and sql(f"SELECT ts,seq FROM tidb_cdc.redo_pending WHERE id='{meta()['id']}'",True)==saved
        shutil.rmtree(run/'reader-cache')
        apply();equal('c1','id,n' if kind=='rename' else 'id,n,extra');equal('c2','id,n')
        assert sql(f"SELECT COUNT(*) FROM tidb_cdc.redo_pending WHERE id='{meta()['id']}'",True)=='0'
        witness_prefix='redo_'+meta()['id'].replace('-','')[:16]+'_'
        assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='tidb_cdc' AND LEFT(table_name,{len(witness_prefix)})='{witness_prefix}'",True)=='0'
        check(f'recovers {kind.upper()} after implicit SQL commit and process kill with all reader cache deleted; keeps the original intent/witness identity and data')
        # Expired pins from killed independent readers remain conservative. A
        # new pin cleans them after TTL, then primary delivery can authorize GC.
        wait(lambda:all(p['expires']<=int(time.time()) for p in store.root(uri)['readers'].values()),'killed independent reader pin expires',attempts=900)
        apply()
        proc=capture(True);captured(proc,True);stop(proc)
        p=subprocess.run([str(root/'target/debug/ticdc-rs'),'redo','gc','--storage',uri],env=base,text=True,capture_output=True,timeout=120);assert p.returncode==0,(p.stdout,p.stderr)
        assert not store.catalog(uri)
        now_seq=store.root(uri)['last_seq'];assert now_seq>previous_seq;previous_seq=now_seq
        shutil.rmtree(run/'writer-cache');shutil.rmtree(run/'reader-cache')
    check('never reuses record identities after fully pruning the catalog and deleting both writer and reader caches between DDL transactions')
finally:cleanup()
