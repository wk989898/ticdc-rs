#!/usr/bin/env python3
"""Keep a real accepted TiDB index identity until explicit rewind can drain it."""
import hashlib
from control_test import *

assert not is_mysql
binary = Path(os.environ.get('DDL_REPLAY_BINARY', root/'target/debug/ticdc-rs')).resolve()
digest = hashlib.sha256(binary.read_bytes()).hexdigest()
db = 'rewind_' + re.sub('[^A-Za-z0-9]', '_', run.name)
checks, saved = [], {}
receipt = dict(completed=False, checks=checks, binary_sha256=digest)


def check(text):
    checks.append(text)
    print('PASS: TiDB DDL rewind',text,flush=True)


def native(path, body):
    request = urllib.request.Request(f'http://127.0.0.1:{port}/api/v2/'+path,
        data=json.dumps(body).encode(), headers={'Content-Type':'application/json'})
    with urllib.request.urlopen(request,timeout=45) as response:
        return json.load(response)


def caught(feed='async'):
    barrier = int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))

    def ready():
        value = info(feed)
        assert value['state']!='failed',value
        return value.get('checkpoint_tso',value.get('checkpoint_ts',0))>=barrier

    wait(ready,'async source barrier',attempts=1800)


try:
    print('Async DDL rewind artifacts:',run,flush=True)
    for variable in ['tidb_enable_dist_task','tidb_ddl_enable_fast_reorg','tidb_ddl_reorg_worker_cnt','tidb_ddl_reorg_batch_size']:
        saved[variable] = sql('SELECT @@GLOBAL.'+variable,True)
    sql('SET GLOBAL tidb_enable_dist_task=OFF;SET GLOBAL tidb_ddl_enable_fast_reorg=OFF;'
        'SET GLOBAL tidb_ddl_reorg_worker_cnt=1;SET GLOBAL tidb_ddl_reorg_batch_size=32',True)
    setup=f'CREATE DATABASE {db};CREATE TABLE {db}.t(id INT PRIMARY KEY,n INT);INSERT INTO {db}.t VALUES(0,0);'
    for i in range(20):
        setup+=f'INSERT INTO {db}.t SELECT id+{1<<i},n+{1<<i} FROM {db}.t;'
    sql(setup);sql(setup,True)
    launch(binary=binary)
    native('changefeeds',dict(changefeed_id='async',sink_uri=base['DOWNSTREAM']+'/?read-timeout=50ms',
        replica_config=dict(filter=dict(rules=[db+'.*']))))
    caught()
    sql(f'ALTER TABLE {db}.t ADD INDEX idx_n(n);UPDATE {db}.t SET n=900001 WHERE id=1')
    identity=[]

    def accepted():
        value=metadata('async','job_id,ts','ddl_jobs')
        fields=value.split('\t')
        if len(fields)!=2 or not all(v.isdigit() for v in fields):return False
        job,ts=map(int,fields)
        if int(metadata('async'))<ts:return False
        if sql(f"SELECT COUNT(*) FROM information_schema.ddl_jobs WHERE JOB_ID={job} AND STATE IN ('running','queueing')",True)!='1':return False
        identity[:]=[job,ts]
        return sql(f'SELECT n FROM {db}.t WHERE id=1',True)=='900001'

    wait(accepted,'real accepted index and DML progress',attempts=1800)
    job,ts=identity
    api('POST','/async/pause')
    assert metadata('async','job_id','ddl_jobs')==str(job)
    assert sql(f"SELECT COUNT(*) FROM information_schema.ddl_jobs WHERE JOB_ID={job} AND STATE IN ('running','queueing')",True)=='1'
    check('ordinary pause preserves the accepted target index while its acknowledged DML remains committed')

    with concurrent.futures.ThreadPoolExecutor() as pool:
        pending=pool.submit(native,'changefeeds/async/resume',dict(overwrite_checkpoint_ts=ts-1))

        def recorded():
            value=json.loads((run/'state/changefeeds.json').read_text())['feeds']['async']
            return value.get('resume') is not None

        wait(recorded,'durable explicit resume plan')
        time.sleep(.25)
        assert not pending.done(),pending.result()
        assert metadata('async','job_id,done','ddl_jobs')==f'{job}\t0'
        assert sql(f"SELECT COUNT(*) FROM information_schema.ddl_jobs WHERE JOB_ID={job} AND STATE IN ('running','queueing')",True)=='1'
        receipt['inflight']=dict(job_id=job,ddl_ts=ts,checkpoint=int(metadata('async')),
                                resume=json.loads((run/'state/changefeeds.json').read_text())['feeds']['async']['resume'])
        check('an explicit rewind waits behind the live target job and retains both its SQL identity and the durable resume plan')
        sql('SET GLOBAL tidb_ddl_reorg_worker_cnt=4;SET GLOBAL tidb_ddl_reorg_batch_size=256',True)
        pending.result(timeout=45)

    caught()
    assert sql(f"SELECT COUNT(*) FROM information_schema.ddl_jobs WHERE DB_NAME='{db}' AND QUERY LIKE '%idx_n%'",True)=='1'
    assert sql(f"SELECT STATE FROM information_schema.ddl_jobs WHERE JOB_ID={job}",True) in ['done','synced']
    assert metadata('async','COUNT(*)','pending_ddl')=='0'
    query=f'SELECT COUNT(*),SUM(n) FROM {db}.t'
    assert sql(query)==sql(query,True)
    assert sql(f'SELECT COUNT(*) FROM {db}.t',True)=='1048576'
    assert metadata('async','rows_copied','snapshots')=='0'
    receipt['completed_job_id']=job
    api('DELETE','/async')
    check('after drain, rewind replays the retained interval with one target index job, matching all 1,048,576 rows and no snapshot recopy')
    short=db+'_short'
    native('changefeeds',dict(changefeed_id='short',sink_uri=base['DOWNSTREAM']+'/?read-timeout=1ms',
        replica_config=dict(filter=dict(rules=[short+'.*']))))
    sql(f'CREATE DATABASE {short} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
    caught('short')
    assert sql(f"SELECT DEFAULT_COLLATION_NAME FROM information_schema.schemata WHERE schema_name='{short}'",True)=='utf8mb4_bin'
    sql(f'ALTER DATABASE {short} CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci')
    caught('short')
    assert sql(f"SELECT DEFAULT_COLLATION_NAME FROM information_schema.schemata WHERE schema_name='{short}'",True)=='utf8mb4_general_ci'
    sql(f'DROP DATABASE {short}');caught('short')
    assert sql(f"SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='{short}'",True)=='0'
    rows=metadata('short','ts,job_id,done','ddl_jobs').splitlines()
    assert len(rows)==3 and all(len(v:=row.split('\t'))==3 and v[1].isdigit() and v[2]=='1' for row in rows),rows
    receipt['short_timeout_schema_jobs']=rows
    api('DELETE','/short')
    check('CREATE, ALTER and DROP DATABASE finish through real TiDB job identity polling after the 1 ms client deadline expires')
    receipt['completed']=True
finally:
    cleanup()
    for variable,value in reversed(list(saved.items())):
        sql(f'SET GLOBAL {variable}={value}',True)
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==digest,
                   owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
