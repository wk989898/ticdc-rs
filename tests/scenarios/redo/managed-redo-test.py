#!/usr/bin/env python3
"""Managed redo with a cold/unavailable SQL target, crash recovery and API lifecycle."""
import control_test as c
from control_test import *
import sqlite3

c.down_port = (13307 if is_mysql else 4003) + offset
down_port = c.down_port
c.base.update(DOWNSTREAM=f'mysql://root:{"ticdc-rs-demo" if is_mysql else ""}@127.0.0.1:{down_port}')
base=c.base
base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
base.update(SORTER_DIR=str(run/'sorter'))
db='managed_redo_'+run.name.replace('.','_').replace('-','_')
storage=(run/'archives').as_uri()
image=os.environ.get('MYSQL_IMAGE','quay.io/debezium/example-mysql:3.2')
target=None;target_log=None;cid=None

def check(description):print(f'PASS: {label} managed redo {description}',flush=True)
def command(*args):
    result=subprocess.run(args,text=True,capture_output=True,timeout=60)
    assert result.returncode==0,(args,result.stdout,result.stderr)
    return result.stdout.strip()
def target_start():
    global target,target_log
    if is_mysql:
        command('docker','start',cid)
    else:
        binary=command('tiup','--binary','tidb:v8.5.8')
        target_log=open(run/'target.stdout','a')
        config=run/'target.toml';config.write_text(f'tmp-storage-path = "{run}/target-spill"\n')
        target=subprocess.Popen([binary,'--store=unistore',f'--path={run}/target',
            '--host=127.0.0.1','--status-host=127.0.0.1',f'-P={down_port}',f'--status={10083+offset}',
            f'--socket={run}/target.sock',f'--temp-dir={run}/target-tmp',f'--config={config}',
            f'--log-file={run}/target.log'],stdout=target_log,stderr=target_log)
    def ready():
        if target is not None:assert target.poll() is None,(target.returncode,run)
        try:return sql('SELECT 1',True)=='1'
        except AssertionError:return False
    wait(ready,'private SQL target startup',attempts=1200)
def target_stop():
    global target,target_log
    if is_mysql:command('docker','stop','-t','3',cid)
    elif target is not None:
        target.terminate()
        try:target.wait(timeout=20)
        except subprocess.TimeoutExpired:target.kill();target.wait(timeout=10)
        target=None;target_log.close();target_log=None

def consistent(quota=64<<20):return dict(level='eventual',storage=storage,**{'disk-quota-bytes':quota})
def create(id, rules, paused=False, quota=64<<20):
    return api('POST',body=dict(changefeed_id=id,filter=dict(rules=rules),pause=paused,
        snapshot_batch_size=1,replica_config=dict(consistent=consistent(quota))),expected=201)
def manifest():return json.loads((run/'state/changefeeds.json').read_text())
def entry(id):return manifest()['feeds'][id]
def archive(id):return Path(urllib.request.url2pathname(urllib.parse.urlsplit(info(id)['redo']['archive_uri']).path))
def disk_meta(path):
    with sqlite3.connect(path/'archive.sqlite',timeout=1) as conn:
        return json.loads(conn.execute('SELECT json FROM state').fetchone()[0])
def barrier():return int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
def captured(id,ts=None):
    ts=barrier() if ts is None else ts
    def ready():
        state=info(id);assert state['state']!='failed',state
        return state['snapshot_done'] and state['resolved_tso']>=ts
    wait(ready,f'{id} capture frontier',attempts=1800)
    return ts
def delivered(id,ts=None):
    ts=captured(id,ts)
    def ready():
        state=info(id);assert state['state']!='failed',state
        return state['checkpoint_tso']>=ts
    wait(ready,f'{id} delivery frontier',attempts=1800)
    return ts
def same(id,table,fields='id,n'):
    delivered(id);query=f'SELECT {fields} FROM {db}.{table} ORDER BY 1'
    assert sql(query)==sql(query,True),(query,sql(query),sql(query,True),run)
def row_lock(table):
    log=open(run/f'row-lock-{len(locks)}.log','w+')
    env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo' if is_mysql else '')
    proc=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',f'SELECT CONNECTION_ID(); BEGIN; SELECT n FROM {db}.{table} WHERE id=1 FOR UPDATE; SELECT SLEEP(120); ROLLBACK'],env=env,stdout=log,stderr=log)
    locks.append((proc,log))
    def locked():
        log.seek(0);line=log.readline().strip()
        return line.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.{'processlist' if is_mysql else 'cluster_processlist'} WHERE ID={line} AND INFO='SELECT SLEEP(120)'",True)=='1'
    wait(locked,'private target row lock');log.seek(0);connection=int(log.readline());lock_connections.append(connection)
    return connection,proc
def unlock_row(connection,proc):
    sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {connection}',True)
    lock_connections.remove(connection);proc.wait(timeout=15)

try:
    print(f'Managed redo integration artifacts: {run}',flush=True)
    if is_mysql:
        cid=command('docker','create','-p',f'127.0.0.1:{down_port}:3306','-e','MYSQL_ROOT_PASSWORD=ticdc-rs-demo','-e','MYSQL_ROOT_HOST=%',image)
    sql(f'''CREATE DATABASE {db}; CREATE TABLE {db}.a(id INT PRIMARY KEY CLUSTERED,n INT,payload BLOB,j JSON,tm TIME(6),g INT AS(n+1) STORED);
       INSERT INTO {db}.a(id,n,payload,j,tm) VALUES(1,1,X'00ff',JSON_OBJECT('d',CAST('1.0' AS JSON)),'-12:34:56.123456');
       CREATE TABLE {db}.v(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {db}.v VALUES(1,1);
       CREATE TABLE {db}.b(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {db}.b VALUES(1,100);
       CREATE TABLE {db}.normal(id INT PRIMARY KEY CLUSTERED,n INT);
       CREATE TABLE {db}.q(id INT PRIMARY KEY CLUSTERED,n INT,payload BLOB)''')
    server=launch()
    assert api('GET')==dict(total=0,items=[])
    for bad_config in [dict(consistent=dict(level='strict',storage=storage)),dict(consistent=dict(level='eventual',storage='gcs://unsupported/')),dict(consistent=dict(level='eventual',storage=storage,**{'disk-quota-bytes':1})),dict(consistent=dict(level='eventual',storage=storage,**{'flush-interval':1}))]:
        api('POST',body=dict(changefeed_id='invalid',table=f'{db}.a',replica_config=bad_config),expected=400)
    assert api('GET')['total']==0
    initial=create('alpha',[f'{db}.a*',f'{db}.v'],True)
    original=initial['snapshot_tso'];alpha_archive=archive('alpha')
    assert initial['state']=='stopped' and not initial['snapshot_done'] and initial['rows_copied']==0
    assert original>initial['checkpoint_tso'] and not initial['draining']
    assert api('GET','/alpha/tables')['total']==2
    beta=cli('create','beta','--filter',f'{db}.b','--redo-storage',storage,'--redo-disk-quota-bytes',str(64<<20))
    beta_archive=archive('beta');assert beta_archive!=alpha_archive
    captured('beta')
    wait(lambda:info('beta')['redo']['delivery']['state']=='retrying','delivery retry is observable')
    # Selection overlaps are allowed; this ordinary feed still needs the absent SQL target.
    api('POST',body=dict(changefeed_id='overlap',table=f'{db}.a'),expected=400)
    api('POST',body=dict(changefeed_id='normal',table=f'{db}.normal'),expected=400)
    listed=api('GET');assert listed['total']==4 and any(i['id']=='normal' and 'query_error' in i for i in listed['items'])
    check('starts, creates paused source baselines, lists mixed feeds and captures an independent feed with the SQL target absent')
    stop(server,crash=True)
    sql(f'UPDATE {db}.a SET n=2; ALTER TABLE {db}.a ADD COLUMN extra INT DEFAULT 7; UPDATE {db}.b SET n=101')
    server=launch();assert info('alpha')['snapshot_tso']==original and info('alpha')['rows_copied']==0
    captured('beta')
    assert archive('alpha')==alpha_archive and archive('beta')==beta_archive
    check('restarts without SQL while preserving paused baselines, archive generations and running capture progress')
    target_start();same('beta','b')
    api('POST','/alpha/resume');same('alpha','a',"id,n,HEX(payload),JSON_TYPE(JSON_EXTRACT(j,'$.d')),tm,g,extra");same('alpha','v')
    assert info('alpha')['rows_copied']==2 and info('alpha')['snapshot_tso']==original
    api('DELETE','/normal');api('DELETE','/overlap')
    check('replays the original snapshot and offline DDL after SQL recovery, retaining JSON DOUBLE, TIME microseconds and generated values')
    api('POST','/beta/pause')
    beta_gc=info('beta');gc_name=f"{beta_gc['upstream_id']}:redo:{beta_gc['archive_id']}"
    def gc_expiry():return gc_point(gc_name)['expired_at']
    before_expiry=gc_expiry()
    connection,held=row_lock('v')
    tx=json.loads(sql(f'BEGIN; UPDATE {db}.a SET n=20; UPDATE {db}.v SET n=20; COMMIT; SELECT @@tidb_last_txn_info'))
    captured('alpha',tx['commit_ts']);assert info('alpha')['checkpoint_tso']<tx['commit_ts']
    assert sql(f'SELECT n FROM {db}.a',True)=='2'
    sql(f'UPDATE {db}.a SET n=21');captured('alpha')
    with concurrent.futures.ThreadPoolExecutor() as pool:
        request=pool.submit(api,'POST','/alpha/pause')
        wait(lambda:entry('alpha')['draining'] and entry('alpha')['state']=='stopped','durable redo pause intent')
        assert not request.done()
        wait(lambda:gc_expiry()>before_expiry,'paused feed GC lease renews while another pause holds the controller mutex',attempts=300)
        unlock_row(connection,held);request.result(timeout=45)
    api('POST','/beta/resume')
    check('renews a paused feed GC lease independently while another API pause waits on SQL')
    state=info('alpha');assert not state['draining'] and state['checkpoint_tso']<tx['commit_ts']
    assert sql(f'SELECT n FROM {db}.a',True)=='2'
    api('POST','/alpha/resume');same('alpha','a','id,n,g,extra');same('alpha','v')
    check('keeps capture ahead of a blocked SQL transaction and acknowledges pause only after rollback and session drain')
    target_stop()
    wait(lambda:info('alpha')['redo']['delivery']['state']=='retrying','SQL outage is observable')
    tx=json.loads(sql(f'BEGIN; UPDATE {db}.a SET n=30; UPDATE {db}.v SET n=30; COMMIT; SELECT @@tidb_last_txn_info'))
    captured('alpha',tx['commit_ts']);captured('beta');assert info('alpha')['checkpoint_tso']<tx['commit_ts']
    stop(server,crash=True);server=launch();captured('alpha')
    assert api('GET')['total']==2
    target_start();same('alpha','a','id,n,g,extra');same('alpha','v');same('beta','b')
    check('continues capture through SQL shutdown plus controller kill/restart and catches up from the retained archive')
    create('quota',[f'{db}.q'],quota=1<<20);delivered('quota')
    tx=json.loads(sql(f"BEGIN; INSERT INTO {db}.q VALUES"+','.join(f"({i},{i},REPEAT('q',16384))" for i in range(1,129))+'; COMMIT; SELECT @@tidb_last_txn_info'))
    wait(lambda:info('quota')['state']=='failed','redo quota failed closed',attempts=1800)
    assert info('quota')['resolved_tso']<tx['commit_ts'] and 'quota exhausted' in info('quota')['error']
    sql(f'UPDATE {db}.b SET n=102');same('beta','b')
    updated=cli('update','quota','--redo-disk-quota-bytes',str(64<<20))
    assert updated['replica_config']['consistent']['disk-quota-bytes']==64<<20
    changed=consistent();changed['storage']=(run/'other').as_uri()
    api('PUT','/quota',dict(replica_config=dict(consistent=changed)),expected=400)
    api('POST','/quota/resume');same('quota','q','id,n,SHA2(payload,256)')
    check('isolates archive quota failures and updates only a drained feed quota through CLI without changing its storage or checkpoint')
    api('POST','/alpha/pause');before=info('alpha')['resolved_tso']
    sql(f'RENAME TABLE {db}.a TO {db}.a_renamed; UPDATE {db}.a_renamed SET n=40')
    stop(server);server=launch();assert info('alpha')['state']=='stopped' and info('alpha')['resolved_tso']==before
    api('POST','/alpha/resume');same('alpha','a_renamed','id,n,g,extra')
    waiting=api('POST',body=dict(changefeed_id='old_name',table=f'{db}.a',pause=True),expected=201)
    assert waiting['state']=='stopped' and not waiting['present']
    api('DELETE','/old_name')
    same('alpha','a_renamed','id,n,g,extra')
    check('preserves an acknowledged pause across graceful restart and lets an independent task wait for the old name without affecting renamed redo delivery')
    # A killed applier can leave a server-side DML waiting on a row lock.
    # Restart must reclaim precisely that archive's SQL session and replay.
    connection,held=row_lock('v')
    tx=json.loads(sql(f'UPDATE {db}.v SET n=50; SELECT @@tidb_last_txn_info'))
    captured('alpha',tx['commit_ts'])
    process='processlist' if is_mysql else 'cluster_processlist'
    wait(lambda:sql(f"SELECT COUNT(*) FROM information_schema.{process} WHERE INSTR(INFO,'DELETE FROM `{db}`.`v`')>0 AND ID!=CONNECTION_ID()",True)!='0','applier DML blocked')
    stop(server,crash=True);server=launch()
    captured('beta')
    unlock_row(connection,held);same('alpha','v')
    check('reclaims a dead controller SQL session before replay while independent capture remains live')
    # Pause and removal must also drain a DDL that outlived its dead client.
    connection,held=read_lock(f'{db}.v') if is_mysql else row_lock('v')
    sql(f'ALTER TABLE {db}.v ADD COLUMN crash_col INT DEFAULT 17');captured('alpha')
    marker=f"/*ticdc-rs:redo:managed:{info('alpha')['archive_id']}*/ "
    active=f"SELECT COUNT(*) FROM information_schema.{process} WHERE LEFT(CAST(INFO AS BINARY),{len(marker)})=CAST('{marker}' AS BINARY)"
    wait(lambda:sql(active,True)=='1','tagged managed redo DDL waiting on metadata lock')
    before=info('alpha')['checkpoint_tso']
    with concurrent.futures.ThreadPoolExecutor() as pool:
        request=pool.submit(api,'POST','/alpha/pause')
        wait(lambda:entry('alpha')['state']=='stopped' and entry('alpha')['draining'],'pause persisted before DDL drain')
        stop(server,crash=True);disconnected(request)
    assert sql(active,True)=='1'
    server=launch()
    if not is_mysql:unlock_row(connection,held)
    wait(lambda:not info('alpha')['draining'],'interrupted pause completes its SQL drain',attempts=1200)
    assert info('alpha')['state']=='stopped' and info('alpha')['checkpoint_tso']==before
    if is_mysql:
        unlock(connection,held)
        assert sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{db}' AND table_name='v' AND column_name='crash_col'",True)=='0'
    assert sql(active,True)=='0'
    api('POST','/alpha/resume');same('alpha','v','id,n,crash_col')
    check('finishes an interrupted pause by cancelling only its dead tagged DDL, then replays the retained intent on resume')
    sql(f'CREATE TABLE {db}.remove_me(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {db}.remove_me VALUES(1,1)')
    create('remove_me',[f'{db}.remove_me']);delivered('remove_me');retained=archive('remove_me')
    connection,held=read_lock(f'{db}.remove_me') if is_mysql else row_lock('remove_me')
    sql(f'ALTER TABLE {db}.remove_me ADD COLUMN abandoned INT DEFAULT 9');captured('remove_me')
    marker=f"/*ticdc-rs:redo:managed:{info('remove_me')['archive_id']}*/ "
    active=f"SELECT COUNT(*) FROM information_schema.{process} WHERE LEFT(CAST(INFO AS BINARY),{len(marker)})=CAST('{marker}' AS BINARY)"
    wait(lambda:sql(active,True)=='1','removal DDL blocked')
    with concurrent.futures.ThreadPoolExecutor() as pool:
        request=pool.submit(api,'DELETE','/remove_me')
        wait(lambda:entry('remove_me')['state']=='removing','durable redo removal intent')
        stop(server,crash=True);disconnected(request)
    server=launch()
    if not is_mysql:unlock_row(connection,held)
    wait(lambda:'remove_me' not in manifest()['feeds'],'interrupted removal recovered',attempts=1200)
    api('GET','/remove_me',expected=404)
    if is_mysql:unlock(connection,held)
    assert retained.exists() and sql(f'SELECT n FROM {db}.remove_me',True)=='1'
    if is_mysql:assert sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{db}' AND table_name='remove_me' AND column_name='abandoned'",True)=='0'
    assert sql(active,True)=='0'
    check('completes an interrupted removal without an orphan DDL while retaining its archive and existing target rows')
    old=info('quota');old_archive=archive('quota');old_id=old['archive_id']
    api('DELETE','/quota')
    assert old_archive.exists() and sql(f'SELECT COUNT(*) FROM {db}.q',True)=='128'
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.redo_checkpoints WHERE id='{old_id}'",True)=='0'
    recreated=api('POST',body=dict(changefeed_id='quota',filter=dict(rules=[f'{db}.q']),snapshot=False,replica_config=dict(consistent=consistent())),expected=201)
    delivered('quota');assert recreated['archive_id']!=old_id and archive('quota')!=old_archive
    check('removes delivery metadata and reservations while retaining data/archive, then reuses the ID with a new archive generation')
    for id in ['alpha','beta','quota']:api('DELETE',f'/{id}')
    assert api('GET')==dict(total=0,items=[])
    stop(server)
finally:
    cleanup()
    if is_mysql and cid is not None:
        subprocess.run(['docker','rm','-f',cid],capture_output=True,timeout=30)
    elif target is not None:target_stop()
