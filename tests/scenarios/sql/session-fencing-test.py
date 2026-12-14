#!/usr/bin/env python3
"""Real SQL worker session fencing with SIGSTOP, takeover and stale epochs.

This covers worker data connections, including their DDL and checkpoints.
It does not certify arbitrary suspended API handlers or broker producers.
"""
import hashlib
from control_test import *

checks, suspended = [], set()
receipt = dict(completed=False, checks=checks, scope='managed worker SQL connections')
binary_hash = hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest()
db = 'session_' + re.sub('[^A-Za-z0-9]', '_', run.name)
single, multi = db+'.single', db+'_multi.t'
processlist = 'processlist' if is_mysql else 'cluster_processlist'

def check(text):
    checks.append(text)
    print('PASS:', label, 'SQL session', text, flush=True)

def ownership():
    prefix = f'/tidb/cdc/{cdc_cluster}/__cdc_meta__/owner'
    return etcd_request('range', dict(key=encoded(prefix),
        range_end=encoded(prefix[:-1]+chr(ord(prefix[-1])+1)))).get('kvs', [])

def session(feed):
    rows = sql(f"SELECT etcd_cluster,epoch,session_id,HEX(token) FROM tidb_cdc.worker_sessions WHERE feed='{key(feed)}'", True).split('\t')
    assert len(rows) == 4, (feed, rows, run)
    return dict(cluster=int(rows[0]), epoch=int(rows[1]), id=int(rows[2]), token=rows[3])

def lockname(feed):
    return 'ticdc-rs:' + hashlib.sha256(key(feed).encode()).hexdigest()[:40]

def holder(feed):
    value = sql(f"SELECT IS_USED_LOCK('{lockname(feed)}')", True)
    return None if value in ['NULL','0'] else int(value)

def exists(connection):
    return int(sql(f'SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={connection}', True)) != 0

def caught(at, feed, table, columns='id,n'):
    barrier = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        value = api('GET', '/'+feed, at=at)
        assert value['state'] == 'normal', value
        return value['snapshot_done'] and value['checkpoint_tso'] >= barrier
    wait(ready, feed+' checkpoint catches up')
    query = f'SELECT {columns} FROM {table} ORDER BY id'
    assert sql(query) == sql(query, True), (feed, sql(query), sql(query, True), run)

def suspend(proc):
    proc.send_signal(signal.SIGSTOP)
    suspended.add(proc)

def resume_process(proc):
    proc.send_signal(signal.SIGCONT)
    suspended.discard(proc)

def kill_session(connection):
    sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {connection}', True)

def probe(feed):
    log = open(run/f'lock-holder-{len(locks)}.log','w+')
    environment = dict(os.environ, MYSQL_PWD='ticdc-rs-demo' if is_mysql else '')
    name = lockname(feed) if feed else 'unrelated:'+hashlib.sha256(run.name.encode()).hexdigest()[:40]
    query = f"SELECT CONNECTION_ID(); SELECT GET_LOCK('{name}',0); SELECT SLEEP(120)"
    p = subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}',
        '-uroot','-NB','-e',query],env=environment,stdout=log,stderr=log)
    locks.append((p,log))
    def ready():
        assert p.poll() is None, run
        log.seek(0)
        lines = log.read().splitlines()
        return len(lines) >= 2 and lines[0].isdigit() and lines[1] == '1'
    wait(ready,'newer lock probe')
    log.seek(0)
    connection = int(log.readline())
    lock_connections.append(connection)
    return p, connection

try:
    sql(f'CREATE DATABASE {db}; CREATE TABLE {single}(id INT,n INT); INSERT INTO {single} VALUES(1,10); '
        f'CREATE DATABASE {db}_multi; CREATE TABLE {multi}(id INT PRIMARY KEY,n INT); INSERT INTO {multi} VALUES(1,20)')
    old = launch()
    api('POST',body=dict(changefeed_id='single',table=single,replica_config={"force_replicate":True}),expected=201)
    api('POST',body=dict(changefeed_id='multi',filter=dict(rules=[db+'_multi.*'])),expected=201)
    caught(port,'single',single)
    caught(port,'multi',multi)
    owner = ownership()[0]
    for feed in ['single','multi']:
        state = session(feed)
        receipt.setdefault('initial_sessions', {})[feed] = dict(state, holder=holder(feed), owner_revision=int(owner['create_revision']))
        assert state['epoch'] == int(owner['create_revision']) and holder(feed) is not None and (not is_mysql or holder(feed) == state['id']), (feed,receipt['initial_sessions'],run)
    check('single-table and catalog workers hold locks on their actual data sessions at the etcd election revision')

    first = session('single')
    unrelated, unrelated_id = probe(None)
    dead_token = hashlib.sha256(run.name.encode()).hexdigest()[:32]
    sql(f"INSERT INTO tidb_cdc.worker_connections VALUES('{key('single')}',UNHEX('{dead_token}'),{first['cluster']},{first['epoch']},{unrelated_id})",True)
    kill_session(first['id'])
    sql(f'INSERT INTO {single} VALUES(2,20)')
    caught(port,'single',single)
    second = session('single')
    assert second['id'] != first['id'] and second['epoch'] == first['epoch']
    assert holder('single') is not None and (not is_mysql or holder('single') == second['id']) and second['token'] != first['token']
    check('an ordinary SQL reconnect reclaims its data-session lock without changing owner epoch or skipping source rows')
    assert unrelated.poll() is None and exists(unrelated_id)
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE feed='{key('single')}' AND token=UNHEX('{dead_token}')",True) == '0'
    kill_session(unrelated_id)
    lock_connections.remove(unrelated_id)
    unrelated.wait(timeout=10)
    check('stale registrations without a live unique witness are removed without killing an unrelated reused connection ID')

    blocking = []
    if is_mysql:
        blocking = [read_lock(single), read_lock(multi)]
        sql(f'INSERT INTO {single} VALUES(3,30); ALTER TABLE {multi} ADD extra INT DEFAULT 7')
        marker = f'/*ticdc-rs:{key("multi")}*/ '
        wait(lambda: bool(sql(f"SELECT ID FROM information_schema.processlist WHERE LEFT(CAST(INFO AS BINARY),{len(marker)})=CAST('{marker}' AS BINARY)",True)), 'old catalog DDL waits for metadata lock')
        ddl_id = int(sql(f"SELECT ID FROM information_schema.processlist WHERE LEFT(CAST(INFO AS BINARY),{len(marker)})=CAST('{marker}' AS BINARY)",True))
        ddl_role = sql(f"SELECT CAST(feed AS CHAR) FROM tidb_cdc.worker_connections WHERE session_id={ddl_id} AND LEFT(feed,{len(key('multi'))+5})=CAST('{key('multi')}/ddl/' AS BINARY)",True)
        assert ddl_role.startswith(key('multi')+'/ddl/'), (ddl_id,ddl_role,run)
        ddl_token = sql(f"SELECT HEX(token) FROM tidb_cdc.worker_connections WHERE feed='{ddl_role}' AND session_id={ddl_id}",True)
        assert len(ddl_token)==32,(ddl_role,ddl_token,run)
        receipt['blocked_control_ddl'] = dict(session_id=ddl_id,role=ddl_role,token=ddl_token)

        wait(lambda: bool(sql(f"SELECT ID FROM information_schema.processlist WHERE ID={session('single')['id']} AND (INFO LIKE '%INSERT%' OR INFO LIKE '%REPLACE%')",True)), 'old single-table transaction waits for data lock')
    else:
        sql(f'INSERT INTO {single} VALUES(3,30); ALTER TABLE {multi} ADD extra INT DEFAULT 7')
        caught(port,'single',single)
        caught(port,'multi',multi,'id,n,extra')
    stale = {feed:session(feed) for feed in ['single','multi']}
    suspend(old)
    wait(lambda: not ownership(), 'suspended owner lease expires', attempts=250)
    assert old.poll() is None
    assert all(holder(feed) is not None and exists(value['id']) and (not is_mysql or holder(feed) == value['id']) for feed,value in stale.items())
    check('SIGSTOP expires native ownership while the old process and SQL lock holders remain alive')

    fresh = launch(directory=run/'successor',at=port+1)
    for feed,value in stale.items():
        assert not exists(value['id']), (feed,value,run)
    if is_mysql:
        assert not exists(ddl_id), (ddl_id,receipt['blocked_control_ddl'],run)
        assert sql(f"SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE feed='{ddl_role}' AND token=UNHEX('{ddl_token}') AND IS_USED_LOCK(CONCAT('ticdc-rs-session:',LEFT(SHA2(token,256),40))) IS NOT NULL",True)=='0'
        # GET_LOCK, rather than KILL's acknowledgement, proves these sessions
        # drained even while the original user-table blockers remain held.
        check('takeover kills and drains the blocked old DML and DDL sessions before starting successor workers')
        for connection,p in blocking:
            unlock(connection,p)
    caught(port+1,'single',single)
    caught(port+1,'multi',multi,'id,n,extra')
    for feed,value in stale.items():
        new = session(feed)
        assert new['epoch'] > value['epoch'] and new['id'] != value['id'] and holder(feed) is not None and (not is_mysql or holder(feed) == new['id'])
    assert sql(f'SELECT COUNT(*) FROM {single}',True) == '3'
    check('a different data directory advances both worker epochs and recovers exact rows and pending schema changes')

    api('POST','/single/pause',at=port+1)
    paused_checkpoint = api('GET','/single',at=port+1)['checkpoint_tso']
    sql(f'INSERT INTO {single} VALUES(4,40); INSERT INTO {multi} VALUES(2,30,8)')
    caught(port+1,'multi',multi,'id,n,extra')
    resume_process(old)
    assert old.wait(timeout=15) == 1
    assert fresh.poll() is None
    assert api('GET','/single',at=port+1)['checkpoint_tso'] == paused_checkpoint
    assert sql(f'SELECT COUNT(*) FROM {single}',True) == '3'
    api('POST','/single/resume',at=port+1)
    caught(port+1,'single',single)
    assert sql(f'SELECT COUNT(*) FROM {single}',True) == '4'
    check('resuming the stale process cannot reconnect, undo a successor pause or duplicate keyless inserts')

    # Keep etcd ownership live: the SQL epoch alone must reject this reconnect
    # before it can kill the deliberately newer named-lock holder.
    prior = session('multi')
    started = time.monotonic()
    suspend(fresh)
    kill_session(prior['id'])
    outsider, outsider_id = probe('multi')
    sql(f"UPDATE tidb_cdc.worker_sessions SET epoch={prior['epoch']+1},session_id={outsider_id} WHERE feed='{key('multi')}'",True)
    assert ownership(), run
    receipt['stale_epoch_pause_seconds'] = time.monotonic()-started
    resume_process(fresh)
    assert fresh.wait(timeout=15) == 1
    # A new registration at the old epoch proves the reconnect passed its
    # etcd ownership check and reached the SQL epoch rejection path.
    attempts = sql(f"SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE feed='{key('multi')}' AND epoch={prior['epoch']} AND token<>UNHEX('{prior['token']}')",True)
    assert int(attempts) > 0, (attempts, run)
    assert outsider.poll() is None and holder('multi') is not None and (not is_mysql or holder('multi') == outsider_id) and exists(outsider_id)
    assert session('multi')['epoch'] == prior['epoch']+1
    check('a higher SQL epoch fences an otherwise live owner before it can kill the newer session or lower its epoch')
    kill_session(outsider_id)
    lock_connections.remove(outsider_id)
    outsider.wait(timeout=10)

    fresh = launch(directory=run/'recovered',at=port+2)
    caught(port+2,'single',single)
    caught(port+2,'multi',multi,'id,n,extra')
    api('DELETE','/single',at=port+2)
    api('DELETE','/multi',at=port+2)
    assert holder('single') is None and holder('multi') is None
    assert session('single')['epoch'] > stale['single']['epoch']
    stop(fresh)
    check('a later valid owner recovers delivery, releases session locks on removal and retains fencing epochs')
    receipt['completed'] = True
except BaseException as error:
    receipt['error'] = repr(error)
    raise
finally:
    for proc in suspended:
        if proc.poll() is None:
            proc.send_signal(signal.SIGCONT)
    cleanup()
    receipt.update(binary_sha256=binary_hash,binary_unchanged=binary_hash==hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest(),
        controller_exit_codes=[p.poll() for p,_ in servers],owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
