#!/usr/bin/env python3
"""Real TiKV disk sorting, bounded transaction reads, quota recovery and atomicity."""
from control_test import *

stamp=run.name.replace('.','_').replace('-','_')
db=f'sorter_{stamp}'
feed='large'
limits=dict(memory_quota_bytes=2<<20,disk_quota_bytes=128<<20)
def check(desc):print(f'PASS: {label} disk sorter {desc}',flush=True)
def caught(id):
    barrier=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        state=info(id);assert state['state']!='failed',state
        return state['snapshot_done'] and state['checkpoint_tso']>=barrier
    wait(ready,f'{id} resolved checkpoint')
    return info(id)
def same(id,table,fields='id,n,SHA2(payload,256)'):
    caught(id);q=f'SELECT {fields} FROM {table} ORDER BY 1'
    assert sql(q)==sql(q,True),(table,run)
def row_lock(table):
    log=open(run/f'row-lock-{len(locks)}.log','w+')
    env=os.environ.copy();env['MYSQL_PWD']='ticdc-rs-demo' if is_mysql else ''
    mode = '' if is_mysql else 'SET SESSION tidb_txn_mode=pessimistic;'
    proc=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',f'{mode} SELECT CONNECTION_ID(); BEGIN; SELECT n FROM {table} WHERE id=1 FOR UPDATE; SELECT SLEEP(120); ROLLBACK'],env=env,stdout=log,stderr=log)
    locks.append((proc,log))
    def locked():
        log.seek(0);line=log.readline().strip()
        return line.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.{'processlist' if is_mysql else 'cluster_processlist'} WHERE ID={line} AND INFO='SELECT SLEEP(120)'",True)=='1'
    wait(locked,'target row lock');log.seek(0);connection=int(log.readline());lock_connections.append(connection)
    return connection,proc

def blocked(table, connection):
    if is_mysql:
        return sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE INSTR(INFO,'UPDATE `{db}`.`{table}`')>0 AND ID!=CONNECTION_ID()", True) != '0'
    return sql(f"""
        SELECT COUNT(*)
        FROM information_schema.data_lock_waits AS waits
        JOIN information_schema.tidb_trx AS holder ON holder.ID = waits.CURRENT_HOLDING_TRX_ID
        JOIN information_schema.tidb_trx AS writer ON writer.ID = waits.TRX_ID
        WHERE holder.SESSION_ID = {connection}
          AND writer.STATE <> 'Committing'
          AND JSON_UNQUOTE(JSON_EXTRACT(waits.KEY_INFO, '$.db_name')) = '{db}'
          AND JSON_UNQUOTE(JSON_EXTRACT(waits.KEY_INFO, '$.table_name')) = '{table}'
    """, True) != '0'

def sorter_sessions():
    return list((run / 'state' / 'event-store').glob('session-*'))
def rss(pid):
    path=Path(f'/proc/{pid}/status')
    if not path.exists():return None
    for line in path.read_text().splitlines():
        if line.startswith('VmHWM:'):return int(line.split()[1])*1024
    raise AssertionError('missing Linux VmHWM')
def unlock_row(connection,proc):
    sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {connection}',True)
    lock_connections.remove(connection);proc.wait(timeout=15)

try:
    print(f'Disk sorter integration artifacts: {run}',flush=True)
    # Keep debug worker stacks and glibc arenas from scaling with host CPU
    # count during the RSS check. The RocksDB write pools are independent.
    base.setdefault('TOKIO_WORKER_THREADS', '8')
    base.setdefault('MALLOC_ARENA_MAX', '2')
    base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
    if not is_mysql:
        # The pause case holds a DML statement open before COMMIT can start.
        base['DOWNSTREAM'] += '/?tidb-txn-mode=pessimistic'
    server=launch()
    sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.a(id INT PRIMARY KEY CLUSTERED,n INT,payload BLOB); CREATE TABLE {db}.b LIKE {db}.a; CREATE TABLE {db}.u(n INT NOT NULL,k INT NOT NULL UNIQUE,payload BLOB)')
    sql(f"INSERT INTO {db}.a VALUES(1,0,X'78'); INSERT INTO {db}.b VALUES(1,0,X'78'); INSERT INTO {db}.u VALUES"+','.join(f"({i},{i},REPEAT('x',1024))" for i in range(1,1025)))
    api('POST',body=dict(changefeed_id=feed,filter=dict(rules=[f'{db}.a',f'{db}.b',f'{db}.u']),sorter=limits),expected=201)
    caught(feed)
    api('PUT',f'/{feed}',dict(sorter=limits),expected=409)
    api('PUT',f'/{feed}',dict(sorter=dict(memory_quota_bytes=1,disk_quota_bytes=1)),expected=400)
    check('persists validated per-feed limits and rejects updates to an active worker')
    # Split the data spans, multiplexed over the same TiKV store connection.
    sql(f'SPLIT TABLE {db}.a BY(512),(1536); SPLIT TABLE {db}.b BY(512),(1536)')
    caught(feed)
    memory_before=rss(server.pid)
    connection,held=row_lock(f'{db}.b')
    # Exceed a 64 MiB memtable on table A even if B hashes to a different DB.
    a_size, b_size = 32 << 10, 1 << 10
    payload_bytes = 2048 * (a_size + b_size)
    def values(size):
        return ','.join(f"({i},{i},REPEAT('q',{size}))" for i in range(2,2049))
    txn=json.loads(sql(f"SET tidb_enable_1pc=OFF; SET tidb_enable_async_commit=OFF; BEGIN; UPDATE {db}.a SET n=11,payload=REPEAT('q',{a_size}) WHERE id=1; INSERT INTO {db}.a VALUES {values(a_size)}; UPDATE {db}.b SET n=12,payload=REPEAT('q',{b_size}) WHERE id=1; INSERT INTO {db}.b VALUES {values(b_size)}; COMMIT; SELECT @@tidb_last_txn_info"))
    wait(lambda:blocked('b', connection),'large cross-region transaction blocked after writing A')
    state=info(feed);stats=state['sorter_stats'];(run/'blocked-stats.json').write_text(json.dumps(stats,indent=2))
    assert state['checkpoint_tso']<txn['commit_ts']
    assert sql(f'SELECT COUNT(*),SUM(n) FROM {db}.a',True)=='1\t0'
    assert sql(f'SELECT COUNT(*),SUM(n) FROM {db}.b',True)=='1\t0'
    assert stats['pending_rows'] >= 4096 and stats['pending_bytes'] >= payload_bytes, stats
    sessions = sorter_sessions()
    assert len(sessions)==1, sessions
    with urllib.request.urlopen(f'http://127.0.0.1:{port}/api/rust/source/subscriptions') as response:
        node = json.load(response)['node_store']
    assert node['live_bytes'] >= payload_bytes and 'disk_quota_bytes' not in node, node
    session = sessions[0]
    expected = 4 if node['backend'] == 'rocksdb' else 1
    assert node['db_count'] == expected, node
    if node['backend'] == 'rocksdb':
        wait(lambda: any((session / 'rocksdb').glob('*/*.blob')),
             'BlobDB flushes the large transaction to disk')
    else:
        assert (session / 'events.redb').is_file(), session
    assert node['spill_bytes'] == 0 and not (run / 'state' / 'source-payloads').exists(), node
    assert stats['max_batch_bytes']<=limits['memory_quota_bytes']//4 and stats['max_batch_rows']<=256,stats
    memory_peak=rss(server.pid)
    (run/'memory.json').write_text(json.dumps(dict(before=memory_before,peak=memory_peak,payload_bytes=payload_bytes)))
    check('spills a 66 MiB cross-region transaction and reads bounded batches without exposing partial rows or advancing its checkpoint')
    stop(server,crash=True)
    assert sql(f'SELECT COUNT(*) FROM {db}.a',True)=='1'
    unlock_row(connection,held)
    # Corrupt the crashed node cache. Recovery must discard it rather than
    # treating an on-disk high TSO as durable sink progress.
    sessions = sorter_sessions()
    assert sessions, 'a killed worker must leave its node cache for this recovery test'
    damaged = []
    for session in sessions:
        caches = list((session / 'rocksdb').glob('*/CURRENT')) + list(session.glob('events.redb'))
        assert len(caches) == expected, caches
        for cache in caches:
            cache.write_bytes(b'crashed cache is deliberately invalid\n')
            damaged.append(cache)
    (run/'corrupted-cache.txt').write_text('\n'.join(str(p) for p in damaged))
    # Simulate a crash before an upgrade from the old external value cache.
    legacy = run / 'state' / 'source-payloads'
    (legacy / 'session-old').mkdir(parents=True)
    (legacy / 'owner.lock').touch()
    (legacy / 'session-old' / 'stale.value').write_bytes(b'obsolete')
    server=launch();same(feed,f'{db}.a');same(feed,f'{db}.b')
    assert all(not session.exists() for session in sessions), sessions
    assert not legacy.exists(), legacy
    check('discards a killed/corrupted cache and replays the complete source transaction from the durable sink checkpoint')
    # A swap crosses many disk read batches. Pause during a blocked DML must
    # roll back all earlier deletes/inserts from this source transaction.
    connection,held=row_lock(f'{db}.b')
    txn=json.loads(sql(f"BEGIN; UPDATE {db}.a SET n=31 WHERE id=1; UPDATE {db}.b SET n=32 WHERE id=1; UPDATE {db}.u SET k=100000 WHERE k=1; UPDATE {db}.u SET k=1 WHERE k=800; UPDATE {db}.u SET k=800 WHERE k=100000; UPDATE {db}.u SET payload=REPEAT('r',2048); COMMIT; SELECT @@tidb_last_txn_info"))
    wait(lambda:blocked('b', connection),'pause at a large transaction row lock')
    with concurrent.futures.ThreadPoolExecutor() as pool:
        pausing=pool.submit(api,'POST',f'/{feed}/pause')
        wait(lambda:desired(feed,'stopped'),'durable paused state')
        unlock_row(connection,held);pausing.result(timeout=45)
    assert info(feed)['checkpoint_tso']<txn['commit_ts']
    assert sql(f'SELECT n FROM {db}.a WHERE id=1',True)=='11'
    assert sql(f'SELECT k FROM {db}.u WHERE n=1',True)=='1'
    api('POST',f'/{feed}/resume');same(feed,f'{db}.a');same(feed,f'{db}.b');same(feed,f'{db}.u','k,n,SHA2(payload,256)')
    check('rolls back a paused partial transaction and preserves hidden-rowid UNIQUE swaps across disk batch boundaries after resume')
    # A different worker must continue while this feed runs out of local disk.
    sql(f'CREATE TABLE {db}.quota(id INT PRIMARY KEY CLUSTERED,n INT,payload BLOB)')
    api('POST',body=dict(changefeed_id='quota',table=f'{db}.quota',sorter=dict(memory_quota_bytes=1<<20,disk_quota_bytes=1<<20)),expected=201)
    caught('quota')
    txn=json.loads(sql(f"BEGIN; INSERT INTO {db}.quota VALUES"+','.join(f"({i},{i},REPEAT('z',16384))" for i in range(1,129))+"; COMMIT; SELECT @@tidb_last_txn_info"))
    wait(lambda:info('quota')['state']=='failed','disk quota exhausted')
    failed=info('quota')
    assert 'event sorter failed' in failed['error'],failed
    # Failure and Coordinator publication run independently. Wait for the
    # last successful flush before comparing the checkpoint across the edit.
    last_flush = failed['sorter_stats']['sink_checkpoint_ts']
    assert failed['checkpoint_tso'] <= last_flush < txn['commit_ts'], failed
    wait(lambda: info('quota')['coordinator_checkpoint_tso'] == last_flush,
         'Coordinator persists the last flush before quota exhaustion')
    old_cp = info('quota')['checkpoint_tso']
    assert old_cp == last_flush
    assert sql(f'SELECT COUNT(*) FROM {db}.quota',True)=='0'
    sql(f'INSERT INTO {db}.a VALUES(3000,3000,X\'7A\')');same(feed,f'{db}.a')
    check('fails closed on disk exhaustion while an independent feed keeps replicating')
    updated=cli('update','quota','--sorter-disk-quota-bytes',str(64<<20))
    assert updated['sorter']==dict(memory_quota_bytes=1<<20,disk_quota_bytes=64<<20) and updated['checkpoint_tso']==old_cp,updated
    stop(server);server=launch()
    assert info('quota')['state']=='failed' and info('quota')['sorter']['disk_quota_bytes']==64<<20
    caught(feed)  # Wait for the new coordinator to finish startup fencing.
    api('POST','/quota/resume');same('quota',f'{db}.quota')
    check('raises a failed feed quota through CLI, persists it across controller restart, and resumes without checkpoint skipping')
    # Snapshot row limits also respect the byte budget.
    sql(f'CREATE TABLE {db}.snap(id INT PRIMARY KEY CLUSTERED,n INT,payload BLOB); INSERT INTO {db}.snap VALUES'+','.join(f"({i},{i},REPEAT('s',4096))" for i in range(1,2049)))
    initial=api('POST',body=dict(changefeed_id='snap',table=f'{db}.snap',snapshot_batch_size=10000,pause=True,sorter=dict(memory_quota_bytes=1<<20,disk_quota_bytes=64<<20)),expected=201)
    api('POST','/snap/resume')
    wait(lambda:0<info('snap')['rows_copied']<2048,'bounded partial snapshot')
    api('POST','/snap/pause')
    paused=info('snap');assert paused['sorter_stats']['max_batch_bytes']<=1<<18,paused
    sql(f'UPDATE {db}.snap SET n=9999 WHERE id=1; DELETE FROM {db}.snap WHERE id=2; ALTER TABLE {db}.snap ADD COLUMN extra INT DEFAULT 7')
    api('POST','/snap/resume');same('snap',f'{db}.snap','id,n,SHA2(payload,256),extra')
    assert info('snap')['rows_copied']==2048 and initial['checkpoint_tso']<=info('snap')['checkpoint_tso']
    check('bounds snapshot batches by bytes despite a 10000-row request and retains the original TSO across pause and offline DDL')
    api('POST','/quota/pause')
    api('PUT','/quota',dict(sorter=dict(memory_quota_bytes=2<<20,disk_quota_bytes=64<<20)))
    assert info('quota')['state']=='stopped'
    for id in [feed,'quota','snap']:api('DELETE',f'/{id}')
    sessions = sorter_sessions()
    assert len(sessions) == 1, sessions
    # The durable schema store also uses events.redb in a redb build.
    state = run / 'state'
    stores = set(state.rglob('rocksdb/*/CURRENT')) | set(state.rglob('events.redb'))
    stores.discard(state / 'schema-store' / 'events.redb')
    assert len(stores) == expected and all(p.is_relative_to(sessions[0]) for p in stores), stores
    check('retains only the capture event store after removing the feeds')
    if memory_before is not None and memory_peak is not None:
        # The shared engine can retain prewrites, committed records and one
        # cached read of this batch. Keep the original 64 MiB allowance for
        # indexes, queues and SQL work outside these three value images.
        engine_bytes = 3 * payload_bytes
        assert memory_peak - memory_before < engine_bytes + (64 << 20), (memory_before, memory_peak)
finally:cleanup()
