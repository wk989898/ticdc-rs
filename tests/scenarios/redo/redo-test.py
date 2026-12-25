#!/usr/bin/env python3
"""Real TiKV CDC: native redo persistence, source-independent replay and recovery."""
from control_test import *
import hashlib
import sqlite3

name = run.name.replace('.', '_').replace('-', '_')
db = f'redo_{name}'
archive = run / 'archive'
uri = archive.as_uri()
base.pop('SINK_URI', None)
base.pop('KAFKA_ROUTES_JSON', None)
base.update(SORTER_MEMORY_QUOTA_BYTES=str(2 << 20), SORTER_DISK_QUOTA_BYTES=str(256 << 20),
            SORTER_DIR=str(run / 'sorter'), SNAPSHOT='1', SNAPSHOT_BATCH_SIZE='17')
offline = dict(base, UPSTREAM='mysql://root@127.0.0.1:1', PD='http://127.0.0.1:1',
               STATUS='http://127.0.0.1:1', TABLE='intentionally.invalid')

def check(description):
    print(f'PASS: {label} redo {description}', flush=True)

def command(action, *options, env=offline, ok=True):
    result = subprocess.run([str(root/'target/debug/ticdc-rs'), 'redo', action, *(['--format=json'] if action in ['meta','apply'] else []),
        '--storage', uri, *map(str, options)], env=env, text=True, capture_output=True, timeout=120)
    assert (result.returncode == 0) == ok, (result.stdout, result.stderr, run)
    return json.loads(result.stdout) if ok and result.stdout.strip() else result

def meta():
    # Read the same committed state as `redo meta`, without spawning a runtime
    # for each polling attempt. Native meta is checked by the reference decoder test.
    with sqlite3.connect(archive/'archive.sqlite', timeout=1) as conn:
        row = conn.execute('SELECT json FROM state WHERE id=1').fetchone()
        if row is None:raise sqlite3.OperationalError('archive is not initialized')
        return json.loads(row[0])

def capture(*options, target=None, rule=None):
    log = open(run/f'capture-{len(servers)}.log', 'a')
    proc = subprocess.Popen([str(root/'target/debug/ticdc-rs'),'redo','capture','--storage',uri,
        '--filter',rule or f'{db}.*','--downstream-uri',target or base['DOWNSTREAM'],*map(str,options)],
        env=base, stdout=log, stderr=log)
    servers.append((proc,log))
    def initialized():
        assert proc.poll() is None, (proc.returncode, log.name)
        try: return (archive/'archive.sqlite').is_file() and bool(meta())
        except sqlite3.Error: return False
    wait(initialized, 'archive initialized')
    return proc

def barrier():
    return int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))

def captured(proc, ts=None):
    ts = barrier() if ts is None else ts
    def ready():
        assert proc.poll() is None, (proc.returncode, run)
        state=meta()
        return state['capture']['snapshot_done'] and state['resolved'] >= ts
    wait(ready, f'archive resolved {ts}', attempts=1200)
    return ts

def target_checkpoint():
    return int(sql(f"SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id='{meta()['id']}'", True))

def equal(table, fields):
    query = f'SELECT {fields} FROM {db}.{table} ORDER BY 1'
    assert sql(query) == sql(query, True), (query, sql(query), sql(query, True), run)

def row_lock(table):
    log=open(run/f'row-lock-{len(locks)}.log','w+')
    env=os.environ.copy();env['MYSQL_PWD']='ticdc-rs-demo' if is_mysql else ''
    proc=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}',
        '-uroot','-NB','-e',f'SELECT CONNECTION_ID(); BEGIN; SELECT n FROM {db}.{table} WHERE id=1 FOR UPDATE; SELECT SLEEP(120); ROLLBACK'],env=env,stdout=log,stderr=log)
    locks.append((proc,log))
    def locked():
        log.seek(0);line=log.readline().strip()
        return line.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.{'processlist' if is_mysql else 'cluster_processlist'} WHERE ID={line} AND INFO='SELECT SLEEP(120)'",True)=='1'
    wait(locked,'target redo row lock');log.seek(0);connection=int(log.readline());lock_connections.append(connection)
    return connection,proc

def unlock_row(connection,proc):
    sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {connection}',True)
    lock_connections.remove(connection);proc.wait(timeout=15)

def apply_process():
    log=open(run/f'apply-{len(servers)}.log','a')
    proc=subprocess.Popen([str(root/'target/debug/ticdc-rs'),'redo','apply','--format=json','--storage',uri],
        env=offline,stdout=log,stderr=log)
    servers.append((proc,log));return proc

try:
    print(f'Redo integration artifacts: {run}', flush=True)
    sql(f'''CREATE DATABASE {db};
    CREATE TABLE {db}.a(id BIGINT PRIMARY KEY CLUSTERED,n INT,s VARBINARY(100),
      deci DECIMAL(65,30),j JSON,dt DATETIME(6),f FLOAT,d DOUBLE,u BIGINT UNSIGNED,
      v INT AS(n+1) VIRTUAL,g INT AS(n+2) STORED);
    INSERT INTO {db}.a(id,n,s,deci,j,dt,f,d,u) VALUES
      (1,1,X'00ff',12345678901234567890123456789012345.123456789012345678901234567890,
       JSON_OBJECT('large',18446744073709551615,'one',CAST('1.0' AS JSON)),
       '2026-10-23 01:02:03.123456',1.25,2.5,18446744073709551615),
      (2,2,X'',NULL,JSON_ARRAY(NULL,true,'x'),NULL,NULL,NULL,0);
    CREATE TABLE {db}.b(id INT PRIMARY KEY CLUSTERED,n INT);
    INSERT INTO {db}.b VALUES(1,1);
    CREATE TABLE {db}.virt(n VARCHAR(30) COLLATE utf8mb4_bin NOT NULL,
      k VARCHAR(30) AS(LOWER(n)) VIRTUAL NOT NULL,UNIQUE KEY(k));
    INSERT INTO {db}.virt(n) VALUES('ABC');''')
    proc = capture(target='mysql://root@127.0.0.1:1')
    captured(proc)
    state = command('meta')
    assert state['checkpoint'] == state['base'] < state['resolved'], state
    check('publishes a full fixed-TSO snapshot while the SQL downstream is unavailable')
    txn = json.loads(sql(f'''SET tidb_enable_1pc=OFF; SET tidb_enable_async_commit=OFF;
      BEGIN; UPDATE {db}.a SET n=10,s=X'',j=JSON_OBJECT('x',CAST('1.0' AS JSON)) WHERE id=1;
      DELETE FROM {db}.a WHERE id=2; UPDATE {db}.b SET n=11;
      UPDATE {db}.virt SET n='XYZ'; COMMIT; SELECT @@tidb_last_txn_info'''))
    captured(proc, txn['commit_ts'])
    sql(f'''ALTER TABLE {db}.a ADD COLUMN extra VARCHAR(30) DEFAULT 'after';
       CREATE TABLE {db}.created(id INT PRIMARY KEY CLUSTERED,n INT);
       INSERT INTO {db}.created VALUES(1,22);
       RENAME TABLE {db}.b TO {db}.renamed;
       UPDATE {db}.renamed SET n=33;''')
    captured(proc)
    assert meta()['checkpoint'] == meta()['base']
    check('captures cross-table DML, exact generated-key preimages, and DDL without advancing delivery checkpoint')
    old = meta()['resolved']
    stop(proc, crash=True)
    sql(f'UPDATE {db}.a SET n=20 WHERE id=1; ALTER TABLE {db}.created ADD COLUMN x INT DEFAULT 7')
    # An unindexed file left by a killed writer cannot become published data.
    orphan = archive/'ticdc-rs_incomplete_row_1_orphan.log'
    orphan.write_bytes(b'uncommitted log')
    proc = capture('--no-apply')
    captured(proc)
    assert meta()['resolved'] > old and not orphan.exists()
    stop(proc)
    check('restarts from the durable archive frontier and removes uncommitted segments')
    result = command('apply')
    assert result['checkpoint_tso'] == meta()['resolved'] == target_checkpoint()
    equal('a', "id,n,HEX(s),deci,JSON_TYPE(j),JSON_TYPE(JSON_EXTRACT(j,'$.x')),CAST(JSON_EXTRACT(j,'$.x') AS DECIMAL(10,1)),dt,f,d,u,v,g,extra")
    equal('created', 'id,n,x')
    equal('renamed', 'id,n')
    equal('virt', 'n,k')
    assert command('apply')['checkpoint_tso'] == result['checkpoint_tso']
    check('replays snapshot, DML and DDL using only local redo plus SQL target, preserving precise types and generated columns')
    # A live independent applier can recover a backlog while capture continues.
    proc = capture()
    txn = json.loads(sql(f'BEGIN; UPDATE {db}.a SET n=30; UPDATE {db}.renamed SET n=34; COMMIT; SELECT @@tidb_last_txn_info'))
    captured(proc, txn['commit_ts'])
    wait(lambda: target_checkpoint() >= txn['commit_ts'], 'independent live replay')
    equal('a', 'id,n,v,g')
    check('runs capture and delivery independently and resumes the existing SQL checkpoint')
    sql(f'CREATE TABLE {db}.c1(id INT PRIMARY KEY CLUSTERED,n INT); CREATE TABLE {db}.c2 LIKE {db}.c1; INSERT INTO {db}.c1 VALUES(1,100); INSERT INTO {db}.c2 VALUES(2,200)')
    ts=captured(proc);wait(lambda:target_checkpoint()>=ts,'rename setup delivered');stop(proc)
    proc=capture('--no-apply')
    sql(f'RENAME TABLE {db}.c1 TO {db}.tmp,{db}.c2 TO {db}.c1,{db}.tmp TO {db}.c2')
    captured(proc);stop(proc);command('apply');equal('c1','id,n');equal('c2','id,n')
    prefix="redo_"+meta()["id"].replace("-", "")[:16]+"_"
    assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='tidb_cdc' AND LEFT(table_name,{len(prefix)})='{prefix}'",True)=='0'
    check('replays a cyclic multi-table rename atomically and cleans its durable witness')
    failure=command('capture','--filter',f'{db}.*','--downstream-uri','mysql://root@127.0.0.1:1',env=base,ok=False)
    assert 'delivery binding changed' in failure.stderr,failure.stderr
    check('rejects changing the managed SQL target after native delivery checkpoint advancement')
    proc=capture()
    sql(f'CREATE TABLE {db}.big_a(id INT PRIMARY KEY CLUSTERED,n INT,payload BLOB); CREATE TABLE {db}.big_b LIKE {db}.big_a; INSERT INTO {db}.big_a VALUES(1,0,X\'78\'); INSERT INTO {db}.big_b VALUES(1,0,X\'78\'); CREATE TABLE {db}.uq(n INT NOT NULL,k INT NOT NULL UNIQUE,payload BLOB)')
    sql(f'INSERT INTO {db}.uq VALUES'+','.join(f"({i},{i},REPEAT('u',1024))" for i in range(1,1025)))
    ts=captured(proc);wait(lambda:target_checkpoint()>=ts,'large transaction setup');stop(proc)
    proc=capture('--no-apply')
    values=','.join(f"({i},{i},REPEAT('q',8192))" for i in range(2,2049))
    txn=json.loads(sql(f"SET tidb_enable_1pc=OFF; SET tidb_enable_async_commit=OFF; BEGIN; UPDATE {db}.big_a SET n=11 WHERE id=1; INSERT INTO {db}.big_a VALUES {values}; UPDATE {db}.big_b SET n=12 WHERE id=1; INSERT INTO {db}.big_b VALUES {values}; UPDATE {db}.uq SET k=100000 WHERE k=1; UPDATE {db}.uq SET k=1 WHERE k=800; UPDATE {db}.uq SET k=800 WHERE k=100000; UPDATE {db}.uq SET payload=REPEAT('r',2048); COMMIT; SELECT @@tidb_last_txn_info"))
    captured(proc,txn['commit_ts']);stop(proc)
    with sqlite3.connect(archive/'archive.sqlite') as conn:
        segments=conn.execute('SELECT DISTINCT name FROM events WHERE ts=? ORDER BY seq',(txn['commit_ts'].to_bytes(8,'big'),)).fetchall()
    assert len(segments)>2,segments
    segment=archive/segments[-1][0];saved=segment.read_bytes();damaged=bytearray(saved);damaged[20]^=1;segment.write_bytes(damaged)
    failure=command('apply',ok=False)
    assert 'checksum' in failure.stderr and target_checkpoint()<txn['commit_ts'],failure.stderr
    assert sql(f'SELECT COUNT(*),SUM(n) FROM {db}.big_a',True)=='1\t0'
    segment.write_bytes(saved)
    check('detects corruption in a later segment and rolls back all earlier work in the source transaction')
    connection,held=row_lock('big_b')
    applying=apply_process()
    def blocked():
        assert applying.poll() is None,(applying.returncode,run)
        return sql(f"SELECT COUNT(*) FROM information_schema.{'processlist' if is_mysql else 'cluster_processlist'} WHERE INSTR(INFO,'DELETE FROM `{db}`.`big_b`')>0 AND ID!=CONNECTION_ID()",True)!='0'
    wait(blocked,'redo transaction blocked before target commit')
    assert target_checkpoint()<txn['commit_ts'] and sql(f'SELECT COUNT(*),SUM(n) FROM {db}.big_a',True)=='1\t0'
    failure=command('apply',ok=False);assert 'another redo applier' in failure.stderr,failure.stderr
    stop(applying,crash=True);unlock_row(connection,held)
    # Let the disconnected SQL session finish releasing its advisory lock.
    wait(lambda:sql(f"SELECT IS_FREE_LOCK('ticdc-redo-{meta()['id']}')",True)=='1','killed applier ownership released')
    command('apply');equal('big_a','id,n,SHA2(payload,256)');equal('big_b','id,n,SHA2(payload,256)');equal('uq','n,k,SHA2(payload,256)')
    check('replays a 32 MiB cross-table transaction in bounded batches, fences duplicate appliers, and preserves UNIQUE swaps after kill/restart')
    # A low quota must stop before publishing any part of the next transaction.
    current_bytes=sum(p.stat().st_size for p in archive.glob('*.log'))
    proc=capture('--no-apply','--disk-quota-bytes',current_bytes+(1<<20))
    txn=json.loads(sql(f"BEGIN; UPDATE {db}.big_a SET payload=REPEAT('z',16384); COMMIT; SELECT @@tidb_last_txn_info"))
    assert proc.wait(timeout=120)!=0
    assert meta()['resolved']<txn['commit_ts'] and target_checkpoint()<txn['commit_ts']
    assert 'quota exhausted' in Path(servers[-1][1].name).read_text()
    check('fails closed on archive quota exhaustion without publishing a partial source transaction')
    proc=capture('--no-apply','--disk-quota-bytes',512<<20);captured(proc,txn['commit_ts']);stop(proc)
    command('apply');equal('big_a','id,n,SHA2(payload,256)')
    check('resumes with a larger quota from the same durable frontier without skipping rows')

    archive=run/'filtered-archive';uri=archive.as_uri()
    selected=f'{db}.selected';excluded=f'{db}.excluded'
    sql(f'CREATE TABLE {selected}(id INT PRIMARY KEY,n INT);INSERT INTO {selected} VALUES(1,7)')
    proc=capture('--no-apply',rule=selected);captured(proc)
    sql(f'RENAME TABLE {selected} TO {excluded};UPDATE {excluded} SET n=999 WHERE id=1')
    captured(proc);stop(proc)
    assert meta()['capture']['catalog']['tables']==[]
    command('apply')
    assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name='selected'",True)=='0'
    assert sql(f'SELECT id,n FROM {excluded}',True)=='1\t7'
    first=target_checkpoint();command('apply');assert target_checkpoint()==first
    check('offline redo executes the selected-to-excluded rename once and excludes later source DML from its archived data')
    sql(f'RENAME TABLE {excluded} TO {selected}')
    failure=command('capture','--filter',selected,'--no-apply','--downstream-uri',base['DOWNSTREAM'],env=base,ok=False)
    assert 'ErrSyncRenameTableFailed' in failure.stderr,(failure.stderr,run)
    assert meta()['capture']['catalog']['tables']==[]
    check('resumed capture rejects an excluded-to-selected rename without publishing an invented source baseline')
finally:
    cleanup()
