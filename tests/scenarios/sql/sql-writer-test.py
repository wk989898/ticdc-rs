#!/usr/bin/env python3
"""Normal/safe SQL delivery and atomic retries against real TiKV and SQL targets."""
import shared_sql_target as target
target.start()
from control_test import *
import hashlib
import socket

binary = Path(os.environ.get('SQL_WRITER_BINARY', root/'target/debug/ticdc-rs')).resolve()
base.update(TZ='UTC')
db = 'sw_' + re.sub('[^A-Za-z0-9]', '_', run.name)
checks, proofs, proxies = [], [], []
receipt = dict(completed=False, implementation='rust', backend=label,
    binary=str(binary), binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(), checks=checks, proofs=proofs)

def check(message):
    checks.append(message)
    print('PASS:', label, 'SQL writer', message, flush=True)

def request(method, path, body=None):
    req = urllib.request.Request(f'http://127.0.0.1:{port}/api/v2/'+path, method=method,
        data=None if body is None else json.dumps(body).encode(), headers={'Content-Type':'application/json'})
    try:
        response = urllib.request.urlopen(req, timeout=60)
    except urllib.error.HTTPError as error:
        response = error
    raw = response.read()
    value = json.loads(raw) if raw else {}
    assert response.code == 200, (method, path, response.code, value, run)
    return value

def barrier():
    return int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))

def caught(feed='main'):
    stamp = barrier()
    def ready():
        value = request('GET', 'changefeeds/'+feed)
        assert value['state'] != 'failed', (value,run)
        return value.get('checkpoint_tso', value.get('checkpoint_ts',0)) >= stamp
    wait(ready, 'SQL writer frontier', attempts=1800)

def create(feed, scope, sink=None, start=None, force=False):
    uri = sink or base['DOWNSTREAM']
    uri += ('&' if '?' in uri else '?')+'worker-count=1'
    request('POST','changefeeds',dict(changefeed_id=feed, sink_uri=uri,
        start_ts=barrier() if start is None else start,
        replica_config=dict(filter=dict(rules=[scope+'.*']),force_replicate=force)))

def start_server():
    return launch(binary=binary)


def logs():
    return '\n'.join(Path(log.name).read_text(errors='replace') for _,log in servers)

def duplicates():
    return logs().count('Meet Duplicate Entry Error, retry the dmls in safemode')

try:
    print('SQL writer artifacts:',run,flush=True)
    server = start_server()
    create('main',db)
    sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.t(id INT PRIMARY KEY,v INT,u INT UNIQUE); INSERT INTO {db}.t VALUES(1,1,10),(3,3,30)')
    caught()
    sql(f'DELETE FROM {db}.t WHERE id=1',True)
    sql(f'UPDATE {db}.t SET v=11 WHERE id=1')
    caught()
    assert sql(f'SELECT id FROM {db}.t ORDER BY id',True) == '3'
    check('normal non-key UPDATE affects zero rows when the target row is missing')

    # Both source changes share one commit. A conflicting INSERT must rewind
    # the preceding missing-row UPDATE and replay the entire batch in safe mode.
    sql(f'INSERT INTO {db}.t VALUES(2,-1,20)',True)
    before = duplicates()
    sql(f'BEGIN; UPDATE {db}.t SET v=12 WHERE id=1; INSERT INTO {db}.t VALUES(2,22,20); COMMIT')
    caught()
    after_duplicate = sql(f'SELECT * FROM {db}.t ORDER BY id',True)
    expected_duplicate = '2\t22\t20\n3\t3\t30'
    assert after_duplicate == expected_duplicate, (after_duplicate,expected_duplicate,run)
    receipt['native_batch_update_behavior'] = dict(observed=after_duplicate,
        source='pkg/sink/mysql/mysql_writer_dml.go:842 batchSingleTxnDmls',
        explanation='The native single-event batch path keeps UPDATE in safe mode; the missing target row remains absent on fallback. Rust now follows the same grouped UPDATE branch.')
    assert duplicates() == before+1, (before,duplicates(),run)
    observed = time.monotonic()
    proofs.append(dict(kind='real_target_duplicate', log=str(run/'server-0.log'), duplicate_log_count=duplicates()))
    check('real errno 1062 rewinds the source batch; grouped UPDATE keeps the missing target row absent as native Go does')

    sql(f'DELETE FROM {db}.t WHERE id=1',True)
    sql(f'UPDATE {db}.t SET v=13 WHERE id=1')
    caught()
    assert time.monotonic()-observed < 5, ('window probe was too slow',run)
    assert sql(f'SELECT v FROM {db}.t WHERE id=1',True) == '13'
    check('a subsequent batch shares the duplicate-error safe-mode window')
    time.sleep(max(0,5.5-(time.monotonic()-observed)))
    sql(f'DELETE FROM {db}.t WHERE id=1',True)
    sql(f'UPDATE {db}.t SET v=14 WHERE id=1')
    caught()
    assert sql(f'SELECT COUNT(*) FROM {db}.t WHERE id=1',True) == '0'
    check('the native five-second error window expires and restores ordinary UPDATE behavior')

    sql(f'UPDATE {db}.t SET u=11 WHERE id=1')
    caught()
    assert sql(f'SELECT * FROM {db}.t WHERE id=1',True) == '1\t14\t11'
    assert duplicates() == before+1, (duplicates(),run)
    check('a unique-key-changing UPDATE is delivered as DELETE plus INSERT without a duplicate-error fallback')

    # Recreating a dispatcher after pause must classify commits accumulated
    # while stopped as replay, even though safe-mode was not explicitly set.
    request('POST','changefeeds/main/pause')
    wait(lambda:request('GET','changefeeds/main')['state']=='stopped','feed stopped')
    sql(f'DELETE FROM {db}.t WHERE id=1',True)
    sql(f'UPDATE {db}.t SET v=15 WHERE id=1')
    request('POST','changefeeds/main/resume',{})
    caught()
    assert sql(f'SELECT v FROM {db}.t WHERE id=1',True) == '15'
    check('commits before a resumed dispatcher is created use replay safe mode')
    request('DELETE','changefeeds/main')

    safe = db+'_safe'
    create('forced',safe,base['DOWNSTREAM']+'?safe-mode=true')
    sql(f'CREATE DATABASE {safe}; CREATE TABLE {safe}.t(id INT PRIMARY KEY,v INT,u INT UNIQUE); INSERT INTO {safe}.t VALUES(1,1,10),(2,2,20)')
    caught('forced')
    sql(f'DELETE FROM {safe}.t WHERE id=1',True)
    sql(f'UPDATE {safe}.t SET v=2 WHERE id=1; BEGIN; UPDATE {safe}.t SET u=30 WHERE id=1; UPDATE {safe}.t SET u=10 WHERE id=2; COMMIT')
    caught('forced')
    assert sql(f'SELECT * FROM {safe}.t ORDER BY id',True) == sql(f'SELECT * FROM {safe}.t ORDER BY id')
    check('explicit safe-mode repairs missing rows and deletes all old unique keys before replacements')
    request('DELETE','changefeeds/forced')

    if is_mysql:
        retry = db+'_retry'
        create('retry',retry)
        sql(f'CREATE DATABASE {retry}; CREATE TABLE {retry}.t(id INT PRIMARY KEY,v INT); INSERT INTO {retry}.t VALUES(1,1)')
        caught('retry')
        # MyISAM keeps the injection counter outside the rolled-back InnoDB
        # transaction. The first two attempts execute an UPDATE, then fail at
        # the INSERT with a real server errno. The third attempt must commit.
        sql(f'CREATE TABLE {retry}.attempts(n INT) ENGINE=MyISAM; INSERT INTO {retry}.attempts VALUES(0)',True)
        sql(f'''DELIMITER $$
            CREATE TRIGGER {retry}.fault BEFORE INSERT ON {retry}.t FOR EACH ROW
            BEGIN UPDATE {retry}.attempts SET n=n+1;
            IF (SELECT n FROM {retry}.attempts)<=2 THEN SIGNAL SQLSTATE '40001' SET MYSQL_ERRNO=1213, MESSAGE_TEXT='owned retry deadlock'; END IF; END$$
DELIMITER ;''',True)
        sql(f'BEGIN; UPDATE {retry}.t SET v=11 WHERE id=1; INSERT INTO {retry}.t VALUES(2,2); COMMIT')
        caught('retry')
        assert sql(f'SELECT * FROM {retry}.t ORDER BY id',True) == '1\t11\n2\t2'
        assert sql(f'SELECT n FROM {retry}.attempts',True) == '3'
        proofs.append(dict(kind='mysql_errno_1213',attempts=3,log=str(run/'server-0.log')))
        sql(f'DROP TRIGGER {retry}.fault',True)
        check('two real server deadlock errors roll back the whole transaction and the third attempt commits')

        connection,held = read_lock(retry+'.t')
        sql(f'INSERT INTO {retry}.t VALUES(3,3)')
        writers = []
        def blocked_writer():
            value = sql(f"SELECT ID FROM information_schema.processlist WHERE INFO LIKE '%INSERT INTO `{retry}`.`t`%' AND ID<>CONNECTION_ID()",True)
            if value:
                writers[:] = [int(value.splitlines()[0])]
                return True
            return False
        wait(blocked_writer,'SQL writer blocked by owned read lock')
        sql(f'KILL CONNECTION {writers[0]}',True)
        unlock(connection,held)
        caught('retry')
        assert sql(f'SELECT v FROM {retry}.t WHERE id=3',True) == '3'
        proofs.append(dict(kind='killed_live_mysql_connection',connection=writers[0]))
        check('killing a blocked live SQL connection reconnects and replays unacknowledged rows')
        request('DELETE','changefeeds/retry')

        ddl_db = db+'_ddl'
        create('ddl',ddl_db)
        sql(f'CREATE DATABASE {ddl_db}; CREATE TABLE {ddl_db}.t(id INT PRIMARY KEY,v INT); INSERT INTO {ddl_db}.t VALUES(1,1)')
        caught('ddl')
        sql(f'UPDATE {retry}.attempts SET n=0',True)
        sql(f'''DELIMITER $$
            CREATE TRIGGER tidb_cdc.sw_intent BEFORE INSERT ON tidb_cdc.pending_ddl FOR EACH ROW
            BEGIN IF NEW.feed='{key('ddl')}' THEN UPDATE {retry}.attempts SET n=n+1;
            IF (SELECT n FROM {retry}.attempts)<=2 THEN SIGNAL SQLSTATE '40001' SET MYSQL_ERRNO=1213, MESSAGE_TEXT='owned intent deadlock'; END IF; END IF; END$$
DELIMITER ;''',True)
        sql(f'ALTER TABLE {ddl_db}.t ADD c INT DEFAULT 7; INSERT INTO {ddl_db}.t VALUES(2,2,8)')
        caught('ddl')
        assert sql(f'SELECT * FROM {ddl_db}.t ORDER BY id',True) == '1\t1\t7\n2\t2\t8'
        assert sql(f'SELECT n FROM {retry}.attempts',True) == '3'
        assert metadata('ddl','COUNT(*)','pending_ddl') == '0'
        sql('DROP TRIGGER tidb_cdc.sw_intent',True)
        request('DELETE','changefeeds/ddl')
        check('DDL intent staging retries real deadlocks and retains the ALTER barrier and subsequent rows')

    proxy_port = 17100+offset
    arm, evidence = run/'commit-arm', run/'commit-proxy.jsonl'
    proxy_log = open(run/'commit-proxy.log','w')
    proxy = subprocess.Popen(['python3',str(root/'tests/scenarios/support/sql_commit_proxy.py'),str(proxy_port),str(down_port),str(arm),str(evidence)],stdout=proxy_log,stderr=proxy_log)
    proxies.append((proxy,proxy_log))
    def proxy_ready():
        assert proxy.poll() is None, run
        return evidence.exists() and 'listening' in evidence.read_text()
    wait(proxy_ready,'COMMIT relay starts')
    scope = db+'_commit'
    uri = re.sub(r':'+str(down_port)+r'(?=/|$|\?)',':'+str(proxy_port),base['DOWNSTREAM'])+'?ssl-mode=disabled'
    create('commit',scope,uri,force=True)
    sql(f'CREATE DATABASE {scope}; CREATE TABLE {scope}.t(v INT,tag VARCHAR(20))')
    caught('commit')
    arm.write_text(f'`{scope}`.`t`')
    sql(f"INSERT INTO {scope}.t VALUES(7,'exactly-once')")
    caught('commit')
    events=[json.loads(line) for line in evidence.read_text().splitlines()]
    assert len([v for v in events if v['kind']=='dropped_successful_commit_response']) == 1, (events,run)
    assert sql(f'SELECT v,tag,COUNT(*) FROM {scope}.t GROUP BY v,tag',True) == '7\texactly-once\t1'
    assert server.poll() is None and request('GET','changefeeds/commit')['state']=='normal'
    proofs.append(dict(kind='successful_commit_ack_dropped',evidence=str(evidence),rows=1))
    request('DELETE','changefeeds/commit')
    proxy.terminate();assert proxy.wait(timeout=15)==0
    check('a lost successful COMMIT response reconciles the durable checkpoint without duplicating a keyless row')

    stop(server)
    receipt['completed'] = True
finally:
    cleanup()
    for proc,log in proxies:
        if proc.poll() is None:
            proc.terminate()
            try: proc.wait(timeout=15)
            except subprocess.TimeoutExpired: proc.kill();proc.wait(timeout=10)
        log.close()
    receipt['binary_unchanged'] = hashlib.sha256(binary.read_bytes()).hexdigest() == receipt['binary_sha256']
    receipt['owned_processes_stopped'] = all(proc.poll() is not None for proc,_ in servers+locks+proxies)
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
