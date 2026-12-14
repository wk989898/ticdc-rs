#!/usr/bin/env python3
"""Exercise schema DDL, explicit checkpoint rewinds and real target outcomes."""
import hashlib
from control_test import *

binary = Path(os.environ.get('DDL_REPLAY_BINARY', root/'target/debug/ticdc-rs')).resolve()
digest = hashlib.sha256(binary.read_bytes()).hexdigest()
checks = []
receipt = dict(completed=False, checks=checks, target_backend=label, binary_sha256=digest)
db = 'replay_' + re.sub('[^A-Za-z0-9]', '_', run.name)


def check(text):
    checks.append(text)
    print('PASS:', label, 'DDL replay', text, flush=True)


def native(method, path, body=None):
    request = urllib.request.Request(f'http://127.0.0.1:{port}/api/v2/'+path, method=method,
        data=None if body is None else json.dumps(body).encode(), headers={'Content-Type':'application/json'})
    with urllib.request.urlopen(request, timeout=45) as response:
        return json.load(response)


def caught(feed='main'):
    ts = int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))

    def ready():
        value = info(feed)
        assert value['state'] != 'failed', value
        return value['snapshot_done'] and value['checkpoint_tso'] >= ts

    wait(ready, feed+' source barrier', attempts=1800)


def logs():
    return '\n'.join(Path(log.name).read_text() for _,log in servers)


def events(fragment):
    result = []
    for line in logs().splitlines():
        if fragment not in line:
            continue
        match = re.search(r'Execute DDL (succeeded|failed, but error can be ignored) commitTs=(\d+)', line)
        if match:
            result.append(dict(success=match[1]=='succeeded', ts=int(match[2]), line=line))
    return result


def ddl(query, fragment):
    old = len(events(fragment))
    sql(query)
    caught()
    found = events(fragment)
    assert len(found) == old+1 and found[-1]['success'], found
    return found[-1]['ts']


def rewind(ts, fragment, ignored=True, feed='main'):
    count = len(events(fragment))
    api('POST', '/'+feed+'/pause')
    native('POST', 'changefeeds/'+feed+'/resume', dict(overwrite_checkpoint_ts=ts-1))
    caught(feed)
    found = events(fragment)
    assert len(found)==count+1 and found[-1]['ts']==ts and found[-1]['success'] != ignored, found
    if ignored:
        assert 'mysql_errno=' in found[-1]['line'], found
    assert metadata(feed,'COUNT(*)','pending_ddl')=='0'
    receipt.setdefault('rewinds',[]).append(dict(feed=feed, ts=ts, result=found[-1]))


def schemas(name):
    return sql(f"SELECT DEFAULT_CHARACTER_SET_NAME,DEFAULT_COLLATION_NAME FROM information_schema.schemata WHERE schema_name='{name}'", True)


def same(table):
    query = f'SELECT * FROM {db}.{table} ORDER BY id'
    assert sql(query)==sql(query,True), (query,run)


try:
    print('DDL replay artifacts:',run,flush=True)
    launch(binary=binary)
    api('POST',body=dict(changefeed_id='main',filter=dict(rules=[db+'.*']),snapshot=False),expected=201)
    create = f'CREATE DATABASE `{db}`'
    sql(f'CREATE DATABASE {db} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
    caught()
    assert schemas(db)=='utf8mb4\tutf8mb4_bin', 'empty source database was skipped: '+str(run)
    found = events(create)
    assert len(found)==1 and found[0]['success'], found
    rewind(found[0]['ts'],create)
    assert schemas(db)=='utf8mb4\tutf8mb4_bin'
    check('an empty database is actually created with source defaults; rewind receives real errno 1007 and validates the existing database')

    fragment = f'CREATE TABLE `{db}`.`p`'
    p_ts = ddl(f'CREATE TABLE {db}.p(id INT PRIMARY KEY,n INT) PARTITION BY RANGE(id) '
               '(PARTITION p0 VALUES LESS THAN (1000),PARTITION p1 VALUES LESS THAN (2000))',fragment)
    rewind(p_ts,fragment)
    t_ts = ddl(f'CREATE TABLE {db}.t(id INT PRIMARY KEY,n INT)',f'CREATE TABLE `{db}`.`t`')
    sql(f'INSERT INTO {db}.p VALUES(100,1);INSERT INTO {db}.t VALUES(200,2)')
    caught()
    rewind(t_ts,f'CREATE TABLE `{db}`.`t`')
    same('p');same('t')
    assert info('main')['rows_copied']==0
    check('partitioned and ordinary CREATE replay on TiDB and MySQL actually hit errno 1050; later keyed rows are retained without a snapshot')

    # A tolerated SQL error cannot acknowledge a structurally different table.
    api('POST','/main/pause')
    sql(f'ALTER TABLE {db}.t ADD unexpected INT',True)
    before = len(events(f'CREATE TABLE `{db}`.`t`'))
    native('POST','changefeeds/main/resume',dict(overwrite_checkpoint_ts=t_ts-1))
    wait(lambda:info('main')['state']=='failed','replayed CREATE schema mismatch',attempts=1800)
    assert int(metadata('main'))==t_ts-1
    assert metadata('main','COUNT(*)','pending_ddl')=='1'
    assert len(events(f'CREATE TABLE `{db}`.`t`'))==before
    assert 'DDL result' in str(info('main')),info('main')
    sql(f'ALTER TABLE {db}.t DROP COLUMN unexpected',True)
    api('POST','/main/resume')
    caught();same('t')
    assert len(events(f'CREATE TABLE `{db}`.`t`'))==before+1
    check('an already-exists error with target drift retains T-1 and the intent; repair/resume retries the rejected command rather than waiting for a nonexistent TiDB job')

    ddl(f'CREATE TABLE {db}.ep(id INT PRIMARY KEY,n INT) PARTITION BY RANGE(id) '
        '(PARTITION p0 VALUES LESS THAN (1000),PARTITION p1 VALUES LESS THAN (2000))',f'CREATE TABLE `{db}`.`ep`')
    ddl(f'CREATE TABLE {db}.et(id INT PRIMARY KEY,n INT)',f'CREATE TABLE `{db}`.`et`')
    exchange = f'ALTER TABLE `{db}`.`ep` EXCHANGE PARTITION `p0` WITH TABLE `{db}`.`et` WITHOUT VALIDATION'

    def identities():
        if is_mysql:
            return sql(f"SELECT TABLE_ID FROM information_schema.innodb_tables WHERE NAME IN ('{db}/et','{db}/ep#p#p0') ORDER BY NAME",True)
        return sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='et';"
                   f"SELECT TIDB_PARTITION_ID FROM information_schema.partitions WHERE table_schema='{db}' AND table_name='ep' AND partition_name='p0'",True)

    original_ids = identities()
    ex_ts = ddl(exchange,exchange)
    first_ids = identities()
    assert first_ids!=original_ids
    rewind(ex_ts,exchange,ignored=False)
    assert identities()==original_ids
    receipt['exchange_identities'] = dict(before=original_ids,after=first_ids,replayed=identities())
    check('explicit EXCHANGE rewind really executes twice and swaps the two target physical identities; it does not reuse an old success log')

    alter = f'ALTER DATABASE `{db}`'
    alter_ts = ddl(f'ALTER DATABASE {db} CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci',alter)
    assert schemas(db)=='utf8mb4\tutf8mb4_general_ci'
    rewind(alter_ts,alter,ignored=False)
    assert schemas(db)=='utf8mb4\tutf8mb4_general_ci'
    check('ALTER DATABASE delivers and replays the committed source charset/collation')

    drop = f'DROP DATABASE `{db}`'
    drop_ts = ddl(f'DROP DATABASE {db}',drop)
    assert not schemas(db)
    rewind(drop_ts,drop)
    assert not schemas(db)
    check('DROP DATABASE removes the selected schema and its tables; replay validates a real database-not-found result')
    api('DELETE','/main')

    # Two feeds sharing a database must not delete each other's user tables.
    guard = db+'_g'
    sql(f'CREATE DATABASE {guard};CREATE TABLE {guard}.a(id INT PRIMARY KEY,n INT);INSERT INTO {guard}.a VALUES(1,10);'
        f'CREATE TABLE {guard}.b(id INT PRIMARY KEY,n INT);INSERT INTO {guard}.b VALUES(1,20)')
    for feed in ['a','b']:
        api('POST',body=dict(changefeed_id=feed,filter=dict(rules=[guard+'.'+feed])),expected=201)
        caught(feed)
    sql(f'CREATE TABLE {guard}.owned(id INT PRIMARY KEY,n INT);INSERT INTO {guard}.owned VALUES(1,99)',True)
    api('POST','/b/pause')
    sql(f'DROP DATABASE {guard}')
    caught('a')
    assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{guard}' AND table_name='a'",True)=='0'
    assert sql(f'SELECT n FROM {guard}.b',True)=='20' and sql(f'SELECT n FROM {guard}.owned',True)=='99'
    assert metadata('a','COUNT(*)','pending_ddl')=='0'
    api('POST','/b/resume');caught('b')
    assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{guard}' AND table_name IN ('a','b')",True)=='0'
    assert sql(f'SELECT n FROM {guard}.owned',True)=='99'
    for feed in ['a','b']:api('DELETE','/'+feed)
    check('filtered DROP DATABASE advances each feed independently while retaining the paused feed\'s table and untracked target data until its own delivery')
    mixed = db+'_MiXeD_库'
    def mixed_jobs():
        rows=sql('SELECT CAST(job_meta AS CHAR) FROM mysql.tidb_ddl_history ORDER BY job_id DESC LIMIT 10')
        receipt['mixed_jobs']=[v for line in rows.splitlines() if (v:=json.loads(line))['query'].find(mixed)>=0]
    api('POST',body=dict(changefeed_id='mixed',filter=dict(rules=[mixed+'.*'])),expected=201)
    sql(f'CREATE DATABASE `{mixed}` CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
    caught('mixed')
    mixed_jobs()
    assert schemas(mixed)=='utf8mb4\tutf8mb4_bin'
    sql(f'ALTER DATABASE `{mixed}` CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci')
    caught('mixed')
    mixed_jobs()
    assert schemas(mixed)=='utf8mb4\tutf8mb4_general_ci'
    sql(f'DROP DATABASE `{mixed}`')
    caught('mixed')
    mixed_jobs()
    assert not schemas(mixed)
    api('DELETE','/mixed')
    check('empty schema CREATE, ALTER and DROP preserve mixed-case and Unicode database names')
    receipt['completed']=True
finally:
    cleanup()
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==digest,
                   owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
