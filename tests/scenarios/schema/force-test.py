#!/usr/bin/env python3
"""Keyless snapshot/CDC multiplicities, exact preimages and durable force mode."""
from force_test import *

base.pop('SINK_URI', None)
base.pop('FORCE_REPLICATE', None)
stamp = run.name.replace('.', '_').replace('-', '_')
db, dest = 'force_' + stamp, 'force_dest_' + stamp

def check(text):
    print(f'PASS: {label} force replication {text}', flush=True)

def caught(id):
    barrier = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        state = info(id)
        assert state['state'] != 'failed', state
        return state['snapshot_done'] and state['checkpoint_tso'] >= barrier
    wait(ready, id + ' durable source barrier', attempts=1200)


def create(id, **options):
    body = dict(changefeed_id=id, replica_config=dict(force_replicate=True), **options)
    api('POST', body=body, expected=201)
    assert info(id)['replica_config']['force_replicate'] is True

def row_lock(table):
    log = open(run / 'row-lock.log', 'w+')
    env = dict(os.environ, MYSQL_PWD='ticdc-rs-demo' if is_mysql else '')
    proc = subprocess.Popen(['mysql', '--unbuffered', '--protocol=tcp', '-h127.0.0.1', f'-P{down_port}', '-uroot', '-NB', '-e',
        f'SELECT CONNECTION_ID(); BEGIN; SELECT n FROM {table} WHERE n=3 FOR UPDATE; SELECT SLEEP(120); ROLLBACK'], env=env, stdout=log, stderr=log)
    locks.append((proc, log))
    def ready():
        log.seek(0); line = log.readline().strip()
        return line.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={line} AND INFO='SELECT SLEEP(120)'", True) == '1'
    wait(ready, 'keyless target row lock')
    log.seek(0); connection = int(log.readline()); lock_connections.append(connection)
    return connection, proc

try:
    print(f'Force replication artifacts: {run}', flush=True)
    sql(f'CREATE DATABASE {db}; CREATE DATABASE {dest}')
    sql(f'''CREATE TABLE {db}.baseline(p INT,n INT,txt VARCHAR(40) COLLATE utf8mb4_general_ci,raw VARBINARY(8),j JSON,d DECIMAL(65,30),tm TIME(6),f FLOAT)
      PARTITION BY RANGE(p)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN(MAXVALUE))''')
    for start in range(0, 1024, 256):
        sql(f'INSERT INTO {db}.baseline VALUES ' + ','.join(
        f"({1 if i < 512 else 11},{i % 7},'dup',X'00FF275C',JSON_OBJECT('double',1e0,'uint',18446744073709551615),12345678901234567890123456789012345.123456789012345678901234567890,'-123:45:56.123456',0.1)"
            for i in range(start, start + 256)))
    server = launch()
    failed = api('POST', body=dict(changefeed_id='default', table=db+'.baseline'), expected=400)
    assert 'PRIMARY KEY' in str(failed)
    assert metadata('default') == ''
    api('DELETE', '/default')
    check('default eligibility still rejects a keyless table before creating its checkpoint')

    create('baseline', table=db+'.baseline', snapshot_batch_size=3, pause=True)
    original = info('baseline')['checkpoint_tso']
    api('POST', '/baseline/resume')
    wait(lambda: 0 < info('baseline')['rows_copied'] < 512, 'first physical partition partial snapshot')
    stop(server, crash=True)
    copied = int(metadata('baseline', 'rows_copied', 'snapshots'))
    assert 0 < copied < 1024 and int(sql(f'SELECT COUNT(*) FROM {db}.baseline', True)) == copied
    cursor = json.loads(metadata('baseline', 'last_key', 'snapshots'))
    assert cursor['partition'] == 0 and int(cursor['key']) > 0
    check('keyless snapshot data, hidden-rowid cursor and duplicate row count commit atomically across kill -9')

    sql(f'''UPDATE {db}.baseline SET n=123 WHERE _tidb_rowid=1;
      DELETE FROM {db}.baseline WHERE _tidb_rowid=2;
      INSERT INTO {db}.baseline(p,n,txt) VALUES(1,NULL,NULL),(11,NULL,NULL);
      ALTER TABLE {db}.baseline ADD COLUMN extra INT DEFAULT 7;
      RENAME TABLE {db}.baseline TO {dest}.baseline''')
    server = launch()
    wait(lambda: 512 < info('baseline')['rows_copied'] < 1024, 'second physical partition partial snapshot')
    stop(server, crash=True)
    cursor = json.loads(metadata('baseline', 'last_key', 'snapshots'))
    assert cursor['partition'] == 1 and int(metadata('baseline', 'ts', 'snapshots')) == original
    assert int(sql(f'SELECT COUNT(*) FROM {db}.baseline', True)) == int(metadata('baseline', 'rows_copied', 'snapshots'))
    server = launch()
    caught('baseline')
    fields = "p,n,HEX(txt),HEX(raw),j,JSON_TYPE(JSON_EXTRACT(j,'$.double')),CAST(d AS CHAR),CAST(tm AS CHAR),CAST(f AS DOUBLE),extra"
    compare(dest+'.baseline', fields)
    assert int(metadata('baseline', 'rows_copied', 'snapshots')) == 1024
    assert int(metadata('baseline', 'ts', 'snapshots')) == original
    assert sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{dest}' AND column_name='_tidb_rowid'", True) == '0'
    assert sql(f"SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema='{dest}' AND NON_UNIQUE=0", True) == '0'
    check('partition cursors resume the original 1024-row TSO through two kills plus offline DML, ADD COLUMN and cross-database RENAME without synthetic target columns or keys')

    api('POST', '/baseline/pause')
    before = metadata('baseline')
    response = api('PUT', '/baseline', body=dict(replica_config=dict(force_replicate=False)), expected=400)
    assert 'immutable' in str(response) and metadata('baseline') == before
    api('PUT', '/baseline', body=dict(replica_config=dict(force_replicate=True)))
    assert info('baseline')['replica_config']['force_replicate'] is True
    check('force mode is durable and immutable; rejected configuration changes leave source progress unchanged')
    api('POST', '/baseline/resume')
    sql(f'ALTER TABLE {dest}.baseline REORGANIZE PARTITION p1 INTO(PARTITION p1 VALUES LESS THAN(20),PARTITION p2 VALUES LESS THAN(MAXVALUE)); UPDATE {dest}.baseline SET p=21 WHERE _tidb_rowid=3; ALTER TABLE {dest}.baseline DROP PARTITION p0; INSERT INTO {dest}.baseline(p,n,txt) VALUES(21,42,\'new physical span\')')
    caught('baseline'); compare(dest+'.baseline', fields)
    check('keyless CDC follows physical partition movement, REORGANIZE and DROP PARTITION barriers')

    sql(f'''CREATE TABLE {db}.exact(txt VARCHAR(40) COLLATE utf8mb4_general_ci,j JSON,n INT);
      INSERT INTO {db}.exact VALUES('a',JSON_ARRAY(1),NULL),('A',JSON_ARRAY(1),NULL),('same',JSON_ARRAY(1e0),1),('same',JSON_ARRAY(1),1),(NULL,NULL,NULL),(NULL,NULL,NULL),(NULL,NULL,NULL);
      CREATE TABLE {db}.nullable(n INT UNIQUE,txt VARCHAR(40));
      INSERT INTO {db}.nullable VALUES(NULL,'duplicate'),(NULL,'duplicate'),(NULL,'duplicate'),(1,'one'),(2,'two');
      CREATE TABLE {db}.generated(n INT,g INT AS(n+1) STORED,v INT AS(n+2) VIRTUAL);
      INSERT INTO {db}.generated(n) VALUES(NULL),(7),(7);
      CREATE TABLE {db}.constant(g INT AS(1) VIRTUAL); INSERT INTO {db}.constant() VALUES(),(),()''')
    sql(f'''CREATE TABLE {db}.chars(n INT,c CHAR(8) COLLATE utf8mb4_general_ci,b BLOB,e ENUM('a','b'),s SET('a','b'),bits BIT(64),tm DATETIME(6));
      INSERT INTO {db}.chars VALUES(1,'x  ',X'00FF275C','b','a,b',18446744073709551615,'2001-02-03 04:05:06.123456'),(2,NULL,X'',NULL,NULL,NULL,NULL)''')
    create('identity', filter=dict(rules=[db+'.exact', db+'.nullable', db+'.generated', db+'.constant', db+'.chars', db+'.future*']))
    caught('identity')
    compare(db+'.exact', "HEX(txt),j,JSON_TYPE(JSON_EXTRACT(j,'$[0]')),n")
    compare(db+'.nullable', 'n,HEX(txt)'); compare(db+'.generated', 'n,g,v'); compare(db+'.constant', 'g')
    check('multi-table forced snapshots retain duplicate and NULL multiplicities, nullable UNIQUE rows, STORED/VIRTUAL values and generated-only row counts')
    upper = sql(f"SELECT _tidb_rowid FROM {db}.exact WHERE BINARY txt=BINARY 'A'")
    double = sql(f"SELECT _tidb_rowid FROM {db}.exact WHERE JSON_TYPE(JSON_EXTRACT(j,'$[0]'))='DOUBLE'")
    sql(f"UPDATE {db}.exact SET txt='Z' WHERE _tidb_rowid={upper}; DELETE FROM {db}.exact WHERE _tidb_rowid={double}; DELETE FROM {db}.exact WHERE txt IS NULL LIMIT 1")
    caught('identity'); compare(db+'.exact', "HEX(txt),j,JSON_TYPE(JSON_EXTRACT(j,'$[0]')),n")
    assert sql(f'SELECT COUNT(*) FROM {db}.exact WHERE txt IS NULL', True) == '2'
    check('old-row matching distinguishes CI strings and JSON INTEGER/DOUBLE, and deletes exactly one all-NULL duplicate')
    sql(f"SET tidb_enable_1pc=OFF; SET tidb_enable_async_commit=OFF; BEGIN; UPDATE {db}.nullable SET n=99 WHERE n=1; UPDATE {db}.nullable SET n=1 WHERE n=2; UPDATE {db}.nullable SET n=2 WHERE n=99; DELETE FROM {db}.nullable WHERE n IS NULL LIMIT 1; UPDATE {db}.generated SET n=8 WHERE n=7 LIMIT 1; DELETE FROM {db}.constant LIMIT 1; COMMIT")
    caught('identity'); compare(db+'.nullable', 'n,HEX(txt)'); compare(db+'.generated', 'n,g,v'); compare(db+'.constant', 'g')
    check('bounded deletes preserve duplicate counts through nullable-UNIQUE swaps and cross-table 2PC with generated-only rows')
    sql(f"UPDATE {db}.chars SET c='Y',tm='2020-02-03 04:05:06.654321' WHERE n=1; UPDATE {db}.chars SET b=X'FF',e='a',s='b',bits=1 WHERE n=2")
    caught('identity'); compare(db+'.chars', 'n,HEX(c),HEX(b),e,s,bits+0,CAST(tm AS CHAR)')
    check('complete preimages handle CHAR padding, binary empty/NULL, ENUM/SET, unsigned BIT(64) and temporal fractions')
    sql(f"DELETE FROM {db}.nullable WHERE n IS NULL; ALTER TABLE {db}.nullable MODIFY n INT NOT NULL; UPDATE {db}.nullable SET n=3 WHERE n=2; ALTER TABLE {db}.nullable DROP INDEX n; INSERT INTO {db}.nullable VALUES(3,'duplicate key now allowed'); DELETE FROM {db}.nullable WHERE txt='one'")
    caught('identity'); compare(db+'.nullable', 'n,HEX(txt)')
    check('DDL switches between a usable NOT NULL UNIQUE identity and full old-row matching when the last key is dropped')

    connection, held = row_lock(db+'.nullable')
    prior = sql(f"SELECT JSON_ARRAY(HEX(txt),j,JSON_TYPE(JSON_EXTRACT(j,'$[0]')),n) FROM {db}.exact ORDER BY 1", True)
    txn = json.loads(sql(f"SET tidb_enable_1pc=OFF; SET tidb_enable_async_commit=OFF; BEGIN; UPDATE {db}.exact SET n=2 WHERE txt='same'; INSERT INTO {db}.exact VALUES(NULL,NULL,NULL); UPDATE {db}.nullable SET txt='blocked' WHERE n=3; COMMIT; SELECT @@tidb_last_txn_info"))
    marker = f'UPDATE `{db}`.`nullable`'
    wait(lambda: sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE INSTR(INFO,'{marker}')>0 AND ID!=CONNECTION_ID()", True) != '0', 'keyless CDC transaction blocked before commit')
    assert int(metadata('identity')) < int(txn['commit_ts'])
    assert sql(f"SELECT JSON_ARRAY(HEX(txt),j,JSON_TYPE(JSON_EXTRACT(j,'$[0]')),n) FROM {db}.exact ORDER BY 1", True) == prior
    stop(server, crash=True)
    sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {connection}', True); lock_connections.remove(connection); held.wait(timeout=15)
    server = launch(); caught('identity')
    compare(db+'.exact', "HEX(txt),j,JSON_TYPE(JSON_EXTRACT(j,'$[0]')),n"); compare(db+'.nullable', 'n,HEX(txt)')
    check('a keyless cross-table transaction remains invisible before commit and fully replays after a mid-transaction kill without extra duplicate inserts')
    sql(f"CREATE TABLE {db}.future(n INT,txt VARBINARY(40)); INSERT INTO {db}.future VALUES(7,X'61'),(7,X'61'),(NULL,NULL); DROP TABLE {db}.future; CREATE TABLE {db}.future(n INT,txt VARBINARY(40),extra INT DEFAULT 9); INSERT INTO {db}.future VALUES(8,X'62',9),(8,X'62',9),(NULL,NULL,9)")
    caught('identity'); compare(db+'.future', 'n,HEX(txt),extra')
    check('a running forced catalog discovers new keyless tables and their ephemeral DROP/CREATE lifecycle with the original mode')

    api('POST', '/identity/pause'); stop(server, crash=True)
    sql(f'ALTER TABLE {db}.exact ADD COLUMN extra INT DEFAULT 9; UPDATE {db}.exact SET extra=11 WHERE n=1; TRUNCATE TABLE {db}.generated; INSERT INTO {db}.generated(n) VALUES(19),(19)')
    server = launch(); assert info('identity')['state'] == 'stopped'
    api('POST', '/identity/resume'); caught('identity')
    compare(db+'.exact', "HEX(txt),j,JSON_TYPE(JSON_EXTRACT(j,'$[0]')),n,extra"); compare(db+'.generated', 'n,g,v')
    assert info('identity')['replica_config']['force_replicate'] is True
    check('paused force mode survives controller restart and offline ADD COLUMN/TRUNCATE without losing the original row multiplicities')
    api('POST', '/identity/pause')
    sql(f'CREATE TABLE {db}.late(n INT); INSERT INTO {db}.late VALUES(7),(7),(NULL)')
    cli('create', 'cli', '--table', db+'.late', '--force-replicate', 'true', '--paused')
    assert info('cli')['replica_config']['force_replicate'] is True
    api('POST', '/cli/resume'); caught('cli'); compare(db+'.late', 'n')
    check('CLI enables force mode explicitly and copies duplicate rows without creating a replication key')
    for id in ['baseline', 'identity', 'cli']:api('DELETE', '/'+id)
    check('removal clears forced task metadata while retaining replicated user rows')
finally:
    cleanup()
