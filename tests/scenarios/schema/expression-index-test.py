#!/usr/bin/env python3
"""Real TiDB functional indexes, hidden column offsets and SQL recovery."""
from force_test import *

base.pop('SINK_URI', None); base.pop('FORCE_REPLICATE', None)
db = 'expr_' + run.name.replace('.', '_').replace('-', '_')
dest = db + '_dest'

def check(text): print(f'PASS: {label} expression indexes {text}', flush=True)

def caught(id):
    barrier = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        state = info(id); assert state['state'] != 'failed', state
        return state['snapshot_done'] and state['checkpoint_tso'] >= barrier
    wait(ready, id + ' expression index barrier', attempts=1200)

def indexes(table):
    database, name = table.split('.')
    query = f"SELECT INDEX_NAME,NON_UNIQUE,SEQ_IN_INDEX,IF(EXPRESSION IS NOT NULL,'<expression>',COLUMN_NAME),SUB_PART FROM information_schema.statistics WHERE table_schema='{database}' AND table_name='{name}' ORDER BY BINARY INDEX_NAME,SEQ_IN_INDEX"
    assert sql(query) == sql(query, True), (sql(query), sql(query, True), run)
    assert sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{database}' AND table_name='{name}' AND column_name LIKE '_V$_%'", True) == '0'

try:
    print(f'Expression index artifacts: {run}', flush=True)
    sql(f'''CREATE DATABASE {db}; CREATE DATABASE {dest};
      CREATE TABLE {db}.a(id BIGINT PRIMARY KEY,n INT NOT NULL,s VARCHAR(40) COLLATE utf8mb4_bin NOT NULL,payload JSON,
        UNIQUE KEY ux ((n+1)),KEY mix(s,(lower(s)),(n*2)),KEY jf ((cast(json_extract(payload,'$.n') as signed))));
      ALTER TABLE {db}.a ADD COLUMN e ENUM('a','b') DEFAULT 'b', ADD COLUMN tail VARCHAR(30) DEFAULT 'tail' ''')
    for start in range(1, 513, 128):
        sql(f'INSERT INTO {db}.a(id,n,s,payload) VALUES ' + ','.join(f"({i},{i},'中文-{i}',JSON_OBJECT('n',{i}))" for i in range(start, start+128)))
    server = launch()
    api('POST', body=dict(changefeed_id='baseline', table=db+'.a', snapshot_batch_size=3, pause=True), expected=201)
    original = info('baseline')['checkpoint_tso']
    api('POST', '/baseline/resume')
    def partial():
        state = info('baseline'); assert state['state'] != 'failed', state
        return 0 < state['rows_copied'] < 512
    wait(partial, 'partial functional-index snapshot')
    stop(server, crash=True)
    copied = int(metadata('baseline', 'rows_copied', 'snapshots'))
    assert 0 < copied < 512 and int(sql(f'SELECT COUNT(*) FROM {db}.a', True)) == copied
    check('snapshot data and visible-column cursor commit atomically with internal hidden columns across kill -9')
    sql(f'''UPDATE {db}.a SET s='offline' WHERE id=1;
      ALTER TABLE {db}.a RENAME INDEX mix TO renamed;
      ALTER TABLE {db}.a ADD KEY later ((n+5));
      ALTER TABLE {db}.a DROP INDEX ux;
      ALTER TABLE {db}.a ADD UNIQUE KEY ux ((n+2));
      RENAME TABLE {db}.a TO {dest}.a''')
    server = launch(); caught('baseline')
    fields = 'id,n,HEX(s),payload,e,HEX(tail)'
    compare(dest+'.a', fields); indexes(dest+'.a')
    assert int(metadata('baseline', 'rows_copied', 'snapshots')) == 512
    assert int(metadata('baseline', 'ts', 'snapshots')) == original
    check('512-row snapshot resumes its original TSO through offline index ADD/DROP/RENAME, changed expressions and cross-database RENAME')
    sql(f'''SET tidb_enable_1pc=OFF; SET tidb_enable_async_commit=OFF;
      BEGIN; UPDATE {dest}.a SET n=900 WHERE id=1; UPDATE {dest}.a SET n=1 WHERE id=2; UPDATE {dest}.a SET n=2 WHERE id=1;
      UPDATE {dest}.a SET id=600,s='changed',payload=JSON_OBJECT('n',-7),e='a',tail='after hidden' WHERE id=3;
      DELETE FROM {dest}.a WHERE id=4; INSERT INTO {dest}.a(id,n,s,payload) VALUES(700,700,'new',NULL); COMMIT''')
    caught('baseline'); compare(dest+'.a', fields); indexes(dest+'.a')
    check('two-pass CDC preserves UNIQUE expression swaps, primary-key changes, JSON, ENUM and columns appended after hidden offsets')
    api('POST', '/baseline/pause'); stop(server, crash=True)
    sql(f'''ALTER TABLE {dest}.a DROP INDEX later;
      ALTER TABLE {dest}.a DROP INDEX renamed;
      ALTER TABLE {dest}.a ADD KEY mixed ((lower(s)),tail(3),(n+9));
      ALTER TABLE {dest}.a ADD COLUMN final_col VARBINARY(10) DEFAULT 'x';
      UPDATE {dest}.a SET final_col=X'00FF' WHERE id=600''')
    server = launch(); assert info('baseline')['state'] == 'stopped'
    api('POST', '/baseline/resume'); caught('baseline')
    compare(dest+'.a', fields+',HEX(final_col)'); indexes(dest+'.a')
    check('durable catalog history restores mixed named/prefix/expression indexes and visible columns after a paused controller crash')
    api('DELETE', '/baseline')

    sql(f'''CREATE TABLE {db}.nonidentity(n INT NOT NULL,s VARCHAR(30),UNIQUE KEY only_expr ((n+1)));
      INSERT INTO {db}.nonidentity VALUES(1,'one'),(2,'two');
      CREATE TABLE {db}.duplicates(n INT,s VARCHAR(30),KEY expr ((n+1)));
      INSERT INTO {db}.duplicates VALUES(7,'same'),(7,'same'),(NULL,NULL),(NULL,NULL);
      CREATE TABLE {db}.mixed(n INT NOT NULL,s VARCHAR(30),UNIQUE KEY mixed(s,(n+1)));
      INSERT INTO {db}.mixed VALUES(1,'same'),(2,'same'),(3,NULL),(4,NULL)''')
    rejected = api('POST', body=dict(changefeed_id='default', table=db+'.nonidentity'), expected=400)
    assert 'PRIMARY KEY' in str(rejected) and metadata('default') == ''
    api('DELETE', '/default')
    check('NOT NULL UNIQUE expression columns remain ineligible as upstream TiCDC replication keys')
    api('POST', body=dict(changefeed_id='forced', filter=dict(rules=[db+'.nonidentity', db+'.duplicates', db+'.mixed']), replica_config=dict(force_replicate=True)), expected=201)
    caught('forced'); compare(db+'.nonidentity', 'n,HEX(s)'); compare(db+'.duplicates', 'n,HEX(s)')
    sql(f'''UPDATE {db}.nonidentity SET n=3 WHERE n=1;
      DELETE FROM {db}.duplicates WHERE n IS NULL LIMIT 1;
      UPDATE {db}.duplicates SET s='one duplicate' WHERE _tidb_rowid=1;
      ALTER TABLE {db}.duplicates ADD KEY more ((n+5));
      INSERT INTO {db}.duplicates VALUES(NULL,NULL);
      DELETE FROM {db}.mixed WHERE n=2; UPDATE {db}.mixed SET s='changed' WHERE n=4''')
    caught('forced'); compare(db+'.nonidentity', 'n,HEX(s)'); compare(db+'.duplicates', 'n,HEX(s)')
    indexes(db+'.nonidentity'); indexes(db+'.duplicates')
    compare(db+'.mixed', 'n,HEX(s)'); indexes(db+'.mixed')
    check('force replication preserves expression-only tables, NULL duplicate counts and one-row preimages without exporting hidden columns')
    api('DELETE', '/forced')

    # Same name/type/index name, different operator binding must fail before
    # snapshot rows or progress can be committed into a precreated target.
    sql(f'CREATE TABLE {db}.drift(id INT PRIMARY KEY,n INT,KEY fx (((n+1)*2))); INSERT INTO {db}.drift VALUES(1,5)')
    sql(f'CREATE DATABASE IF NOT EXISTS {db}; CREATE TABLE {db}.drift(id INT PRIMARY KEY,n INT,KEY fx ((n+1*2))) COLLATE utf8mb4_bin', True)
    api('POST', body=dict(changefeed_id='drift', table=db+'.drift'), expected=201)
    initial = info('drift')['checkpoint_tso']
    wait(lambda: info('drift')['state'] == 'failed', 'index expression drift rejection')
    assert 'index definition mismatch' in str(info('drift'))
    assert sql(f'SELECT COUNT(*) FROM {db}.drift', True) == '0'
    assert info('drift')['rows_copied'] == 0 and info('drift')['checkpoint_tso'] == initial
    check('expression AST validation rejects changed operator binding before target rows or checkpoint advancement')
    api('DELETE', '/drift')
finally:
    cleanup()
