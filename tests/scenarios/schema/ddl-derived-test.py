#!/usr/bin/env python3
"""DDL-only generated results: typed rows, multiplicities and durable intents."""
from force_test import *
base.pop('SINK_URI',None);base.pop('FORCE_REPLICATE',None)
db='ddl_values_'+run.name.replace('.','_').replace('-','_')
def check(text):print(f'PASS: {label} DDL values {text}',flush=True)
def caught(id):
    barrier=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def done():
        state=info(id);assert state['state']!='failed',state
        return state['snapshot_done'] and state['checkpoint_tso']>=barrier
    wait(done,id+' derived-value barrier',attempts=1800)
def failed(id):
    wait(lambda:info(id)['state']=='failed',id+' DDL result failure',attempts=1800)
    state=info(id);assert 'DDL derived-value' in str(state),state
    pending=int(sql(f"SELECT ts FROM tidb_cdc.pending_ddl WHERE feed='{key(id)}'",True))
    assert state['checkpoint_tso']==pending-1,state
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.schema_history WHERE feed='{key(id)}' AND ts={pending}",True)=='0'
    return pending

try:
    print(f'DDL derived-value artifacts: {run}',flush=True)
    table=db+'.a'
    sql(f'''CREATE DATABASE {db}; CREATE TABLE {table}(id INT PRIMARY KEY,n INT,s VARCHAR(30),
      d DECIMAL(65,30),f FLOAT,j JSON,payload BLOB) COLLATE utf8mb4_bin''')
    sql(f'INSERT INTO {table} VALUES '+','.join(f"({i},{i},'row-{i}',12345678901234567890123456789012345.123456789012345678901234567890,0.1,JSON_OBJECT('k','中文😀-{i}','quo''te','é-path','d',CAST('1.0' AS JSON),'u',CAST(7 AS UNSIGNED)),REPEAT('x',16384))" for i in range(1,65)))
    server=launch();api('POST',body=dict(changefeed_id='derived',table=table,sorter=dict(memory_quota_bytes=2<<20,disk_quota_bytes=128<<20)),expected=201);caught('derived')
    sql(f'''SET SESSION sql_mode='NO_BACKSLASH_ESCAPES';
      ALTER TABLE {table} ADD g VARCHAR(30) AS(CAST(JSON_UNQUOTE(JSON_EXTRACT(j,'$."quo''te"')) AS CHAR(30))) VIRTUAL;
      ALTER TABLE {table} ADD gd DECIMAL(65,30) AS(d+CAST(n AS DECIMAL(65,30))) VIRTUAL;
      ALTER TABLE {table} ADD KEY hidden ((CAST(s AS CHAR(30) CHARACTER SET latin1)))''')
    caught('derived');compare(table,'id,n,HEX(s),CAST(d AS CHAR),j,HEX(g),CAST(gd AS CHAR),SHA2(payload,256)')
    check('DDL without row events verifies ordinary data, exact DECIMAL/FLOAT, typed JSON, generated results and hidden indexes within a 2 MiB budget')

    api('POST','/derived/pause');sql(f"UPDATE {table} SET s='target drift' WHERE id=1",True)
    sql(f"ALTER TABLE {table} COMMENT='validate existing rows'")
    api('POST','/derived/resume');pending=failed('derived')
    assert sql(f"SELECT TABLE_COMMENT FROM information_schema.tables WHERE table_schema='{db}' AND table_name='a'",True)=='validate existing rows'
    check('ordinary-row drift is detected after implicit DDL commit while the original intent, checkpoint and schema history remain unacknowledged')
    stop(server,crash=True);sql(f"UPDATE {table} SET s='row-1' WHERE id=1",True)
    server=launch();api('POST','/derived/resume');caught('derived')
    assert info('derived')['checkpoint_tso']>=pending
    compare(table,'id,n,HEX(s),CAST(d AS CHAR),j,HEX(g),CAST(gd AS CHAR),SHA2(payload,256)')
    check('restart replays the committed DDL intent and verifies its fixed source TSO after repairing target data')
    sql(f'''RENAME TABLE {table} TO {db}.renamed;
      ALTER TABLE {db}.renamed DROP COLUMN gd;
      TRUNCATE TABLE {db}.renamed;
      ALTER TABLE {db}.renamed DROP INDEX hidden;
      ALTER TABLE {db}.renamed DROP COLUMN g''')
    caught('derived');assert sql(f'SELECT COUNT(*) FROM {db}.renamed',True)=='0'
    api('DELETE','/derived')
    check('RENAME, empty TRUNCATE, index removal and dropping the final generated column retain complete DDL evidence')

    table=db+'.duplicates'
    sql(f'''CREATE TABLE {table}(n INT,s VARCHAR(30),j JSON) COLLATE utf8mb4_bin
      PARTITION BY RANGE(n)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE);
      INSERT INTO {table} VALUES(1,'é',JSON_OBJECT('x',1)),(1,'é',JSON_OBJECT('x',1)),
      (1,'é',JSON_OBJECT('x',CAST('1.0' AS JSON))),(20,'é',JSON_OBJECT('x',CAST(7 AS UNSIGNED))),
      (NULL,NULL,NULL),(NULL,NULL,CAST('null' AS JSON))''')
    api('POST',body=dict(changefeed_id='duplicates',table=table,replica_config=dict(force_replicate=True)),expected=201);caught('duplicates')
    api('POST','/duplicates/pause')
    sql(f'''DELETE FROM {table} WHERE JSON_TYPE(JSON_EXTRACT(j,'$.x'))='DOUBLE' LIMIT 1;
      INSERT INTO {table}(n,s,j) VALUES(1,'é',JSON_OBJECT('x',1))''',True)
    assert sql(f'SELECT COUNT(*) FROM {table}',True)=='6'
    sql(f'''ALTER TABLE {table} ADD g JSON AS(JSON_OBJECT('v',CAST(s AS CHAR(30) CHARACTER SET latin1),
      'kind',JSON_TYPE(JSON_EXTRACT(j,'$.x')),'x',JSON_EXTRACT(j,'$.x'))) VIRTUAL''')
    api('POST','/duplicates/resume');failed('duplicates')
    check('equal total counts cannot hide changed duplicate multiplicities or INTEGER/DOUBLE/unsigned JSON groups in forced partitioned tables')
    sql(f'''DELETE FROM {table} WHERE n=1 AND JSON_TYPE(JSON_EXTRACT(j,'$.x'))='INTEGER' LIMIT 1;
      INSERT INTO {table}(n,s,j) VALUES(1,'é',JSON_OBJECT('x',CAST('1.0' AS JSON)))''',True)
    api('POST','/duplicates/resume');caught('duplicates')
    compare(table,"n,HEX(s),j,g,JSON_TYPE(JSON_EXTRACT(j,'$.x')),JSON_TYPE(JSON_EXTRACT(g,'$.x'))")
    api('DELETE','/duplicates')
    check('repaired forced duplicates, SQL NULL, JSON null and small unsigned JSON values verify and advance the retained intent')

    table=db+'.virtual_key'
    sql(f'''CREATE TABLE {table}(n INT NOT NULL,s VARCHAR(30) NOT NULL,UNIQUE KEY ordinary(n)) COLLATE utf8mb4_bin;
      INSERT INTO {table} VALUES(1,'Alpha'),(2,'Beta')''')
    api('POST',body=dict(changefeed_id='virtual-key',table=table),expected=201);caught('virtual-key')
    sql(f'''ALTER TABLE {table} ADD g VARCHAR(30) AS(CAST(s AS CHAR(30))) VIRTUAL NOT NULL;
      ALTER TABLE {table} ADD UNIQUE KEY generated_key(g);
      ALTER TABLE {table} DROP INDEX ordinary''')
    caught('virtual-key');compare(table,'n,HEX(s),HEX(g)');api('DELETE','/virtual-key')
    check('DDL proof cursors and row identities follow a newly selected virtual generated UNIQUE key')

    sql(f'''CREATE TABLE {db}.m1(id INT PRIMARY KEY,s VARCHAR(30),g VARCHAR(30) AS(CAST(s AS CHAR(30))) VIRTUAL) COLLATE utf8mb4_bin;
      CREATE TABLE {db}.m2(id INT PRIMARY KEY,s VARCHAR(30)) COLLATE utf8mb4_bin;
      INSERT INTO {db}.m1(id,s) VALUES(1,'é-left'); INSERT INTO {db}.m2 VALUES(2,'right')''')
    api('POST',body=dict(changefeed_id='cycle',filter=dict(rules=[db+'.m1',db+'.m2'])),expected=201);caught('cycle')
    api('POST','/cycle/pause');sql(f"UPDATE {db}.m1 SET s='drift' WHERE id=1",True)
    sql(f'RENAME TABLE {db}.m1 TO {db}.tmp,{db}.m2 TO {db}.m1,{db}.tmp TO {db}.m2')
    api('POST','/cycle/resume');pending=failed('cycle')
    witness=sql(f"SELECT new_name FROM tidb_cdc.ddl_witnesses WHERE feed='{key('cycle')}'",True)
    assert witness and sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='tidb_cdc' AND table_name='{witness}'",True)=='1'
    assert sql(f'SELECT id,HEX(g) FROM {db}.m2',True)=='1\t6472696674'
    stop(server,crash=True);sql(f"UPDATE {db}.m2 SET s='é-left' WHERE id=1",True)
    server=launch();api('POST','/cycle/resume');caught('cycle')
    compare(db+'.m1','id,HEX(s)');compare(db+'.m2','id,HEX(s),HEX(g)')
    assert info('cycle')['checkpoint_tso']>=pending
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.ddl_witnesses WHERE feed='{key('cycle')}'",True)=='0'
    api('DELETE','/cycle')
    check('a committed mixed-schema cyclic RENAME retains its witness on proof failure and resumes after restart without swapping tables twice')

    table=db+'.incompatible'
    sql(f"CREATE TABLE {table}(id INT PRIMARY KEY,s VARCHAR(30)) COLLATE utf8mb4_bin; INSERT INTO {table} VALUES(1,'中文')")
    api('POST',body=dict(changefeed_id='incompatible',table=table),expected=201);caught('incompatible')
    sql(f'ALTER TABLE {table} ADD g VARCHAR(30) AS(CAST(s AS CHAR(30) CHARACTER SET latin1)) VIRTUAL')
    if is_mysql:
        pending=failed('incompatible');stop(server,crash=True);server=launch();api('POST','/incompatible/resume');assert failed('incompatible')==pending
        assert sql(f'SELECT HEX(s),HEX(g) FROM {table}',True)=='E4B8ADE69687\t3F3F'
    else:caught('incompatible');compare(table,'id,HEX(s),HEX(g)')
    (run/'incompatible.json').write_text(json.dumps(dict(source=sql(f'SELECT id,HEX(s),HEX(g) FROM {table}'),target=sql(f'SELECT id,HEX(s),HEX(g) FROM {table}',True),state=info('incompatible')),ensure_ascii=False,indent=2))
    api('DELETE','/incompatible')
    check('DDL-only incompatible latin1 results retain the committed-schema intent across restart and never acknowledge progress, while TiDB preserves Unicode')
finally:cleanup()
