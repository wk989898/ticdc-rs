#!/usr/bin/env python3
"""CHAR CAST charsets in generated columns/indexes, recovery and schema drift."""
from force_test import *

base.pop('SINK_URI', None); base.pop('FORCE_REPLICATE', None)
db = 'cast_' + run.name.replace('.', '_').replace('-', '_')
dest = db + '_dest'

def check(text): print(f'PASS: {label} CHAR CAST {text}', flush=True)
def caught(id):
    barrier = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        state = info(id); assert state['state'] != 'failed', state
        return state['snapshot_done'] and state['checkpoint_tso'] >= barrier
    wait(ready, id + ' charset barrier', attempts=1200)

try:
    print(f'CHAR CAST artifacts: {run}', flush=True)
    sql(f'''CREATE DATABASE {db}; CREATE DATABASE {dest};
      CREATE TABLE {db}.a(id INT PRIMARY KEY,n INT,s VARCHAR(40) COLLATE utf8mb4_bin,j JSON,
        g VARCHAR(30) AS(CAST(JSON_UNQUOTE(JSON_EXTRACT(j,'$.k')) AS CHAR(30))) VIRTUAL,
        gs VARCHAR(30) AS(CAST(s AS CHAR(30) CHARACTER SET latin1)) STORED,
        gl VARCHAR(30) CHARACTER SET utf8 COLLATE utf8_bin AS(CAST(s AS CHAR(30) CHARACTER SET utf8)) VIRTUAL,
        gb VARBINARY(30) AS(CAST(s AS BINARY(30))) VIRTUAL,
        gn VARCHAR(30) AS(CAST(CAST(s AS CHAR(20) CHARACTER SET latin1) AS CHAR(30))) VIRTUAL,
        eq INT AS(CAST(s AS CHAR(30) CHARACTER SET latin1)='A') VIRTUAL,
        gf FLOAT AS(CAST(n AS CHAR)*1e-1) VIRTUAL,
        gd DOUBLE AS(CAST(CAST(n AS CHAR) AS DOUBLE)*1e-1) VIRTUAL,
        deci DECIMAL(65,30) AS(CAST(CAST(n AS CHAR) AS DECIMAL(65,30))+0.000000000000000000000000000001) VIRTUAL,
        KEY fx ((CAST(JSON_UNQUOTE(JSON_EXTRACT(j,'$.k')) AS CHAR(30)))),
        KEY latin ((CAST(s AS CHAR(30) CHARACTER SET latin1))),
        KEY legacy_index ((CAST(s AS CHAR(30) CHARACTER SET utf8))),
        KEY numeric_index ((CAST(n AS CHAR)))) COLLATE utf8mb4_bin''')
    for start in range(1,513,128):
        sql(f'INSERT INTO {db}.a(id,n,s,j) VALUES '+','.join(f"({i},{i},'é-{i}',JSON_OBJECT('k','中文😀-{i}'))" for i in range(start,start+128)))
    server=launch()
    api('POST',body=dict(changefeed_id='cast',table=db+'.a',snapshot_batch_size=3,pause=True),expected=201)
    baseline=info('cast')['checkpoint_tso']; api('POST','/cast/resume')
    def partial():
        state=info('cast'); assert state['state']!='failed',state
        return 0<state['rows_copied']<512
    wait(partial,'CHAR CAST partial snapshot'); stop(server,crash=True)
    copied=int(metadata('cast','rows_copied','snapshots'))
    assert 0<copied<512 and int(sql(f'SELECT COUNT(*) FROM {db}.a',True))==copied
    check('partial snapshot commits data and cursor atomically with implicit UTF8, latin1, utf8 aliases, binary and nested conversions')
    sql(f'''UPDATE {db}.a SET s='é-offline',j=JSON_OBJECT('k','新😀') WHERE id=1;
      ALTER TABLE {db}.a DROP INDEX fx;
      ALTER TABLE {db}.a ADD KEY fx ((CAST(JSON_UNQUOTE(JSON_EXTRACT(j,'$.k')) AS CHAR(25) CHARACTER SET utf8mb4)));
      RENAME TABLE {db}.a TO {dest}.a''')
    server=launch(); caught('cast')
    fields='id,n,HEX(s),j,HEX(g),HEX(gs),HEX(gl),HEX(gb),HEX(gn),eq,gd,CAST(deci AS CHAR)'
    compare(dest+'.a',fields)
    assert int(metadata('cast','ts','snapshots'))==baseline and int(metadata('cast','rows_copied','snapshots'))==512
    check('512-row snapshot resumes its original TSO across index length replacement, offline DML and cross-database RENAME')
    sql(f'''SET tidb_enable_1pc=OFF; SET tidb_enable_async_commit=OFF;
      BEGIN; UPDATE {dest}.a SET id=600,n=-7,s='é-updated',j=JSON_OBJECT('k','变化😀') WHERE id=2;
      UPDATE {dest}.a SET n=NULL,s=NULL,j=NULL WHERE id=3; DELETE FROM {dest}.a WHERE id=4;
      UPDATE {dest}.a SET s='a' WHERE id=5;
      INSERT INTO {dest}.a(id,n,s,j) VALUES(700,700,'é-new',JSON_OBJECT('k','新增😀')); COMMIT''')
    caught('cast'); compare(dest+'.a',fields)
    assert sql(f'SELECT gf=0.5 FROM {dest}.a WHERE id=5')=='1'
    assert sql(f'SELECT gf=0.5 FROM {dest}.a WHERE id=5',True)=='1'
    check('cross-engine 2PC preserves Unicode, NULL, generated STORED/VIRTUAL values, binary padding and primary-key changes')
    api('POST','/cast/pause'); stop(server,crash=True)
    sql(f'''ALTER TABLE {dest}.a DROP INDEX legacy_index;
      ALTER TABLE {dest}.a MODIFY gl VARCHAR(30) AS(CAST(s AS CHAR(16) CHARACTER SET utf8mb4)) VIRTUAL;
      ALTER TABLE {dest}.a ADD KEY legacy_index ((CAST(s AS CHAR(16) CHARACTER SET utf8mb4)));
      UPDATE {dest}.a SET s='é-restart' WHERE id=600''')
    server=launch(); assert info('cast')['state']=='stopped'
    api('POST','/cast/resume'); caught('cast'); compare(dest+'.a',fields)
    check('paused controller restart replays charset and length DDL without losing the durable expression history')
    api('DELETE','/cast')

    for kind,target in [('charset','CAST(s AS CHAR(12) CHARACTER SET latin1)'),('length','CAST(s AS CHAR(13))'),('binary','CAST(s AS BINARY(12))'),('collation','CAST(s AS CHAR(12)) COLLATE utf8mb4_general_ci')]:
        table=db+'.bad_'+kind
        source='CAST(s AS CHAR(12))'+(' COLLATE utf8mb4_bin' if kind=='collation' else '')
        sql(f'CREATE TABLE {table}(id INT PRIMARY KEY,s VARCHAR(30),g VARCHAR(30) AS({source}) VIRTUAL,KEY fx (({source}))) COLLATE utf8mb4_bin; INSERT INTO {table}(id,s) VALUES(1,\'abc\')')
        sql(f'CREATE DATABASE IF NOT EXISTS {db}; CREATE TABLE {table}(id INT PRIMARY KEY,s VARCHAR(30),g VARCHAR(30) AS({target}) VIRTUAL,KEY fx (({target}))) COLLATE utf8mb4_bin',True)
        api('POST',body=dict(changefeed_id=kind,table=table),expected=201)
        initial=info(kind)['checkpoint_tso']
        wait(lambda:info(kind)['state']=='failed','reject different CHAR CAST '+kind)
        state=info(kind)
        assert 'generated expression mismatch' in str(state),state
        assert state['rows_copied']==0 and state['checkpoint_tso']==initial
        assert sql(f'SELECT COUNT(*) FROM {table}',True)=='0'
        api('DELETE','/'+kind)
    check('different charsets, lengths, binary semantics and collations fail before snapshot rows or checkpoint advancement')

    sql(f'''CREATE TABLE {db}.unique_cast(id INT PRIMARY KEY,s VARCHAR(30) COLLATE utf8mb4_bin,
      UNIQUE KEY latin ((CAST(s AS CHAR(30) CHARACTER SET latin1))),
      UNIQUE KEY comparison ((CAST(s AS CHAR(30) CHARACTER SET latin1)='A')),
      KEY `mixed ! index`(s(2),(CAST(s AS CHAR(30) CHARACTER SET latin1)))) COLLATE utf8mb4_bin;
      INSERT INTO {db}.unique_cast VALUES(1,'A'),(2,'a')''')
    api('POST',body=dict(changefeed_id='unique-cast',table=db+'.unique_cast'),expected=201)
    caught('unique-cast'); compare(db+'.unique_cast','id,HEX(s)')
    sql(f'''ALTER TABLE {db}.unique_cast RENAME INDEX latin TO renamed;
      DELETE FROM {db}.unique_cast WHERE id=1; UPDATE {db}.unique_cast SET s='B' WHERE id=2''')
    caught('unique-cast'); compare(db+'.unique_cast','id,HEX(s)')
    api('DELETE','/unique-cast')
    check('binary source collations survive unique CHAR and boolean functional keys, mixed index positions and RENAME INDEX')

    table=db+'.precreated'
    definition=f'''CREATE TABLE {table}(id INT PRIMARY KEY,s VARCHAR(30),
      KEY fx ((CAST(s AS CHAR(30) CHARACTER SET latin1)))) COLLATE utf8mb4_bin'''
    sql(definition+f"; INSERT INTO {table} VALUES(1,'A'),(2,'a')")
    sql(definition,True)
    api('POST',body=dict(changefeed_id='precreated',table=table,pause=True),expected=201)
    baseline=info('precreated')['checkpoint_tso']; api('POST','/precreated/resume')
    if is_mysql:
        wait(lambda:info('precreated')['state']=='failed','precreated hidden collation mismatch')
        state=info('precreated'); assert 'index collation mismatch' in str(state),state
        assert state['checkpoint_tso']==baseline and state['rows_copied']==0
        assert sql(f'SELECT COUNT(*) FROM {table}',True)=='0'
        sql(f'ALTER TABLE {table} DROP INDEX fx, ADD KEY fx ((CAST(CAST(s AS CHAR(30) CHARACTER SET latin1) AS CHAR(30) CHARACTER SET latin1) COLLATE latin1_bin))',True)
        api('POST','/precreated/resume')
    caught('precreated'); compare(table,'id,HEX(s)')
    api('DELETE','/precreated')
    check('precreated functional indexes require the persisted hidden collation and resume after a precise target-side repair')

    table=db+'.nbs'
    # The source job has NO_BACKSLASH_ESCAPES but no public generated column.
    # MySQL reparses functional DDL and requires canonical metadata rendering.
    sql(f'''CREATE TABLE {table}(id INT PRIMARY KEY,j JSON);
      INSERT INTO {table} VALUES(1,JSON_OBJECT('quo''te','é\\value'))''')
    api('POST',body=dict(changefeed_id='nbs',table=table),expected=201); caught('nbs')
    sql(f'''SET SESSION sql_mode='NO_BACKSLASH_ESCAPES';
      ALTER TABLE {table} ADD KEY quoted ((CAST(JSON_UNQUOTE(JSON_EXTRACT(j,'$."quo''te"')) AS CHAR(30) CHARACTER SET utf8mb4)));
      UPDATE {table} SET j=JSON_OBJECT('quo''te','é\\changed') WHERE id=1''')
    caught('nbs'); compare(table,'id,j')
    api('DELETE','/nbs')
    check('functional-only CHAR index DDL with an apostrophe JSON path replays NO_BACKSLASH_ESCAPES jobs without corrupting literals')

    table=db+'.semantics'
    sql(f'''CREATE TABLE {table}(id INT PRIMARY KEY,s VARCHAR(30) COLLATE utf8mb4_bin,
      g VARCHAR(30) AS(CAST(s AS CHAR(30) CHARACTER SET latin1)) VIRTUAL,
      KEY fx ((CAST(s AS CHAR(30) CHARACTER SET latin1)))) COLLATE utf8mb4_bin;
      INSERT INTO {table}(id,s) VALUES(1,'中文')''')
    api('POST',body=dict(changefeed_id='semantics',table=table,pause=True),expected=201)
    baseline=info('semantics')['checkpoint_tso']; api('POST','/semantics/resume')
    if is_mysql:
        wait(lambda:info('semantics')['state']=='failed','CHAR snapshot conversion mismatch')
        state=info('semantics'); assert 'CHAR expression semantics mismatch' in str(state),state
        assert state['rows_copied']==0 and state['checkpoint_tso']==baseline,state
        assert sql(f'SELECT COUNT(*) FROM {table}',True)=='0'
        assert metadata('semantics','last_key','snapshots')=='NULL'
    else:
        caught('semantics'); compare(table,'id,HEX(s),HEX(g)')
    api('DELETE','/semantics')
    check('source Unicode outside the latin1 repertoire is preserved by compatible TiDB or rejected before MySQL snapshot data and progress commit')

    table=db+'.physical'
    sql(f'''CREATE TABLE {table}(n INT,s VARCHAR(30) COLLATE utf8mb4_bin,
      gj JSON AS(JSON_OBJECT('v',CAST(s AS CHAR(30) CHARACTER SET latin1),'n',CAST(1 AS DOUBLE))) VIRTUAL,
      KEY fx ((CAST(s AS CHAR(30) CHARACTER SET latin1)))) COLLATE utf8mb4_bin
      PARTITION BY RANGE(n)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE);
      INSERT INTO {table}(n,s) VALUES(1,'é'),(1,'é')''')
    api('POST',body=dict(changefeed_id='physical',table=table,replica_config=dict(force_replicate=True)),expected=201)
    caught('physical'); compare(table,'n,HEX(s),gj,JSON_TYPE(JSON_EXTRACT(gj,\'$.n\'))')
    bad_start=int(sql(f'''SET tidb_enable_1pc=OFF; SET tidb_enable_async_commit=OFF;
      BEGIN; UPDATE {table} SET n=11,s='中文' WHERE _tidb_rowid=(SELECT handle FROM(SELECT MIN(_tidb_rowid) handle FROM {table}) t);
      SELECT @@tidb_current_ts; COMMIT'''))
    if is_mysql:
        wait(lambda:info('physical')['state']=='failed','CHAR CDC conversion mismatch')
        state=info('physical'); assert 'CHAR expression semantics mismatch' in str(state),state
        assert sql(f'SELECT COUNT(*) FROM {table} WHERE n=1 AND s=\'é\'',True)=='2'
        assert sql(f'SELECT COUNT(*) FROM {table} WHERE n=11',True)=='0'
        assert state['checkpoint_tso']<bad_start,state
    else:
        caught('physical'); compare(table,'n,HEX(s),gj,JSON_TYPE(JSON_EXTRACT(gj,\'$.n\'))')
    api('DELETE','/physical')
    check('forced duplicate physical rows retain typed JSON and roll back a whole cross-partition 2PC on incompatible CHAR CDC results')
finally:
    cleanup()
