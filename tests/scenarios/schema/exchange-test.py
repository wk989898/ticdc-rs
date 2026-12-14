#!/usr/bin/env python3
"""Real two-table EXCHANGE barriers, physical identity recovery and data proofs."""
from force_test import *
base.pop('SINK_URI',None);base.pop('FORCE_REPLICATE',None)
old_checksum=sql('SELECT @@global.tidb_enable_row_level_checksum')
restore_checksum='ON' if old_checksum in ['1','ON'] else 'OFF'
db='exchange_'+run.name.replace('.','_').replace('-','_')
def check(text):print(f'PASS: {label} EXCHANGE {text}',flush=True)
def caught(id):
    barrier=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def done():
        state=info(id);assert state['state']!='failed',state
        return state['snapshot_done'] and state['checkpoint_tso']>=barrier
    wait(done,id+' exchange barrier',attempts=1800)
def failed(id,text):
    wait(lambda:info(id)['state']=='failed',id+' exchange failure',attempts=1800)
    state=info(id);assert text in str(state),state
    pending=int(metadata(id,field='ts',table='pending_ddl'));assert state['checkpoint_tso']==pending-1,state
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.schema_history WHERE feed='{key(id)}' AND ts={pending}",True)=='0'
    return pending
def create(prefix='a',partition='RANGE(id)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE)',columns='id INT PRIMARY KEY,n INT,s VARCHAR(30)'):
    pt,nt=db+'.'+prefix+'_pt',db+'.'+prefix+'_nt'
    sql(f'CREATE TABLE {pt}({columns}) COLLATE utf8mb4_bin PARTITION BY {partition}; CREATE TABLE {nt} LIKE {pt}; ALTER TABLE {nt} REMOVE PARTITIONING')
    return pt,nt
try:
    print(f'EXCHANGE SQL artifacts: {run}',flush=True)
    sql(f'SET GLOBAL tidb_enable_row_level_checksum=ON; CREATE DATABASE {db}')
    pt,nt=create();sql(f"INSERT INTO {pt} VALUES(1,1,'part'),(20,20,'remain'); INSERT INTO {nt} VALUES(2,2,'normal')")
    server=launch();api('POST',body=dict(changefeed_id='pair',filter=dict(rules=[pt,nt]),replica_config=dict(integrity=dict(integrity_check_level='correctness',corruption_handle_level='error'))),expected=201);caught('pair')
    sql(f'ALTER TABLE {pt} EXCHANGE PARTITION p0 WITH TABLE {nt}');caught('pair');compare(pt,'id,n,HEX(s)');compare(nt,'id,n,HEX(s)')
    check('one DDL changes both source physical identities and preserves untouched partitions without synthetic DML')
    sql(f"UPDATE {pt} SET n=3 WHERE id=2; UPDATE {nt} SET n=4 WHERE id=1; INSERT INTO {pt} VALUES(3,5,'new'); ALTER TABLE {pt} EXCHANGE PARTITION p0 WITH TABLE {nt}; DELETE FROM {pt} WHERE id=1; UPDATE {nt} SET n=6 WHERE id=3")
    caught('pair');compare(pt,'id,n,HEX(s)');compare(nt,'id,n,HEX(s)')
    check('CRC2-checked consecutive exchanges and subsequent inserts, updates and deletes follow the new physical subscriptions')
    api('DELETE','/pair');sql('SET GLOBAL tidb_enable_row_level_checksum='+restore_checksum)

    pt,nt=create('empty')
    api('POST',body=dict(changefeed_id='empty',filter=dict(rules=[pt,nt])),expected=201);caught('empty')
    def physical():
        if is_mysql:
            return tuple(sql(f"SELECT TABLE_ID FROM information_schema.innodb_tables WHERE NAME='{db}/{name}'",True) for name in ['empty_nt','empty_pt#p#p0'])
        return (sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='empty_nt'",True),sql(f"SELECT TIDB_PARTITION_ID FROM information_schema.partitions WHERE table_schema='{db}' AND table_name='empty_pt' AND partition_name='p0'",True))
    old=physical();sql(f'ALTER TABLE {pt} EXCHANGE PARTITION p0 WITH TABLE {nt}');caught('empty');assert physical()==old[::-1]
    assert info('empty')['rows_copied']==0;api('DELETE','/empty')
    check('empty tables still execute a physical exchange and complete both zero-row proofs')

    pt,nt=create('drift');sql(f"INSERT INTO {pt} VALUES(1,1,'part'); INSERT INTO {nt} VALUES(2,2,'normal')")
    api('POST',body=dict(changefeed_id='drift',filter=dict(rules=[pt,nt])),expected=201);caught('drift');api('POST','/drift/pause')
    sql(f"UPDATE {pt} SET s='drift'",True);sql(f'ALTER TABLE {pt} EXCHANGE PARTITION p0 WITH TABLE {nt}');api('POST','/drift/resume');ts=failed('drift','DDL derived-value')
    assert sql(f'SELECT id,s FROM {nt}',True)=='1\tdrift'
    assert sql(f"SELECT ts FROM tidb_cdc.exchange_intents WHERE feed='{key('drift')}'",True)==str(ts)
    check('ordinary row corruption is detected after implicit commit and retains the physical identity witness plus the original checkpoint')
    stop(server,crash=True)
    backup=db+'.drift_backup'
    sql(f'RENAME TABLE {nt} TO {backup}; CREATE TABLE {nt} LIKE {backup}; INSERT INTO {nt} SELECT * FROM {backup}',True)
    server=launch();api('POST','/drift/resume');assert failed('drift','neither the durable pre-state nor post-state')==ts
    assert sql(f'SELECT id FROM {pt}',True)=='2'
    check('an unexpected replacement physical table fails before another exchange and keeps the original checkpoint and witness')
    sql(f"DROP TABLE {nt}; RENAME TABLE {backup} TO {nt}; UPDATE {nt} SET s='part'",True)
    api('POST','/drift/resume');caught('drift')
    compare(pt,'id,n,HEX(s)');compare(nt,'id,n,HEX(s)');assert sql(f"SELECT COUNT(*) FROM tidb_cdc.exchange_intents WHERE feed='{key('drift')}'",True)=='0'
    api('DELETE','/drift');check('restart recognizes the committed physical swap and verifies repaired data without exchanging a second time')

    if is_mysql:
        pt,nt=create('crash');sql(f"INSERT INTO {pt} VALUES(1,1,'part'); INSERT INTO {nt} VALUES(2,2,'normal')")
        api('POST',body=dict(changefeed_id='crash',filter=dict(rules=[pt,nt])),expected=201);caught('crash')
        conn,reader=read_lock(pt);sql(f'ALTER TABLE {pt} EXCHANGE PARTITION p0 WITH TABLE {nt}')
        wait(lambda:sql(f"SELECT COUNT(*) FROM tidb_cdc.exchange_intents WHERE feed='{key('crash')}'",True)=='1','durable exchange identity')
        ts=int(metadata('crash',field='ts',table='pending_ddl'))
        log=open(run/'checkpoint-lock.log','w+');env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo')
        locker=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',f"SELECT CONNECTION_ID(); BEGIN; SELECT ts FROM tidb_cdc.checkpoints WHERE feed='{key('crash')}' FOR UPDATE; SELECT SLEEP(120); ROLLBACK"],env=env,stdout=log,stderr=log);locks.append((locker,log))
        def locked():
            log.seek(0);line=log.readline().strip()
            return line.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={line} AND INFO='SELECT SLEEP(120)'",True)=='1'
        wait(locked,'checkpoint lock');log.seek(0);cp_conn=int(log.readline());lock_connections.append(cp_conn)
        unlock(conn,reader)
        wait(lambda:sql(f'SELECT id FROM {nt}',True)=='1','exchange committed with checkpoint blocked')
        assert int(metadata('crash'))==ts-1
        stop(server,crash=True);unlock(cp_conn,locker);server=launch();caught('crash')
        compare(pt,'id,n,HEX(s)');compare(nt,'id,n,HEX(s)');api('DELETE','/crash')
        check('kill -9 in the committed-EXCHANGE/before-checkpoint window resumes from physical identities without swapping twice')

    # Cross-database identifiers exercise the server-observed filename encoding.
    other=db+'_OTHER_É';sql(f'CREATE DATABASE {other}')
    pt=db+'.`分区-É!`';nt=other+'.`普通-É@`'
    sql(f"CREATE TABLE {pt}(id INT PRIMARY KEY,n INT,s VARCHAR(30)) COLLATE utf8mb4_bin PARTITION BY RANGE(id)(PARTITION `分-É` VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE); CREATE TABLE {nt} LIKE {pt}; ALTER TABLE {nt} REMOVE PARTITIONING; INSERT INTO {pt} VALUES(1,1,'left'); INSERT INTO {nt} VALUES(2,2,'right')")
    api('POST',body=dict(changefeed_id='unicode',filter=dict(rules=[db+'.*',other+'.*','!'+db+'.a_*','!'+db+'.drift_*','!'+db+'.crash_*','!'+db+'.empty_*'])),expected=201);caught('unicode')
    sql(f'ALTER TABLE {pt} EXCHANGE PARTITION `分-É` WITH TABLE {nt}');caught('unicode');compare(pt,'id,n,HEX(s)');compare(nt,'id,n,HEX(s)');api('DELETE','/unicode')
    check('cross-database quoted Unicode and escaped filename characters resolve the actual InnoDB/TiDB identities')

    pt,nt=create('duplicates',columns='id INT,n INT,s VARCHAR(30),g VARCHAR(30) AS(CONCAT(s,n)) VIRTUAL')
    sql(f"INSERT INTO {pt}(id,n,s) VALUES(1,1,'é'),(1,1,'é'),(20,NULL,NULL); INSERT INTO {nt}(id,n,s) VALUES(2,2,'é'),(2,2,'é')")
    api('POST',body=dict(changefeed_id='duplicates',filter=dict(rules=[pt,nt]),replica_config=dict(force_replicate=True)),expected=201);caught('duplicates')
    sql(f'ALTER TABLE {pt} EXCHANGE PARTITION p0 WITH TABLE {nt}');caught('duplicates');compare(pt,'id,n,HEX(s),HEX(g)');compare(nt,'id,n,HEX(s),HEX(g)');api('DELETE','/duplicates')
    check('forced keyless tables preserve duplicate multiplicities, generated values and NULLs across the shared barrier')

    for selected in ['pt','nt']:
        pt,nt=create('only_'+selected);sql(f'INSERT INTO {pt} VALUES(1,1,NULL); INSERT INTO {nt} VALUES(2,2,NULL)')
        table=pt if selected=='pt' else nt
        api('POST',body=dict(changefeed_id='only-'+selected,filter=dict(rules=[table])),expected=201);caught('only-'+selected)
        before=sql(f'SELECT id FROM {table}',True);sql(f'ALTER TABLE {pt} EXCHANGE PARTITION p0 WITH TABLE {nt}');failed('only-'+selected,'requires both participating tables')
        assert sql(f'SELECT id FROM {table}',True)==before;api('DELETE','/only-'+selected)
        check('selecting only the '+selected+' side fails before target exchange and never acknowledges an incomplete operation')

    for name,definition,values in [
        ('hash','HASH(id) PARTITIONS 2',(2,4,1)),
        ('list','LIST(id)(PARTITION p0 VALUES IN(1,2),PARTITION p1 VALUES IN(10,20))',(1,2,20)),
        ('range_columns','RANGE COLUMNS(id)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE)',(1,2,20))]:
        pt,nt=create(name,partition=definition);a,b,c=values
        sql(f'INSERT INTO {pt} VALUES({a},1,NULL),({c},3,NULL); INSERT INTO {nt} VALUES({b},2,NULL)')
        api('POST',body=dict(changefeed_id=name,filter=dict(rules=[pt,nt])),expected=201);caught(name)
        sql(f'ALTER TABLE {pt} EXCHANGE PARTITION p0 WITH TABLE {nt}');caught(name);compare(pt,'id,n,s');compare(nt,'id,n,s');api('DELETE','/'+name)
        check(name+' partition exchange preserves exact rows and leaves other partitions unchanged')
    pt,nt=create('without',columns="id INT PRIMARY KEY,n INT,s VARCHAR(30),j JSON,g JSON AS(JSON_OBJECT('v',j)) VIRTUAL")
    sql(f"INSERT INTO {pt}(id,n,s,j) VALUES(1,1,'part',JSON_OBJECT('x',CAST('1.0' AS JSON))); INSERT INTO {nt}(id,n,s,j) VALUES "+','.join(f"({i},2,'outside',JSON_OBJECT('x',CAST(7 AS UNSIGNED)))" for i in range(20,620)))
    api('POST',body=dict(changefeed_id='without',filter=dict(rules=[pt,nt])),expected=201);caught('without')
    sql(f'ALTER TABLE {pt} EXCHANGE PARTITION p0 WITH TABLE {nt} WITHOUT VALIDATION');caught('without');compare(pt,"id,n,s,j,g,JSON_TYPE(JSON_EXTRACT(g,'$.v.x'))");compare(nt,'id,n,s,j,g');api('DELETE','/without')
    check('WITHOUT VALIDATION verifies 600 rows outside partition bounds across bounded pages, including typed JSON and generated values')

    pt,nt=create('key',partition='KEY(id) PARTITIONS 2');sql(f'INSERT INTO {pt} VALUES '+','.join(f'({i},{i},NULL)' for i in range(1,17)))
    api('POST',body=dict(changefeed_id='key',filter=dict(rules=[pt,nt])),expected=201);caught('key')
    sql(f'ALTER TABLE {pt} EXCHANGE PARTITION p0 WITH TABLE {nt} WITHOUT VALIDATION')
    if is_mysql:failed('key','different partition hash');assert sql(f'SELECT COUNT(*) FROM {nt}',True)=='0'
    else:caught('key');compare(pt,'id,n,s');compare(nt,'id,n,s')
    api('DELETE','/key');check('KEY WITHOUT VALIDATION follows TiDB physical routing and rejects incompatible MySQL hash before exchange')
finally:
    cleanup();sql('SET GLOBAL tidb_enable_row_level_checksum='+restore_checksum)
