#!/usr/bin/env python3
"""Multi-table snapshots and direct-TiKV data/DDL discovery on real clusters."""
from control_test import *

prefix='mysql_catalog' if is_mysql else 'catalog'
db=os.environ.get('CATALOG_TEST_DB',prefix)
other=db+'_renamed'
feed='all'

def check(description):
    print(f'PASS: {label} multi-table {description}',flush=True)

def caught_up():
    barrier=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def reached():
        state=info(feed)
        assert state['state']!='failed',state
        return state['snapshot_done'] and state['checkpoint_tso']>=barrier
    wait(reached,'catalog shared checkpoint')

def same(table,cols='id,n'):
    caught_up()
    query=f'SELECT {cols} FROM {table} ORDER BY id'
    assert sql(query)==sql(query,True),(query,sql(query),sql(query,True),run)

def exists_table(table):
    schema,name=table.split('.')
    return sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{schema}' AND table_name='{name}'",True)=='1'

def root_meta(field='ts',table='checkpoints'):
    return sql(f"SELECT {field} FROM tidb_cdc.{table} WHERE feed='{key(feed)}'",True)

def row_lock(table):
    log=open(run/f'row-lock-{len(locks)}.log','w+')
    env=os.environ.copy();env['MYSQL_PWD']='ticdc-rs-demo' if is_mysql else ''
    proc=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}',
        '-uroot','-NB','-e',f'SELECT CONNECTION_ID(); BEGIN; SELECT id FROM {table} WHERE id=1 FOR UPDATE; SELECT SLEEP(120); ROLLBACK'],env=env,stdout=log,stderr=log)
    locks.append((proc,log))
    def locked():
        log.seek(0);first=log.readline().strip()
        return first.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={first} AND INFO='SELECT SLEEP(120)'",True)=='1'
    wait(locked,'target row lock')
    log.seek(0);connection=int(log.readline());lock_connections.append(connection)
    return connection,proc

try:
    seed=','.join(f'({i},{i})' for i in range(1,513))
    sql(f'CREATE DATABASE {db}; CREATE DATABASE {other}; '
        f'CREATE TABLE {db}.a(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {db}.a VALUES{seed}; '
        f'CREATE TABLE {db}.b(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {db}.b VALUES(1,10),(2,20); '
        f'CREATE TABLE {db}.skip_bad(id INT PRIMARY KEY,v VECTOR(3)); '
        f'CREATE TABLE {db}.skip_keep(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {db}.skip_keep VALUES(1,1); '
        f'CREATE TABLE {db}.virtual_key(n INT,g INT AS(n*2) VIRTUAL NOT NULL,UNIQUE KEY identity_key(g)); INSERT INTO {db}.virtual_key(n) VALUES(1),(2)')
    server=launch()
    spec={'rules':[f'{db}.*',f'{other}.*',f'!{db}.skip*',f'{db}.skip_keep']}
    api('POST',body={'changefeed_id':feed,'filter':spec,'snapshot_batch_size':1,'pause':True},expected=201)
    initial=info(feed);ts=initial['checkpoint_tso']
    assert initial['state']=='stopped' and len(initial['tables'])==4 and initial['rows_copied']==0
    assert {t['table'] for t in api('GET',f'/{feed}/tables')['items']}=={f'{db}.{n}' for n in ['a','b','skip_keep','virtual_key']}
    keys=sql(f"SELECT ts FROM tidb_cdc.snapshots WHERE LEFT(feed,{len(key(feed)+'/table/')})='{key(feed)}/table/'",True).splitlines()
    assert len(keys)==4 and set(keys)=={str(ts)}
    check('plans all eligible tables at one durable TSO and honors ordered include/exclude rules')
    api('POST',body={'changefeed_id':'invalid','table':f'{db}.a','filter':spec},expected=400)
    api('POST',body={'changefeed_id':'invalid','filter':{'rules':['broken']}},expected=400)
    check('rejects conflicting selectors and invalid rules')

    sql(f'UPDATE {db}.a SET n=n+100; ALTER TABLE {db}.a ADD extra INT DEFAULT 3; RENAME TABLE {db}.b TO {other}.b')
    api('POST',f'/{feed}/resume',{})
    def partial():
        status=info(feed);assert status['state']!='failed',status
        return 0<status['rows_copied']<100 and not status['snapshot_done']
    wait(partial,'partial multi-table snapshot')
    api('POST',f'/{feed}/pause')
    partial=info(feed)
    copied=sum(int(sql(f"SELECT COUNT(*) FROM {t['table']}",True)) for t in partial['tables'] if exists_table(t['table']))
    assert copied==partial['rows_copied'] and partial['checkpoint_tso']==ts
    sql(f'CREATE TABLE {db}.ephemeral(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {db}.ephemeral VALUES(1,1); '
        f'UPDATE {db}.ephemeral SET n=2; DROP TABLE {db}.ephemeral; UPDATE {db}.a SET n=n+1 WHERE id=1')
    stop(server,crash=True);server=launch()
    assert info(feed)['state']=='stopped' and info(feed)['rows_copied']==copied
    api('POST',f'/{feed}/resume',{})
    same(f'{db}.a','id,n,extra');same(f'{other}.b');same(f'{db}.skip_keep')
    assert info(feed)['rows_copied']==517
    assert not exists_table(f'{db}.skip_bad') and not exists_table(f'{db}.ephemeral')
    assert any(t['table']==f'{db}.ephemeral' and not t['present'] for t in info(feed)['tables'])
    check('resumes a partial multi-table snapshot at its original TSO through offline DML/DDL, rename and a fully ephemeral table lifecycle')
    before=info(feed)['checkpoint_tso'];rows=sql(f'SELECT id,n,extra FROM {db}.a ORDER BY id',True)
    api('POST',body={'changefeed_id':'overlap','table':f'{db}.a','snapshot':False,'pause':True},expected=201)
    api('DELETE','/overlap')
    assert info(feed)['checkpoint_tso']>=before and info(feed)['state']=='normal'
    assert sql(f'SELECT id,n,extra FROM {db}.a ORDER BY id',True)==rows
    check('creates and removes a preloaded overlapping feed without deleting catalog data or the surviving feed membership')

    # Lock table B after A sorts first in the target transaction. A write to A
    # cannot become visible or acknowledge the feed while B is still blocked.
    connection,locked=row_lock(f'{other}.b')
    old_a=sql(f'SELECT n FROM {db}.a WHERE id=1',True);old_b=sql(f'SELECT n FROM {other}.b WHERE id=1',True)
    old_cp=info(feed)['checkpoint_tso']
    source_txn=json.loads(sql(f'SET tidb_enable_1pc=OFF; SET tidb_enable_async_commit=OFF; BEGIN; UPDATE {db}.a SET n=9001 WHERE id=1; UPDATE {other}.b SET n=9002 WHERE id=1; COMMIT; SELECT @@tidb_last_txn_info'))
    wait(lambda:sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE INSTR(INFO,'UPDATE `{other}`.`b`')>0 AND ID!=CONNECTION_ID()",True)!='0','CDC write blocked on table B')
    assert sql(f'SELECT n FROM {db}.a WHERE id=1',True)==old_a
    assert sql(f'SELECT n FROM {other}.b WHERE id=1',True)==old_b
    assert old_cp<=info(feed)['checkpoint_tso']<source_txn['commit_ts']
    unlock(connection,locked)
    same(f'{db}.a','id,n,extra');same(f'{other}.b')
    check('commits cross-table 2PC rows and the shared checkpoint atomically under a target row lock')
    sql(f'BEGIN; UPDATE {db}.virtual_key SET n=3 WHERE n=1; UPDATE {db}.virtual_key SET n=1 WHERE n=2; UPDATE {db}.virtual_key SET n=2 WHERE n=3; UPDATE {other}.b SET n=n+1; COMMIT; DELETE FROM {db}.virtual_key WHERE n=1')
    caught_up()
    q=f'SELECT n,g FROM {db}.virtual_key ORDER BY g';assert sql(q)==sql(q,True)
    check('uses exact virtual-key preimages within the shared transaction and frontier')

    switched=f'{db}.pk_switch'
    sql(f"CREATE TABLE {switched}(id INT PRIMARY KEY NONCLUSTERED,route VARCHAR(20) NOT NULL UNIQUE,n INT);INSERT INTO {switched} VALUES(1,'first',10),(2,'second',20)")
    same(switched,'id,HEX(route),n')
    sql(f"DROP INDEX `PRIMARY` ON {switched};UPDATE {switched} SET route='moved',n=11 WHERE id=1;DELETE FROM {switched} WHERE id=2;INSERT INTO {switched} VALUES(3,'third',30)")
    same(switched,'id,HEX(route),n')
    check('DROP PRIMARY KEY switches to the remaining non-null unique key for identity changes, deletes and subsequent inserts')

    sql(f'CREATE TABLE {db}.ephemeral(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {db}.ephemeral VALUES(1,100); '
        f'CREATE TABLE {db}.p(id INT PRIMARY KEY CLUSTERED,n INT) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(100),PARTITION p1 VALUES LESS THAN(MAXVALUE)); INSERT INTO {db}.p VALUES(1,1),(101,2)')
    same(f'{db}.ephemeral');same(f'{db}.p')
    sql(f'SPLIT TABLE {db}.a BY (0),(100); UPDATE {db}.p SET id=102,n=5 WHERE id=1; ALTER TABLE {db}.p TRUNCATE PARTITION p1; INSERT INTO {db}.p VALUES(150,15); UPDATE {db}.a SET n=n+1 WHERE id=2')
    same(f'{db}.p');same(f'{db}.a','id,n,extra')
    sql(f'TRUNCATE TABLE {db}.ephemeral; INSERT INTO {db}.ephemeral VALUES(2,200); UPDATE {other}.b SET n=n+1 WHERE id=1')
    same(f'{db}.ephemeral');same(f'{other}.b')
    check('discovers new tables from DDL, recreates dropped IDs and resubscribes across Region, whole-table TRUNCATE and partition changes')

    # Same-shaped tables with different rows prove that replay cannot infer a
    # completed swap merely from the final schemas existing.
    sql(f'CREATE TABLE {other}.twin(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {other}.twin VALUES(7,777)')
    same(f'{other}.twin')
    sql(f'RENAME TABLE {other}.b TO {db}.swap_tmp,{other}.twin TO {other}.b,{db}.swap_tmp TO {other}.twin')
    same(f'{other}.b');same(f'{other}.twin')
    assert not exists_table(f'{db}.swap_tmp')
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.ddl_witnesses WHERE feed='{key(feed)}'",True)=='0'
    check('applies a cross-database cyclic multi-table RENAME once with a durable atomic witness')

    if is_mysql:
        # Hold the root checkpoint after a rename can acquire metadata locks.
        # Its witness proves the entire same-schema swap committed before kill.
        api('POST',f'/{feed}/pause')
        sql(f'RENAME TABLE {other}.b TO {db}.swap_tmp,{other}.twin TO {other}.b,{db}.swap_tmp TO {other}.twin')
        # A metadata read lock stalls the single atomic rename.
        connection,table_lock=read_lock(f'{other}.b')
        api('POST',f'/{feed}/resume',{})
        wait(lambda:bool(root_meta(table='pending_ddl')),'multi-table rename intent')
        pending=int(root_meta(table='pending_ddl'))
        checkpoint_log=open(run/'checkpoint-lock.log','w+')
        env=os.environ.copy();env['MYSQL_PWD']='ticdc-rs-demo'
        checkpoint_lock=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',f"SELECT CONNECTION_ID(); BEGIN; SELECT ts FROM tidb_cdc.checkpoints WHERE feed='{key(feed)}' FOR UPDATE; SELECT SLEEP(120); ROLLBACK"],env=env,stdout=checkpoint_log,stderr=checkpoint_log)
        locks.append((checkpoint_lock,checkpoint_log))
        def cp_locked():
            checkpoint_log.seek(0);first=checkpoint_log.readline().strip()
            return first.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={first} AND INFO='SELECT SLEEP(120)'",True)=='1'
        wait(cp_locked,'root checkpoint lock');checkpoint_log.seek(0);cp_connection=int(checkpoint_log.readline());lock_connections.append(cp_connection)
        unlock(connection,table_lock)
        witness=root_meta('new_name','ddl_witnesses')
        wait(lambda:exists_table(f'tidb_cdc.{witness}'),'committed RENAME witness')
        stop(server,crash=True)
        unlock(cp_connection,checkpoint_lock)
        assert int(root_meta())==pending-1
        server=launch()
        same(f'{other}.b');same(f'{other}.twin')
        assert not root_meta(table='pending_ddl') and not root_meta('new_name','ddl_witnesses')
        check('recovers a committed same-schema cyclic RENAME without swapping the data a second time')

    # Dropping a database scopes target DDL to this catalog's owned tables.
    sql(f'CREATE TABLE {other}.unowned(id INT PRIMARY KEY,n INT); INSERT INTO {other}.unowned VALUES(1,1)',True)
    sql(f'DROP DATABASE {other}')
    caught_up()
    assert exists_table(f'{other}.unowned') and not exists_table(f'{other}.b') and not exists_table(f'{other}.twin')
    sql(f'CREATE DATABASE {other}; CREATE TABLE {other}.b(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {other}.b VALUES(1,42)')
    same(f'{other}.b')
    check('handles database drop/recreation while preserving target tables outside the filter')

    sql(f'RENAME TABLE {db}.a TO {db}.skip_a; UPDATE {db}.skip_a SET n=12345 WHERE id=1')
    caught_up()
    assert not exists_table(f'{db}.a') and exists_table(f'{db}.skip_a')
    assert sql(f'SELECT n FROM {db}.skip_a WHERE id=1',True)!='12345'
    assert all(t['table']!=f'{db}.skip_a' for t in info(feed)['tables'])
    check('renames the target before stopping an included-to-excluded subscription and retains its last selected data')
    sql(f'RENAME TABLE {db}.skip_a TO {db}.incoming')
    wait(lambda:info(feed)['state']=='failed','rename from excluded namespace must fail')
    assert 'ErrSyncRenameTableFailed' in info(feed)['error']
    check('rejects excluded-to-included rename without inventing a missing baseline')

    latest=sql(f"SELECT schema_json FROM tidb_cdc.schema_history WHERE feed='{key(feed)}' ORDER BY ts DESC LIMIT 1",True)
    assert json.loads(latest)==json.loads(root_meta('schema_json'))
    root_key=key(feed);api('DELETE',f'/{feed}')
    for table in ['checkpoints','snapshots','pending_ddl','schema_history','table_owners','table_members','ddl_witnesses']:
        assert sql(f"SELECT COUNT(*) FROM tidb_cdc.{table} WHERE feed='{root_key}' OR LEFT(feed,{len(root_key+'/table/')})='{root_key}/table/'",True)=='0'
    assert exists_table(f'{db}.skip_a') and exists_table(f'{other}.b')
    check('removes root/member metadata, reservations and witnesses while retaining target tables')

    # An empty initial catalog still watches the DDL stream, including offline
    # create+drop that would be absent from a current table-list poll.
    empty=db+'_empty';sql(f'CREATE DATABASE {empty}')
    assert cli('create','empty','--filter',f'{empty}.*','--filter',f'!{empty}.skip*','--paused')['id']=='empty'
    assert info('empty')['tables']==[]
    sql(f'CREATE TABLE {empty}.t(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {empty}.t VALUES(1,1); ALTER TABLE {empty}.t ADD extra INT DEFAULT 5')
    cli('resume','empty');equal('empty',f'{empty}.t','id,n,extra')
    cli('remove','empty')
    check('starts from an empty catalog through CLI filters and discovers offline CREATE/ALTER')
    assert cli('create','preloaded','--filter',f'{other}.b','--snapshot','0')['id']=='preloaded'
    sql(f'UPDATE {other}.b SET n=n+10')
    equal('preloaded',f'{other}.b')
    assert info('preloaded')['rows_copied']==0
    cli('remove','preloaded')
    check('uses an explicit preloaded multi-table baseline without copying existing rows')
    case=db+'_case';sql(f'CREATE DATABASE {case}; CREATE TABLE {case}.CaseTable(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {case}.CaseTable VALUES(1,1)')
    rules=run/'rules.txt';rules.write_text(f'# table-filter input file\n{case.upper()}.CASE*\n')
    cli('create','case','--filter','@'+str(rules),'--case-sensitive','false')
    equal('case',f'{case}.CaseTable')
    assert info('case')['filter']['case_sensitive'] is False
    cli('remove','case')
    check('expands CLI filter files and applies case-insensitive rules to actual table metadata')
    stop(server)
    print(f'All {label} multi-table checks passed. Logs: {run}',flush=True)
finally:
    cleanup()
