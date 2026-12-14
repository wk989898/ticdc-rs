#!/usr/bin/env python3
"""Real-cluster checks for the persistent single-controller API."""
from control_test import *

try:
    a, b = f'test.{stem}_a', f'test.{stem}_b'
    renamed = f'test.{stem}_renamed'
    seed=','.join(f'({i},{i})' for i in range(3,515))
    sql(f'CREATE TABLE {a}(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {a} VALUES(1,10),(2,20),{seed}; '
        f'CREATE TABLE {b}(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {b} VALUES(1,100),(2,200)')
    server = launch()
    assert api('GET') == {'total': 0, 'items': []}
    api('GET', '/missing', expected=404)
    api('POST', body={'changefeed_id':'bad','table':a,'start_ts':(1 << 64)-1}, expected=400)
    assert api('GET') == {'total': 0, 'items': []}
    api('POST', body={'changefeed_id':'bad','table':a,'snapshot_batch_size':0}, expected=400)
    api('GET', '?keyspace=other', expected=400)
    passed('rejects future start timestamps before persistence, invalid batches, missing IDs and other keyspaces')

    api('POST', body={'changefeed_id':'alpha','table':a,'snapshot_batch_size':1,'pause':True}, expected=201)
    initial = info('alpha')
    assert initial['state'] == 'stopped' and initial['checkpoint_tso'] > 0 and initial['rows_copied'] == 0
    original_tso = initial['checkpoint_tso']
    assert cli('create','beta','--table',b)['id']=='beta'
    equal('beta', b, description='creates a paused baseline at its original TSO while a second CLI-created feed replicates')
    api('POST',body={'changefeed_id':'alpha','table':b},expected=409)
    api('POST',body={'changefeed_id':'duplicate','table':b,'snapshot':False,'pause':True},expected=201)
    api('DELETE','/duplicate')
    api('POST','/beta/resume',{},expected=409)
    api('POST','/alpha/resume',{'overwrite_checkpoint_ts':1},expected=400)
    assert api('GET')['total'] == 2 and len(cli('list'))==2
    assert cli('query','alpha')['checkpoint_tso']==original_tso
    passed('keeps task IDs unique, permits a preloaded shared table and rejects checkpoint skipping')

    launch(at=port+1,expect_success=False)
    passed('rejects a second controller using the same data directory')
    marker=f'/*ticdc-rs:{key("alpha")}*/ '
    processlist='processlist' if is_mysql else 'cluster_processlist'
    active=f"SELECT ID FROM information_schema.{processlist} WHERE LEFT(INFO,{len(marker)})='{marker}'"
    sleeper_log=open(run/'tagged-session.log','w+')
    sleeper_env=os.environ.copy(); sleeper_env['MYSQL_PWD']='ticdc-rs-demo' if is_mysql else ''
    sleeper=subprocess.Popen(['mysql','--comments','--protocol=tcp','-h127.0.0.1',f'-P{down_port}',
        '-uroot','-NB','-e',f'{marker}SELECT SLEEP(120)'],env=sleeper_env,stdout=sleeper_log,stderr=sleeper_log)
    locks.append((sleeper,sleeper_log))
    wait(lambda:bool(sql(active,True)),'tagged orphan-session probe')
    sleeper_id=int(sql(active,True)); lock_connections.append(sleeper_id)
    other_marker=marker.replace(':alpha*/',':Alpha*/')
    unrelated_log=open(run/'unrelated-session.log','w+')
    unrelated=subprocess.Popen(['mysql','--comments','--protocol=tcp','-h127.0.0.1',f'-P{down_port}',
        '-uroot','-NB','-e',f'{other_marker}SELECT SLEEP(120)'],env=sleeper_env,stdout=unrelated_log,stderr=unrelated_log)
    locks.append((unrelated,unrelated_log))
    other_active=f"SELECT ID FROM information_schema.{processlist} WHERE LEFT(CAST(INFO AS BINARY),{len(other_marker)})=CAST('{other_marker}' AS BINARY)"
    wait(lambda:bool(sql(other_active,True)),'unrelated session with case-distinct feed ID')
    unrelated_id=int(sql(other_active,True)); lock_connections.append(unrelated_id)
    # The positive probe must use the same binary matching as the controller.
    active=f"SELECT ID FROM information_schema.{processlist} WHERE LEFT(CAST(INFO AS BINARY),{len(marker)})=CAST('{marker}' AS BINARY)"
    stop(server,crash=True)
    sql(f'UPDATE {a} SET n=n+7; ALTER TABLE {a} ADD extra INT DEFAULT 3; RENAME TABLE {a} TO {renamed}; '
        f'UPDATE {b} SET n=n+11; INSERT INTO {b} VALUES(3,300)')
    server = launch()
    assert not sql(active,True)
    assert sleeper.wait(timeout=10) != 0
    lock_connections.remove(sleeper_id)
    assert sql(other_active,True)==str(unrelated_id) and unrelated.poll() is None
    sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {unrelated_id}',True)
    unrelated.wait(timeout=10);lock_connections.remove(unrelated_id)
    passed('finds and cancels only the prior worker tagged session before serving paused state')
    assert info('alpha')['state'] == 'stopped' and info('alpha')['checkpoint_tso'] == original_tso
    equal('beta',b,description='restores running tasks after kill -9 while preserving paused state and checkpoint')
    cli('resume','alpha')
    def partial_snapshot():
        progress=info('alpha')
        assert progress['state']!='failed',progress
        return 0 < progress['rows_copied'] < 500 and not progress['snapshot_done']
    wait(partial_snapshot,'partial snapshot before pause')
    cli('pause','alpha')
    partial=info('alpha')
    assert not partial['snapshot_done'] and partial['checkpoint_tso']==original_tso
    assert int(sql(f'SELECT COUNT(*) FROM {a}',True))==partial['rows_copied']
    assert metadata('alpha','rows_copied','snapshots')==str(partial['rows_copied'])
    api('POST','/alpha/resume',{})
    passed('pauses a partial snapshot at an atomic data/cursor boundary and resumes its original TSO')
    equal('alpha',renamed,'id,n,extra','resumes the original paused snapshot through offline DML, ADD COLUMN and RENAME')
    assert metadata('alpha','ts','snapshots') == str(original_tso)
    assert info('alpha')['current_table'] == renamed

    reserved=f'test.{stem}_reserved'
    api('POST',body={'changefeed_id':'gamma','table':reserved,'pause':True},expected=201)
    gamma_cp=info('gamma')['checkpoint_tso']
    sql(f'RENAME TABLE {renamed} TO {reserved}')
    renamed=reserved
    equal('alpha',renamed,'id,n,extra','delivers RENAME into a paused feed selection while keeping feed checkpoints independent')
    assert info('gamma')['state']=='stopped' and info('gamma')['checkpoint_tso']==gamma_cp
    api('DELETE','/gamma')
    assert info('alpha')['current_table']==renamed
    assert sql(f'SELECT COUNT(*) FROM {renamed}',True)==sql(f'SELECT COUNT(*) FROM {renamed}')

    api('POST','/beta/pause')
    beta_cp = info('beta')['checkpoint_tso']
    sql(f'ALTER TABLE {b} MODIFY n VARCHAR(30)',True)
    api('POST','/beta/resume',{})
    wait(lambda: info('beta')['state'] == 'failed','schema mismatch becomes a failed task')
    assert info('beta')['checkpoint_tso'] == beta_cp
    assert info('beta')['error']
    sql(f'UPDATE {renamed} SET n=n+1')
    equal('alpha',renamed,'id,n,extra','isolates one failed worker without stopping another task')
    stop(server,crash=True)
    server = launch()
    assert info('beta')['state'] == 'failed'
    sql(f'ALTER TABLE {b} MODIFY n INT',True)
    sql(f'UPDATE {b} SET n=n+1')
    api('POST','/beta/resume',{})
    equal('beta',b,description='persists failures across restart and resumes from the durable checkpoint after schema repair')

    # Distinct directories retain independent identities even when the public
    # changefeed IDs and the target table are identical.
    other = launch(directory=run/'other',at=port+1,cluster_id='independent')
    api('POST',body={'changefeed_id':'alpha','table':renamed,'snapshot':False},at=port+1,expected=201)
    point=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    wait(lambda:api('GET','/alpha',at=port+1)['checkpoint_tso']>=point,'independent controller preloaded baseline')
    assert api('GET','/alpha',at=port+1)['state']=='normal'
    api('DELETE','/alpha',at=port+1)
    stop(other)
    sql(f'UPDATE {renamed} SET n=n+1')
    equal('alpha',renamed,'id,n,extra','removes an independent controller with the same public feed ID and target table while the original keeps delivering')

    if is_mysql:
        connection,lock=read_lock(renamed)
        sql(f'ALTER TABLE {renamed} ADD d INT DEFAULT 9')
        wait(lambda: bool(metadata('alpha',table='pending_ddl')),'pending DDL blocked on metadata lock')
        pending=int(metadata('alpha',table='pending_ddl'))
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            pause_request=pool.submit(api,'POST','/alpha/pause')
            time.sleep(.5)
            assert not pause_request.done(), 'pause returned while DDL was still blocked'
            assert int(metadata('alpha')) == pending-1
            unlock(connection,lock)
            pause_request.result(timeout=30)
        assert int(metadata('alpha')) >= pending
        assert not metadata('alpha',table='pending_ddl')
        columns='id,n,extra,d'
        passed('waits for in-flight MySQL DDL and its checkpoint before acknowledging pause')
        api('POST','/alpha/resume',{})
        equal('alpha',renamed,columns)
        connection,lock=read_lock(renamed)
        sql(f'ALTER TABLE {renamed} ADD crash_col INT DEFAULT 17')
        wait(lambda: bool(metadata('alpha',table='pending_ddl')),'pending crash DDL')
        pending=int(metadata('alpha',table='pending_ddl'))
        marker=f'/*ticdc-rs:{key("alpha")}*/ '
        active=f"SELECT COUNT(*) FROM information_schema.processlist WHERE LEFT(INFO,{len(marker)})='{marker}'"
        wait(lambda: sql(active,True)=='1','tagged DDL is blocked')
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            request=abandoned_request(pool,'POST','/alpha/pause')
            stop(server,crash=True)
            disconnected(request)
        assert sql(active,True)=='1', 'probe must reproduce a DDL surviving the dead client'
        server=launch()
        assert sql(active,True)=='0'
        assert info('alpha')['state']=='stopped' and info('alpha')['checkpoint_tso']==pending-1
        assert metadata('alpha',table='pending_ddl')==str(pending)
        unlock(connection,lock)
        assert sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='test' AND table_name='{renamed.split('.')[1]}' AND column_name='crash_col'",True)=='0'
        api('POST','/alpha/resume',{})
        columns='id,n,extra,d,crash_col'
        equal('alpha',renamed,columns,'cancels a dead client metadata-lock DDL before restoring paused state, then replays its intent on resume')
        api('POST','/alpha/pause')

        # Removal is durable before it waits for a running DDL. Restart finishes
        # the removal, with the old SQL cancelled and no orphan target mutation.
        delta=f'test.{stem}_remove_crash'
        sql(f'CREATE TABLE {delta}(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {delta} VALUES(1,1)')
        api('POST',body={'changefeed_id':'delta','table':delta},expected=201)
        equal('delta',delta)
        delta_key=key('delta')
        connection,lock=read_lock(delta)
        sql(f'ALTER TABLE {delta} ADD abandoned INT DEFAULT 9')
        wait(lambda: bool(metadata('delta',table='pending_ddl')),'pending removal DDL')
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            request=abandoned_request(pool,'DELETE','/delta')
            stop(server,crash=True)
            disconnected(request)
        server=launch()
        api('GET','/delta',expected=404)
        unlock(connection,lock)
        assert sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='test' AND table_name='{delta.split('.')[1]}' AND column_name='abandoned'",True)=='0'
        for meta in ['checkpoints','snapshots','pending_ddl','schema_history','table_owners','table_members']:
            assert sql(f"SELECT COUNT(*) FROM tidb_cdc.{meta} WHERE feed='{delta_key}'",True)=='0'
        assert sql(f'SELECT id,n FROM {delta}',True)=='1\t1'
        passed('finishes an interrupted removal after kill -9 without leaving a live DDL or orphan metadata')

    else:
        api('POST','/alpha/pause')
        columns='id,n,extra'

    paused=info('alpha')['checkpoint_tso']
    sql(f'UPDATE {renamed} SET n=n+50; UPDATE {b} SET n=n+50')
    equal('beta',b,description='keeps an acknowledged paused task stable while another feed continues')
    assert info('alpha')['checkpoint_tso'] == paused
    before=sql(f'SELECT {columns} FROM {renamed} ORDER BY id',True)
    assert before != sql(f'SELECT {columns} FROM {renamed} ORDER BY id')
    stop(server)
    server=launch()
    assert info('alpha')['state']=='stopped' and info('alpha')['checkpoint_tso']==paused
    api('POST','/alpha/resume',{})
    equal('alpha',renamed,columns,'preserves paused state across graceful restart and catches up on resume')

    api('DELETE','/alpha')
    api('GET','/alpha',expected=404)
    for table in ['checkpoints','snapshots','pending_ddl','schema_history','table_owners','table_members']:
        assert sql(f"SELECT COUNT(*) FROM tidb_cdc.{table} WHERE feed='{key('alpha')}'",True) == '0'
    assert sql(f'SELECT {columns} FROM {renamed} ORDER BY id',True) == sql(f'SELECT {columns} FROM {renamed} ORDER BY id')
    passed('removes task progress, schema history, pending intent and name reservations while retaining replicated data')
    api('POST',body={'changefeed_id':'alpha','table':renamed,'snapshot':False},expected=201)
    sql(f'UPDATE {renamed} SET n=n+1')
    equal('alpha',renamed,columns,'reuses a removed ID with an explicit consistent preloaded baseline')
    for id in ['alpha','beta']:
        cli('remove',id)
    assert api('GET') == {'total':0,'items':[]}
    manifest=json.loads((run/'state/changefeeds.json').read_text())
    assert not manifest['feeds'] and 'ticdc-rs-demo' not in json.dumps(manifest)
    assert (run/'state/changefeeds.json').stat().st_mode & 0o077 == 0
    stop(server)
    print(f'All {label} control-plane checks passed. Logs: {run}',flush=True)
finally:
    cleanup()
