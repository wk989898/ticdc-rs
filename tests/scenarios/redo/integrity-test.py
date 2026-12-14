#!/usr/bin/env python3
"""Real checksum versions, CDC corruption, transaction rollback and durable config."""
from integrity_test import *
base.pop('SINK_URI',None);base.pop('FORCE_REPLICATE',None)
db='integrity_'+run.name.replace('.','_').replace('-','_')
old_setting=sql('SELECT @@global.tidb_enable_row_level_checksum')
def check(text):print(f'PASS: {label} integrity {text}',flush=True)
try:
    print(f'Row integrity artifacts: {run}',flush=True)
    sql('SET GLOBAL tidb_enable_row_level_checksum=ON')
    sql(f"CREATE DATABASE {db}; CREATE TABLE {db}.a(id INT PRIMARY KEY,n INT,s VARCHAR(30)) COLLATE utf8mb4_bin; INSERT INTO {db}.a VALUES(1,1,'é-row')")
    proxy=Proxy();server=launch()
    api('POST',body=dict(changefeed_id='invalid',table=db+'.a',replica_config=dict(integrity=integrity('typo'))),expected=400)
    api('POST',body=dict(changefeed_id='invalid',table=db+'.a',replica_config=dict(integrity=integrity(handle='ignore'))),expected=400)
    api('POST',body=dict(changefeed_id='checked',table=db+'.a',replica_config=dict(integrity=integrity())),expected=201);caught('checked')
    sql(f"UPDATE {db}.a SET n=2 WHERE id=1");caught('checked');compare(db+'.a','id,n,HEX(s)')
    assert any(e['kind']=='request' and e['extra_op']==1 for e in proxy.events())
    check('valid v8.5.8 CDC verifies integer handles and requests exact old values while invalid integrity configuration is rejected')

    proxy.write(True,db+'.a');sql(f'UPDATE {db}.a SET n=3 WHERE id=1');state=failed('checked','current value')
    ts=proxy.mutations()[-1]['commit_ts'];old=state['checkpoint_tso'];assert old<ts
    assert sql(f'SELECT n FROM {db}.a',True)=='2'
    api('POST','/checked/resume');assert failed('checked','current value')['checkpoint_tso']==old
    check('a corrupted current checksum fails repeatably before SQL data or its source transaction checkpoint commits')
    proxy.write(False);api('POST','/checked/resume');caught('checked');compare(db+'.a','id,n,HEX(s)')
    check('reconnecting to unchanged source storage recaptures the valid transaction and resumes the retained checkpoint without skipping rows')

    proxy.write(True,db+'.a',field='old_value');sql(f'DELETE FROM {db}.a WHERE id=1');state=failed('checked','old value')
    assert state['checkpoint_tso']<proxy.mutations()[-1]['commit_ts'] and sql(f'SELECT n FROM {db}.a',True)=='3'
    proxy.write(False);api('POST','/checked/resume');caught('checked');assert sql(f'SELECT COUNT(*) FROM {db}.a',True)=='0'
    check('DELETE old-value corruption is checked even for an integer primary key and rolls back the deletion and progress')

    api('POST','/checked/pause');cli('update','checked','--corruption-handle-level','warn')
    stop(server,crash=True);server=launch();assert info('checked')['replica_config']['integrity']==integrity(handle='warn')
    proxy.write(True,db+'.a');api('POST','/checked/resume');sql(f"INSERT INTO {db}.a VALUES(2,4,'é-row')");caught('checked');compare(db+'.a','id,n,HEX(s)')
    assert any('integrity warning: row checksum mismatch' in Path(log.name).read_text() for _,log in servers if 'server-' in log.name)
    check('paused CLI integrity updates survive controller kill/restart and warn mode logs corruption while delivering the unchanged logical row')

    api('POST','/checked/pause');cli('update','checked','--integrity-check-level','none','--corruption-handle-level','error')
    api('POST','/checked/resume');sql(f'UPDATE {db}.a SET n=5 WHERE id=2');caught('checked');compare(db+'.a','id,n,HEX(s)')
    assert info('checked')['replica_config']['integrity']==integrity('none')
    assert any(e['kind']=='request' and e['extra_op']==0 for e in proxy.events())
    check('none mode remains backward compatible and does not force old-value subscriptions or checksum enforcement')

    api('POST','/checked/pause');cli('update','checked','--integrity-check-level','correctness')
    proxy.write(True,db+'.a',mode='v1');api('POST','/checked/resume');sql(f'UPDATE {db}.a SET n=6 WHERE id=2');caught('checked');compare(db+'.a','id,n,HEX(s)')
    check('native version-one physical-key checksums verify through the same real CDC path')
    proxy.write(True,db+'.a',mode='v0',crc=legacy(2,7,'é-row'));sql(f'UPDATE {db}.a SET n=7 WHERE id=2');caught('checked')
    proxy.write(True,db+'.a',mode='v0',crc=0,extra=legacy(2,8,'é-row'));sql(f'UPDATE {db}.a SET n=8 WHERE id=2');caught('checked');compare(db+'.a','id,n,HEX(s)')
    check('legacy version-zero column checksums and their extra public-schema checksum verify through real CDC')
    proxy.write(True,db+'.a',field='old_value',mode='v0',crc=0);sql(f'UPDATE {db}.a SET n=9 WHERE id=2');caught('checked')
    proxy.write(True,db+'.a',mode='v0',crc=0);sql(f'UPDATE {db}.a SET n=10 WHERE id=2');failed('checked','current value')
    assert sql(f'SELECT n FROM {db}.a',True)=='9'
    proxy.write(False);api('POST','/checked/resume');caught('checked')
    check('legacy old-value mismatches keep the upstream DDL compatibility exception while current-value mismatches still stop before commit')

    sql(f'ALTER TABLE {db}.a MODIFY COLUMN n INT FIRST');caught('checked')
    proxy.write(True,db+'.a',mode='v0',crc=legacy(2,11,'é-row'));sql(f'UPDATE {db}.a SET n=11');caught('checked');compare(db+'.a','id,n,HEX(s)')
    proxy.write(False);api('DELETE','/checked')
    check('legacy checksums follow stable column IDs after position DDL, independently of the upstream mounter schema-order limitation')

    sql(f'''CREATE TABLE {db}.m1(id INT PRIMARY KEY,n INT); CREATE TABLE {db}.m2(n INT,s VARCHAR(30));
      INSERT INTO {db}.m1 VALUES(1,1); INSERT INTO {db}.m2 VALUES(1,'é');
      CREATE TABLE {db}.healthy(id INT PRIMARY KEY,n INT); INSERT INTO {db}.healthy VALUES(1,1)''')
    api('POST',body=dict(changefeed_id='multi',filter=dict(rules=[db+'.m1',db+'.m2']),replica_config=dict(force_replicate=True,integrity=integrity())),expected=201);caught('multi')
    api('POST',body=dict(changefeed_id='healthy',table=db+'.healthy'),expected=201);caught('healthy')
    proxy.write(True,db+'.m2');sql(f'SET tidb_enable_1pc=OFF; SET tidb_enable_async_commit=OFF; BEGIN; UPDATE {db}.m1 SET n=2; UPDATE {db}.m2 SET n=2; COMMIT')
    state=failed('multi','current value');ts=proxy.mutations()[-1]['commit_ts'];assert state['checkpoint_tso']<ts
    assert sql(f'SELECT n FROM {db}.m1',True)==sql(f'SELECT n FROM {db}.m2',True)=='1'
    sql(f'UPDATE {db}.healthy SET n=2');caught('healthy');compare(db+'.healthy','id,n')
    proxy.write(False);api('POST','/multi/resume');caught('multi');compare(db+'.m1','id,n');compare(db+'.m2','n,HEX(s)')
    check('a corrupt keyless member rolls back an entire cross-table transaction and shared checkpoint while an independent feed continues')

    sql('SET GLOBAL tidb_enable_row_level_checksum=OFF');sql(f'UPDATE {db}.m1 SET n=3');caught('multi');compare(db+'.m1','id,n')
    check('correctness mode accepts rows without an upstream checksum and preserves compatibility with mixed checksum history')
    events=proxy.verify();(run/'corruption-summary.json').write_text(json.dumps(dict(events=len(events),fields=sorted({e['field'] for e in events}),modes=sorted({e['mode'] for e in events}),source_storage_unchanged=True),indent=2)+'\n')
finally:
    cleanup()
    sql('SET GLOBAL tidb_enable_row_level_checksum='+('ON' if old_setting in ['1','ON'] else 'OFF'))
