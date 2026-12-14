#!/usr/bin/env python3
"""Real TTL projection, recovered rows and implicit DDL commit recovery."""
from force_test import *
import hashlib,re

db='attrs_'+run.name.replace('.','_').replace('-','_')
current=db+'.a'
checks=[]
receipt=dict(completed=False,checks=checks,recovery_backend='TiDB' if not is_mysql else 'not exercised: MySQL has no TiDB FLASHBACK')
def check(text):
    checks.append(text);print(f'PASS: {label} DDL attributes {text}',flush=True)
def caught():
    ts=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        state=info('attrs');assert state['state']!='failed',(state,run)
        return state['snapshot_done'] and state['checkpoint_tso']>=ts
    wait(ready,'TTL/catalog frontier',attempts=1800)
def definition(target=False):
    return sql(f'SHOW CREATE TABLE {current}',target)
def ttl_matches():
    target=definition(True)
    if is_mysql:
        assert 'TTL_ENABLE' not in target and 'TTL_JOB_INTERVAL' not in target,target
    else:
        expected=re.findall(r'/\*T!\[ttl\](.*?)\*/',definition())
        actual=re.findall(r'/\*T!\[ttl\](.*?)\*/',target)
        normalize=lambda v:re.sub(r'\s+','',v).replace("'ON'","'OFF'")
        assert [normalize(v) for v in actual]==[normalize(v) for v in expected],(expected,actual,run)
    return target
def compare_rows():
    compare(current,'id,n,CAST(t AS CHAR),g')
def failed(marker,intent):
    wait(lambda:info('attrs')['state']=='failed','DDL attributes failure',attempts=1800)
    state=info('attrs');assert marker in str(state),(state,run)
    rows=sql(f"SELECT ts FROM tidb_cdc.pending_ddl WHERE feed='{key('attrs')}'",True)
    if intent:
        ts=int(rows);assert state['checkpoint_tso']==ts-1,state
        assert sql(f"SELECT COUNT(*) FROM tidb_cdc.schema_history WHERE feed='{key('attrs')}' AND ts={ts}",True)=='0'
        return ts
    assert not rows,(rows,state)
    return state['checkpoint_tso']

try:
    print('DDL attributes artifacts:',run,flush=True)
    sql(f'''CREATE DATABASE {db}; CREATE TABLE {current}(id INT PRIMARY KEY,n INT,t DATETIME,g INT AS(n+1) VIRTUAL)
      TTL=t + INTERVAL 1 DAY TTL_ENABLE='ON';
      INSERT INTO {current}(id,n,t) VALUES(1,10,'2035-01-01 00:00:00')''')
    server=launch()
    api('POST',body=dict(changefeed_id='attrs',filter=dict(rules=[db+'.*'])),expected=201)
    caught();compare_rows();ttl_matches()
    catalog=json.loads(sql(f"SELECT schema_json FROM tidb_cdc.checkpoints WHERE feed='{key('attrs')}'",True))
    assert any(t['schema'].get('ttl_info',{}).get('enable') for t in catalog['tables'])
    check('snapshot retains source TTL metadata while the SQL target projects disabled TTL or MySQL comments')

    sql(f"ALTER TABLE {current} ATTRIBUTES='merge_option=deny'; INSERT INTO {current}(id,n,t) VALUES(2,20,'2035-01-02')")
    caught();compare_rows();ttl_matches()
    check('native-discarded table attributes do not stop CDC or split its progress barrier')

    if not is_mysql:
        sql(f'DROP TABLE {current}');caught()
        assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name='a'",True)=='0'
        sql(f'RECOVER TABLE {current}');caught();compare_rows();ttl_matches()
        assert sql(f'SELECT COUNT(*) FROM {current}',True)=='2'
        check('RECOVER restores both old rows and the tracked physical table identity after DROP')
        api('POST','/attrs/pause')
        sql(f'UPDATE {current} SET n=-1 WHERE id=1',True)
        sql(f'DROP TABLE {current}; RECOVER TABLE {current}')
        api('POST','/attrs/resume');recover_ts=failed('DDL derived-value',True)
        assert sql(f'SELECT n FROM {current} WHERE id=1',True)=='-1'
        sql(f'UPDATE {current} SET n=10 WHERE id=1',True)
        stop(server,crash=True);server=launch();api('POST','/attrs/resume');caught();compare_rows();ttl_matches()
        assert info('attrs')['checkpoint_tso']>=recover_ts
        check('an already committed RECOVER survives row-audit failure and restart without recovering the table twice')
        sql(f'TRUNCATE TABLE {current}');caught()
        assert sql(f'SELECT COUNT(*) FROM {current}',True)=='0'
        sql(f'FLASHBACK TABLE {current} TO a_back');caught()
        current=db+'.a_back';compare_rows();ttl_matches()
        assert sql(f'SELECT COUNT(*) FROM {current}',True)=='2'
        sql(f'RENAME TABLE {current} TO {db}.a_final');current=db+'.a_final';caught();compare_rows()
        check('FLASHBACK after TRUNCATE discovers its destination and survives a subsequent RENAME with restored data')

    sql(f"ALTER TABLE {current} TTL=t + INTERVAL '2' DAY TTL_ENABLE='ON' TTL_JOB_INTERVAL='7h'")
    caught();ttl_matches();compare_rows()
    check('ALTER TTL uses the resulting interval and job settings and always leaves target execution disabled')

    if not is_mysql:
        api('POST','/attrs/pause')
        sql(f"ALTER TABLE {current} TTL_ENABLE='ON'",True)
        sql(f"ALTER TABLE {current} TTL_JOB_INTERVAL='8h'")
        api('POST','/attrs/resume');failed('TTL definition mismatch',False)
        sql(f"ALTER TABLE {current} TTL_ENABLE='OFF'",True)
        stop(server,crash=True);server=launch();api('POST','/attrs/resume');caught();ttl_matches()
        check('enabled target TTL is detected before acknowledging the next source DDL and recovers after repair')

    api('POST','/attrs/pause')
    sql(f'UPDATE {current} SET n=-1 WHERE id=1',True)
    sql(f"ALTER TABLE {current} TTL_JOB_INTERVAL='9h'")
    api('POST','/attrs/resume');pending=failed('DDL derived-value',True)
    ttl_matches()
    sql(f'UPDATE {current} SET n=10 WHERE id=1',True)
    stop(server,crash=True);server=launch();api('POST','/attrs/resume');caught();ttl_matches();compare_rows()
    assert info('attrs')['checkpoint_tso']>=pending
    check('TTL DDL implicit commit retains its intent through row-audit failure and restart')

    sql(f'ALTER TABLE {current} REMOVE TTL');caught();ttl_matches()
    sql(f'UPDATE {current} SET n=11 WHERE id=1');caught();compare_rows()
    assert 'TTL_ENABLE' not in definition(True)
    check('REMOVE TTL clears the target definition and subsequent DML continues from the original feed')
    receipt['completed']=True
except BaseException as error:
    receipt['error']=str(error)
    raise
finally:
    cleanup()
    receipt['owned_processes_stopped']=all(p.poll() is not None for p,_ in servers)
    receipt['process_exit_codes']=[p.returncode for p,_ in servers]
    with (root/'target/debug/ticdc-rs').open('rb') as binary:
        receipt['binary_sha256']=hashlib.file_digest(binary,'sha256').hexdigest()
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
