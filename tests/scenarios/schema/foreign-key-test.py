#!/usr/bin/env python3
"""Real SQL foreign-key definitions, source cascades and DDL commit recovery."""
from force_test import *

db='fk_'+run.name.replace('.','_').replace('-','_')
checks=[]
def check(message):
    checks.append(message)
    print('PASS: foreign keys '+message,flush=True)

def caught():
    barrier=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        state=info('fk');assert state['state']!='failed',state
        return state['snapshot_done'] and state['checkpoint_tso']>=barrier
    wait(ready,'foreign-key CDC barrier',attempts=1800)

def constraints(downstream):
    return sql(f"SELECT TABLE_NAME,CONSTRAINT_NAME,DELETE_RULE,UPDATE_RULE FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE CONSTRAINT_SCHEMA='{db}' ORDER BY TABLE_NAME,CONSTRAINT_NAME",downstream)

def failed(marker,expect_intent=True):
    wait(lambda:info('fk')['state']=='failed','foreign-key failure',attempts=1800)
    state=info('fk');assert marker in str(state),(state,run)
    if not expect_intent:
        assert sql(f"SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed='{key('fk')}'",True)=='0'
        return state['checkpoint_tso']
    pending=int(sql(f"SELECT ts FROM tidb_cdc.pending_ddl WHERE feed='{key('fk')}'",True))
    assert state['checkpoint_tso']==pending-1,state
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.schema_history WHERE feed='{key('fk')}' AND ts={pending}",True)=='0'
    return pending

receipt=dict(completed=False,checks=checks)
try:
    print('Foreign-key artifacts:',run,flush=True)
    sql(f'''CREATE DATABASE {db};
      CREATE TABLE {db}.z_parent(id INT PRIMARY KEY,n INT);
      CREATE TABLE {db}.a_child(id INT PRIMARY KEY,pid INT,n INT,INDEX(pid),
        CONSTRAINT fk_initial FOREIGN KEY(pid) REFERENCES {db}.z_parent(id) ON DELETE CASCADE ON UPDATE CASCADE);
      CREATE TABLE {db}.b_later(id INT PRIMARY KEY,pid INT,n INT,g INT AS(n+1) VIRTUAL,INDEX(pid));
      INSERT INTO {db}.z_parent VALUES(1,10),(2,20),(3,30);
      INSERT INTO {db}.a_child VALUES(1,1,10),(2,2,20),(3,3,30);
      INSERT INTO {db}.b_later(id,pid,n) VALUES(1,1,10)''')
    server=launch()
    api('POST',body=dict(changefeed_id='fk',filter=dict(rules=[db+'.*'])),expected=201)
    caught()
    assert constraints(False)==constraints(True)
    for table in ['a_child','b_later','z_parent']:
        compare(db+'.'+table,'id,n' if table=='z_parent' else 'id,pid,n,g' if table=='b_later' else 'id,pid,n')
    catalog=json.loads(sql(f"SELECT schema_json FROM tidb_cdc.checkpoints WHERE feed='{key('fk')}'",True))
    assert any(member['schema'].get('fk_info') for member in catalog['tables'])
    check('snapshot creates child-before-parent definitions and persists foreign keys in schema history')

    sql(f'''DELETE FROM {db}.z_parent WHERE id=2;
      UPDATE {db}.z_parent SET id=30 WHERE id=3;
      SET SESSION foreign_key_checks=0; DELETE FROM {db}.z_parent WHERE id=30''')
    caught()
    assert sql(f'SELECT id,pid FROM {db}.a_child ORDER BY id',True)=='1\t1\n3\t30'
    for table in ['a_child','b_later','z_parent']:
        compare(db+'.'+table,'id,n' if table=='z_parent' else 'id,pid,n,g' if table=='b_later' else 'id,pid,n')
    check('upstream cascades and deliberate orphan rows replicate without a second downstream cascade')

    api('POST','/fk/pause')
    sql(f'UPDATE {db}.b_later SET n=-1 WHERE id=1',True)
    sql(f'ALTER TABLE {db}.b_later ADD CONSTRAINT fk_later FOREIGN KEY(pid) REFERENCES {db}.z_parent(id) ON DELETE CASCADE ON UPDATE RESTRICT')
    api('POST','/fk/resume')
    add_ts=failed('DDL derived-value')
    assert constraints(False)==constraints(True)
    sql(f'UPDATE {db}.b_later SET n=10 WHERE id=1',True)
    stop(server,crash=True);server=launch();api('POST','/fk/resume');caught()
    assert info('fk')['checkpoint_tso']>=add_ts
    assert constraints(False)==constraints(True)
    check('ADD FOREIGN KEY implicit commit survives failure and restart without a duplicate-constraint error')

    api('POST','/fk/pause')
    sql(f'UPDATE {db}.b_later SET n=-2 WHERE id=1',True)
    sql(f'ALTER TABLE {db}.b_later DROP FOREIGN KEY fk_later')
    api('POST','/fk/resume')
    drop_ts=failed('DDL derived-value')
    assert constraints(False)==constraints(True)
    sql(f'UPDATE {db}.b_later SET n=10 WHERE id=1',True)
    stop(server,crash=True);server=launch();api('POST','/fk/resume');caught()
    assert info('fk')['checkpoint_tso']>=drop_ts
    assert constraints(False)==constraints(True)
    check('DROP FOREIGN KEY implicit commit survives failure and restart while retaining the original barrier')

    api('POST','/fk/pause')
    sql(f'''SET SESSION foreign_key_checks=0; ALTER TABLE {db}.a_child DROP FOREIGN KEY fk_initial;
      ALTER TABLE {db}.a_child ADD CONSTRAINT fk_initial FOREIGN KEY(pid) REFERENCES {db}.z_parent(id) ON DELETE RESTRICT ON UPDATE CASCADE''',True)
    sql(f"ALTER TABLE {db}.a_child COMMENT='foreign-key drift check'")
    api('POST','/fk/resume');failed('foreign-key definition mismatch',expect_intent=False)
    assert sql(f"SELECT TABLE_COMMENT FROM information_schema.tables WHERE TABLE_SCHEMA='{db}' AND TABLE_NAME='a_child'",True)==''
    sql(f'''SET SESSION foreign_key_checks=0; ALTER TABLE {db}.a_child DROP FOREIGN KEY fk_initial;
      ALTER TABLE {db}.a_child ADD CONSTRAINT fk_initial FOREIGN KEY(pid) REFERENCES {db}.z_parent(id) ON DELETE CASCADE ON UPDATE CASCADE''',True)
    stop(server,crash=True);server=launch();api('POST','/fk/resume');caught()
    assert constraints(False)==constraints(True)
    compare(db+'.a_child','id,pid,n')
    check('a wrong downstream referential action blocks checkpoint advancement and recovers after repair')
    receipt['completed']=True
except BaseException as error:
    receipt['error']=str(error)
    raise
finally:
    cleanup()
    receipt['owned_processes_stopped']=all(proc.poll() is not None for proc,_ in servers)
    receipt['process_exit_codes']=[proc.returncode for proc,_ in servers]
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
