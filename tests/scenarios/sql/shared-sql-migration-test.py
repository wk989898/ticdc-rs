#!/usr/bin/env python3
"""Crash a real legacy-registry import behind a target row lock, then recover."""
import shared_sql_target as target
target.start()
from control_test import *
import hashlib

binary=Path(os.environ.get('SHARED_SQL_BINARY',root/'target/debug/ticdc-rs')).resolve()
db='membership_'+re.sub('[^A-Za-z0-9]','_',run.name)
checks=[]
receipt=dict(completed=False,checks=checks,binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),target_backend=label)

def check(text):checks.append(text);print('PASS:',label,'SQL membership migration',text,flush=True)
def version():return sql("SELECT version FROM tidb_cdc.metadata_versions WHERE name='table_members'",True)
def members():return sql("SELECT COUNT(*) FROM tidb_cdc.table_members WHERE table_name IN ('legacy.a','legacy.b')",True)
def imports():
    table='processlist' if is_mysql else 'cluster_processlist'
    return sql(f"SELECT ID FROM information_schema.{table} WHERE INFO LIKE 'INSERT IGNORE INTO tidb_cdc.table_members SELECT%'",True).splitlines()
def caught():
    point=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    def ready():
        value=info('migration');assert value['state']!='failed',(value.get('error'),run)
        return value['checkpoint_ts']>=point
    wait(ready,'migrated worker source frontier',attempts=1800)

try:
    print('SQL membership migration artifacts:',run,flush=True)
    setup=f'CREATE DATABASE {db};CREATE TABLE {db}.t(id INT PRIMARY KEY,n INT);INSERT INTO {db}.t VALUES(1,10)'
    sql(setup);sql(setup,True)
    sql("CREATE DATABASE IF NOT EXISTS tidb_cdc;"
        "CREATE TABLE tidb_cdc.table_owners(table_name VARBINARY(1024) PRIMARY KEY,feed VARBINARY(512) NOT NULL) ENGINE=InnoDB;"
        "INSERT INTO tidb_cdc.table_owners VALUES('legacy.a','legacy:managed:a'),('legacy.b','legacy:managed:b');"
        "CREATE TABLE tidb_cdc.table_members(table_name VARBINARY(1024),feed VARBINARY(512),PRIMARY KEY(table_name,feed)) ENGINE=InnoDB;"
        "CREATE TABLE tidb_cdc.metadata_versions(name VARBINARY(64) PRIMARY KEY,version INT UNSIGNED NOT NULL) ENGINE=InnoDB;"
        "INSERT INTO tidb_cdc.metadata_versions VALUES('table_members',0)",True)
    log=open(run/'lock.log','w+')
    begin='BEGIN' if is_mysql else "SET tidb_txn_mode='pessimistic';BEGIN"
    query=f"SELECT CONNECTION_ID();{begin};INSERT INTO tidb_cdc.table_members VALUES('legacy.b','legacy:managed:b');SELECT SLEEP(300)"
    locker=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',query],
        env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo' if is_mysql else ''),stdout=log,stderr=log)
    locks.append((locker,log))
    def locked():
        assert locker.poll() is None,(log.name,run)
        log.seek(0);line=log.readline().strip()
        return line.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={line} AND INFO='SELECT SLEEP(300)'",True)=='1'
    wait(locked,'target membership row is genuinely locked');log.seek(0);cid=int(log.readline());lock_connections.append(cid)
    server=launch(binary=binary)
    body=dict(changefeed_id='migration',sink_uri=base['DOWNSTREAM'],replica_config=dict(filter=dict(rules=[db+'.t'])))
    req=urllib.request.Request(f'http://127.0.0.1:{port}/api/v2/changefeeds',method='POST',data=json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    with urllib.request.urlopen(req,timeout=45) as response:assert response.code==200
    wait(lambda:bool(imports()),'actual migration SQL blocks behind the target row',attempts=1200)
    first=imports();assert len(first)==1,(first,run)
    assert version()=='0' and members()=='0'
    receipt['interrupted_sql_session']=int(first[0])
    check('the real import is blocked, its migration marker remains uncommitted and no partial member set is visible')
    stop(server,crash=True);server=launch(binary=binary)
    wait(lambda:bool(imports()) and first[0] not in imports(),'restart fences the abandoned migration SQL connection and retries the same durable version',attempts=1200)
    second=imports();assert version()=='0' and members()=='0'
    receipt['replacement_sql_sessions']=list(map(int,second))
    check('restart replaces the abandoned SQL session before retrying the atomic import; no stale transaction commits a partial upgrade')
    unlock(cid,locker);caught()
    assert version()=='1' and members()=='2'
    assert sql("SELECT COUNT(*) FROM tidb_cdc.table_owners",True)=='2'
    check('releasing the actual row lock lets both legacy memberships and version 1 commit together, preserving the legacy source records')
    sql("DELETE FROM tidb_cdc.table_members WHERE table_name='legacy.a'",True)
    stop(server,crash=True);server=launch(binary=binary);caught()
    assert version()=='1' and members()=='1'
    assert sql("SELECT COUNT(*) FROM tidb_cdc.table_owners WHERE table_name='legacy.a'",True)=='1'
    sql(f'UPDATE {db}.t SET n=11 WHERE id=1');caught()
    assert sql(f'SELECT n FROM {db}.t',True)=='11'
    check('the committed migration is not repeated after restart, so a removed member cannot be recreated from a stale legacy registration')
    api('DELETE','/migration');receipt['completed']=True
finally:
    cleanup()
    target.stop()
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==receipt['binary_sha256'],
        owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
