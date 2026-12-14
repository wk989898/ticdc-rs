#!/usr/bin/env python3
"""Independent changefeeds writing to one SQL table."""
import shared_sql_target as target
target.start()
from control_test import *
import hashlib

binary=Path(os.environ.get('SHARED_SQL_BINARY',root/'target/debug/ticdc-rs')).resolve()
db='shared_'+re.sub('[^A-Za-z0-9]','_',run.name)
archive=run/'redo';archive.mkdir()
checks=[];events=[]
receipt=dict(completed=False,checks=checks,events=events,
    binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),target_backend=label)
base.update(TZ='UTC')
sink_query=os.environ.get('SHARED_SQL_SINK_QUERY','time-zone=UTC')
sink=base['DOWNSTREAM']+'?'+sink_query
receipt['sink_query']=sink_query

def check(text):checks.append(text);print('PASS:',label,'shared SQL',text,flush=True)
def request(method,path,body=None,expected=(200,)):
    req=urllib.request.Request(f'http://127.0.0.1:{port}/api/v2/'+path,method=method,
        data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    try:response=urllib.request.urlopen(req,timeout=60)
    except urllib.error.HTTPError as error:response=error
    raw=response.read();value=json.loads(raw) if raw else {}
    assert response.code in expected,(method,path,response.code,value,run)
    return value
def state(id):return request('GET','changefeeds/'+id)
def barrier():return int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
def caught(ids,ts=None):
    ts=barrier() if ts is None else ts
    def ready():
        values=[state(id) for id in ids]
        assert all(v['state']!='failed' for v in values),([(v['id'],v['state'],v.get('error')) for v in values],run)
        return all(v['checkpoint_ts']>=ts for v in values)
    wait(ready,'independent feed checkpoints',attempts=1800)
    return ts
def same(fields='id,n,extra'):
    query=f'SELECT {fields} FROM {db}.t ORDER BY id'
    source,target=sql(query),sql(query,True)
    assert source==target,(source,target,run)
    return target
def launch_server():
    log=open(run/f'server-{len(servers)}.log','w')
    args=[str(binary),'server','--addr',f'127.0.0.1:{port}','--pd',base['PD'],
        '--cluster-id',cdc_cluster,'--data-dir',str(run/'state')]
    config=run/'server.toml';config.write_text('tz="UTC"\n');args+=['--config',str(config)]
    proc=subprocess.Popen(args,env=base,stdout=log,stderr=log);servers.append((proc,log))
    def ready():
        assert proc.poll() is None,(proc.returncode,run)
        try:
            request('GET','status');request('GET','changefeeds');return True
        except (OSError,AssertionError):return False
    wait(ready,'shared-table server starts',attempts=1200)
    return proc
def create(id,redo=False):
    replica=dict(filter=dict(rules=[db+'.t']))
    if redo:replica['consistent']=dict(level='eventual',storage=archive.as_uri())
    body=dict(changefeed_id=id,sink_uri=sink,start_ts=barrier(),replica_config=replica)
    def ready():
        assert server.poll() is None,(server.returncode,run)
        # Both native implementations may need the first metadata cache refresh.
        req=urllib.request.Request(f'http://127.0.0.1:{port}/api/v2/changefeeds',method='POST',
            data=json.dumps(body).encode(),headers={'Content-Type':'application/json'})
        try:response=urllib.request.urlopen(req,timeout=60)
        except urllib.error.HTTPError as error:response=error
        value=json.load(response)
        if response.code==500 and any(s in str(value) for s in ['coordinator is not fully initialized','ErrMetaListDatabases']):return False
        events.append(dict(action='create',id=id,status=response.code,result=value))
        assert response.code==200,(response.code,value,run)
        return True
    wait(ready,'native shared-table create',attempts=1200)
def keys():
    manifest=json.loads((run/'state/changefeeds.json').read_text())
    prefix=f"{manifest['binding']['cluster_id']}:managed:{manifest['controller_id']}:"
    return prefix+'shared',prefix+'shared-more'
def held_row():
    log=open(run/'lock.log','w+')
    begin='BEGIN' if is_mysql else "SET tidb_txn_mode='pessimistic';BEGIN"
    query=f'SELECT CONNECTION_ID();{begin};SELECT id FROM {db}.t WHERE id=1 FOR UPDATE;SELECT SLEEP(300)'
    proc=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',query],
        env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo' if is_mysql else ''),stdout=log,stderr=log)
    locks.append((proc,log))
    def ready():
        assert proc.poll() is None,(log.name,run)
        log.seek(0);line=log.readline().strip()
        return line.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={line} AND INFO='SELECT SLEEP(300)'",True)=='1'
    wait(ready,'real target metadata lock');log.seek(0);cid=int(log.readline());lock_connections.append(cid)
    return cid,proc
def blocked_ddl():
    table='processlist' if is_mysql else 'cluster_processlist'
    return sql(f"SELECT ID FROM information_schema.{table} WHERE INFO LIKE '%pending_col%' AND INFO LIKE '%{db}%' AND INFO NOT LIKE '%information_schema%' AND LOCATE('ALTER TABLE',UPPER(INFO)) BETWEEN 1 AND 300",True).splitlines()

try:
    print('Shared SQL artifacts:',run,flush=True)
    setup=f'CREATE DATABASE {db};CREATE TABLE {db}.t(id INT PRIMARY KEY,n INT);INSERT INTO {db}.t VALUES(1,10),(2,20)'
    sql(setup);sql(setup,True)
    sql("CREATE DATABASE IF NOT EXISTS tidb_cdc;CREATE TABLE tidb_cdc.table_owners(table_name VARBINARY(1024) PRIMARY KEY,feed VARBINARY(512) NOT NULL) ENGINE=InnoDB;INSERT INTO tidb_cdc.table_owners VALUES('legacy.table','upgrade:managed:legacy')",True)
    server=launch_server();create('shared');caught(['shared']);create('shared-more');caught(['shared','shared-more'])
    sql(f'UPDATE {db}.t SET n=11 WHERE id=1;INSERT INTO {db}.t VALUES(3,30);DELETE FROM {db}.t WHERE id=2')
    caught(['shared','shared-more']);same('id,n')
    check('native API accepts two independent feeds over the same populated SQL table and both acknowledge real DML')
    a,b=keys();receipt['feed_keys']=[a,b]
    assert sql("SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX) FROM information_schema.statistics WHERE table_schema='tidb_cdc' AND table_name='table_members' AND index_name='PRIMARY'",True)=='table_name,feed'
    assert sql("SELECT CAST(feed AS CHAR) FROM tidb_cdc.table_members WHERE table_name='legacy.table'",True)=='upgrade:managed:legacy'
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.table_members WHERE table_name='{db}.t' AND feed IN ('{a}','{b}')",True)=='2'
    assert sql("SELECT version FROM tidb_cdc.metadata_versions WHERE name='table_members'",True)=='1'
    sql("DELETE FROM tidb_cdc.table_members WHERE feed='upgrade:managed:legacy'",True)
    check('legacy exclusive table metadata migrates without losing its existing member and records both active feed memberships')

    sql(f'ALTER TABLE {db}.t ADD extra INT DEFAULT 5')
    caught(['shared','shared-more']);same()
    check('both feeds acknowledge the same source ADD COLUMN; the second actual SQL duplicate is accepted without inventing a downstream job')
    request('POST','changefeeds/shared/pause',{})
    wait(lambda:state('shared')['state']=='stopped','first feed pauses')
    paused=state('shared')['checkpoint_ts'];sql(f'UPDATE {db}.t SET n=12 WHERE id=1');caught(['shared-more']);same()
    assert state('shared')['checkpoint_ts']==paused
    check('a paused feed keeps its independent checkpoint while the overlapping feed continues delivery')
    stop(server,crash=True);server=launch_server()
    wait(lambda:state('shared')['state']=='stopped' and state('shared-more')['state']=='normal','independent states survive restart')
    assert sql("SELECT COUNT(*) FROM tidb_cdc.table_members WHERE feed='upgrade:managed:legacy'",True)=='0'
    assert sql("SELECT COUNT(*) FROM tidb_cdc.table_owners WHERE feed='upgrade:managed:legacy'",True)=='1'
    sql(f'UPDATE {db}.t SET n=13 WHERE id=1');caught(['shared-more']);same();assert state('shared')['checkpoint_ts']==paused
    check('restart preserves the shared target, the paused feed checkpoint and the running sibling')

    cid,locker=held_row();sql(f'ALTER TABLE {db}.t ADD pending_col INT DEFAULT 7')
    wait(lambda:bool(blocked_ddl()),'sibling executes its actual blocked ALTER')
    pending=blocked_ddl();receipt['blocked_ddl_sessions']=list(map(int,pending))
    assert len(pending)==1,(pending,run)
    request('DELETE','changefeeds/shared')
    wait(lambda:request('GET','changefeeds/shared',expected=(200,400,404)).get('error_code')=='CDC:ErrChangeFeedNotExists','first feed is removed')
    assert blocked_ddl()==pending,(pending,blocked_ddl(),run)
    for table in ['checkpoints','schema_history','pending_ddl','ddl_jobs','table_owners','table_members']:
        assert sql(f"SELECT COUNT(*) FROM tidb_cdc.{table} WHERE feed='{a}' OR LEFT(feed,{len(a+'/table/')})='{a}/table/'",True)=='0'
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.table_members WHERE table_name='{db}.t' AND feed='{b}'",True)=='1'
    unlock(cid,locker);caught(['shared-more']);same('id,n,extra,pending_col')
    check('removing the short-prefix sibling preserves the live blocked ALTER socket, the surviving membership and all target rows')

    create('redo-shared',redo=True);caught(['redo-shared','shared-more'])
    sql(f'UPDATE {db}.t SET n=14 WHERE id=1');caught(['redo-shared','shared-more']);same('id,n,extra,pending_col')
    assert list(archive.rglob('*.meta')) and list(archive.rglob('*.log'))
    check('a redo-backed feed independently captures and delivers alongside the ordinary SQL feed over the same table')
    request('DELETE','changefeeds/redo-shared')
    wait(lambda:request('GET','changefeeds/redo-shared',expected=(200,400,404)).get('error_code')=='CDC:ErrChangeFeedNotExists','redo sibling is removed')
    sql(f'UPDATE {db}.t SET n=15 WHERE id=1');caught(['shared-more']);receipt['final_rows']=same('id,n,extra,pending_col')
    assert sql(f"SELECT CAST(feed AS CHAR) FROM tidb_cdc.table_members WHERE table_name='{db}.t'",True)==b
    request('DELETE','changefeeds/shared-more')
    check('removing redo delivery clears only its own progress and membership while the ordinary sibling keeps working')
    receipt['completed']=True
finally:
    cleanup()
    target.stop()
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==receipt['binary_sha256'],
        owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
