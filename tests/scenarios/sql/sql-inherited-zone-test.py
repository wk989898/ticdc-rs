#!/usr/bin/env python3
"""Observe omitted/empty native SQL zones on private real SQL targets."""
import shared_sql_target as target
target.start()
from control_test import *
import hashlib

binary=Path(os.environ.get('SQL_ZONE_BINARY',root/'target/debug/ticdc-rs')).resolve()
base.update(TZ='Asia/Shanghai')
db='inherited_'+re.sub('[^A-Za-z0-9]','_',run.name)
checks=[];events=[];observations=[]
receipt=dict(completed=False,checks=checks,events=events,observations=observations,
    target_backend=label,
    binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest())

def check(text):checks.append(text);print('PASS:',label,'inherited SQL zone',text,flush=True)
def request(method,path,body=None):
    req=urllib.request.Request(f'http://127.0.0.1:{port}/api/v2/'+path,method=method,
        data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    try:response=urllib.request.urlopen(req,timeout=60)
    except urllib.error.HTTPError as error:response=error
    raw=response.read();value=json.loads(raw) if raw else {}
    if response.code!=200:raise AssertionError((method,path,response.code,value,run))
    return value
def barrier():return int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
def caught(id):
    ts=barrier()
    def ready():
        value=request('GET','changefeeds/'+id)
        assert value['state']!='failed',(value,run)
        return value['checkpoint_ts']>=ts
    wait(ready,'inherited-zone source barrier',attempts=1800)
def launch_server():
    config=run/'server.toml';config.write_text('tz="Asia/Shanghai"\n')
    log=open(run/f'server-{len(servers)}.log','w')
    args=[str(binary),'server','--addr',f'127.0.0.1:{port}','--pd',base['PD'],
        '--cluster-id',cdc_cluster,'--data-dir',str(run/'state'),'--config',str(config)]
    proc=subprocess.Popen(args,env=base,stdout=log,stderr=log);servers.append((proc,log))
    def ready():
        assert proc.poll() is None,(proc.returncode,run)
        try:request('GET','status');request('GET','changefeeds');return True
        except (OSError,AssertionError):return False
    wait(ready,'inherited-zone server',attempts=1200);return proc
def create(id,suffix):
    body=dict(changefeed_id=id,sink_uri=base['DOWNSTREAM']+suffix,start_ts=barrier(),
        replica_config=dict(filter=dict(rules=[db+'.'+id])))
    def ready():
        assert server.poll() is None,(server.returncode,run)
        try:value=request('POST','changefeeds',body)
        except AssertionError as error:
            if any(s in str(error) for s in ['coordinator is not fully initialized','ErrMetaListDatabases']):return False
            raise
        events.append(dict(action='create',body=body,result=value));return True
    wait(ready,'native omitted/empty zone create',attempts=1200)
def rows(id,target=False,added=False):
    return sql(f"SET time_zone='+00:00';SELECT id,n,CAST(stamp AS CHAR),CAST(wall AS CHAR)"+
        (',CAST(d AS CHAR)' if added else '')+f' FROM {db}.{id} ORDER BY id',target)

try:
    print('Inherited SQL zone artifacts:',run,flush=True)
    sql("SET GLOBAL time_zone='+08:00'",True)
    receipt['target_default_zone']=sql('SELECT @@GLOBAL.time_zone,@@SESSION.time_zone,@@system_time_zone',True)
    assert receipt['target_default_zone'].split('\t')[:2]==['+08:00','+08:00']
    sql(f'CREATE DATABASE {db}');sql(f'CREATE DATABASE {db}',True)
    server=launch_server()
    for id,suffix in [('omitted',''),('empty','?time-zone=')]:
        setup=f"SET time_zone='Asia/Shanghai';CREATE TABLE {db}.{id}(id INT PRIMARY KEY,n INT,stamp TIMESTAMP(6),wall DATETIME(6));INSERT INTO {db}.{id} VALUES(1,10,'2001-09-09 09:46:40.123456','2001-09-09 09:46:40.123456'),(2,20,'2001-09-09 09:46:41.654321','2001-09-09 09:46:41.654321')"
        sql(setup);sql(setup,True);create(id,suffix);caught(id)
        sql(f"SET time_zone='Asia/Shanghai';UPDATE {db}.{id} SET n=11,stamp='2002-02-03 09:10:11.123456' WHERE id=1;INSERT INTO {db}.{id} VALUES(3,30,'2003-04-05 06:07:08.654321','2003-04-05 06:07:08.654321');DELETE FROM {db}.{id} WHERE id=2")
        caught(id);left,right=rows(id),rows(id,True)
        observations.append(dict(stage=id+'-dml',source=left,target=right));assert left==right,(left,right,run)
        check(id+' zone preserves actual TIMESTAMP and DATETIME DML with an Asia/Shanghai server and inherited +08:00 target')

        sql(f"SET time_zone='Asia/Shanghai';ALTER TABLE {db}.{id} ADD lit TIMESTAMP(6) DEFAULT '2001-09-09 09:46:00.123456'")
        caught(id)
        query=f"SET time_zone='+00:00';SELECT id,CAST(lit AS CHAR) FROM {db}.{id} ORDER BY id"
        source,value=sql(query),sql(query,True)
        observations.append(dict(stage=id+'-literal',source=source,target=value));assert source==value=='1\t2001-09-09 01:46:00.123456\n3\t2001-09-09 01:46:00.123456',(source,value,run)
        check(id+' zone projects canonical UTC TIMESTAMP default literals into the inherited DDL session without changing their instant')

        sql(f"SET time_zone='Asia/Shanghai';SET @@timestamp=1000000000.123456;ALTER TABLE {db}.{id} ADD d DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6)")
        caught(id);actual=rows(id,True,True)
        observations.append(dict(stage=id+'-ddl',source=rows(id,False,True),target=actual))
        assert all(line.split('\t')[-1]=='2001-09-09 17:46:40.123456' for line in actual.splitlines()),(actual,run)
        check(id+' zone inherits the target session while the native empty-zone OriginDefaultValue clock is interpreted as UTC')

        sql(f"UPDATE {db}.{id} SET n=n+1 WHERE id=1")
        caught(id);assert rows(id,True,True).splitlines()[0].split('\t')[-1]=='2001-09-09 09:46:40.123456'
        check(id+' zone retains source DML values after the historical DDL clock is cleared')
        stop(server,crash=True);server=launch_server()
        sql(f"SET time_zone='Asia/Shanghai';UPDATE {db}.{id} SET stamp='2004-05-06 07:08:09.987654',n=n+1 WHERE id=3")
        caught(id);assert rows(id)==rows(id,True),(rows(id),rows(id,True),run)
        check(id+' zone survives a real server restart and opens new inherited-zone delivery connections')
        request('DELETE','changefeeds/'+id)
    receipt['completed']=True
finally:
    for id in ['omitted','empty']:
        try:observations.append(dict(stage=id+'-final',state=request('GET','changefeeds/'+id),target=rows(id,True,True)))
        except (AssertionError,OSError):pass
    cleanup();target.stop()
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==receipt['binary_sha256'],
        owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
