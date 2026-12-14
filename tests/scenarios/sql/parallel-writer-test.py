#!/usr/bin/env python3
"""Real independent/conflicting SQL writers, durable ahead commits and DDL drain."""
from pathlib import Path
import hashlib,json,os,re,subprocess,time,urllib.request
import control_test as c
import shared_sql_target as target

c.base['TICDC_RS_SCENARIO_DIAGNOSTICS'] = '1'

source_offset=int(os.environ.get('PARALLEL_SOURCE_OFFSET',str(c.offset)))
c.up_port=4000+source_offset
c.base.update(UPSTREAM=f'mysql://root@127.0.0.1:{c.up_port}',PD=f'http://127.0.0.1:{2379+source_offset}',STATUS=f'http://127.0.0.1:{10080+source_offset}')
binary=Path(os.environ['PARALLEL_BINARY']).resolve();sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest();digest=sha(binary)
db='parallel_'+hashlib.sha256(c.run.name.encode()).hexdigest()[:12]
checks=[];locks=[];capture_count=int(os.environ.get('PARALLEL_CAPTURES','1'));processes={};receipt=dict(completed=False,binary=dict(path=str(binary),sha256=digest),driver=dict(path=str(Path(__file__).resolve()),sha256=sha(__file__)),checks=checks,captures=capture_count)
assert capture_count in [1,3]
def check(s):checks.append(s);print('PASS: parallel writer',s,flush=True)
def native(method,path,body=None):
 req=urllib.request.Request(f'http://127.0.0.1:{c.port}/api/v2/'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
 with urllib.request.urlopen(req,timeout=45)as response:return json.load(response)
def state():return native('GET','changefeeds/main')
def healthy():
 v=state();assert v['state']!='failed',(v,c.run);return v

def get(path,at):
 with urllib.request.urlopen(f'http://127.0.0.1:{at}'+path,timeout=5)as response:return json.load(response)
def spawn(at,directory):
 log=open(c.run/f'server-{len(c.servers)}.log','w')
 proc=subprocess.Popen([str(binary),'server','--listen',f'127.0.0.1:{at}','--data-dir',str(directory),'--cluster-id',c.cdc_cluster,'--log-level','debug'],env=c.base,stdout=log,stderr=log);c.servers.append((proc,log));processes[at]=proc
 def ready():
  assert proc.poll()is None,(proc.returncode,c.run)
  try:return get('/api/v2/status',at)['pid']==proc.pid
  except (OSError,TimeoutError):return False
 c.wait(ready,'additional capture startup');return proc
def owner():
 for at,proc in processes.items():
  if proc.poll()is None:
   try:
    if get('/api/v2/status',at)['is_owner']:c.port=at;return True
   except (OSError,TimeoutError):pass
 return False
def sockets():
 proof=[]
 for at,proc in processes.items():
  for value in get('/api/rust/dispatchers',at)['items']:
   if value['feed']!=c.key('main')or value['state']!='applying':continue
   host=c.sql(f"SELECT HOST FROM information_schema.processlist WHERE ID={value['session_id']}",True)
   handles=set()
   for fd in Path(f'/proc/{proc.pid}/fd').iterdir():
    try:link=os.readlink(fd)
    except FileNotFoundError:continue
    if link.startswith('socket:['):handles.add(link[8:-1])
   ports=set()
   for protocol in ['tcp','tcp6']:
    for line in Path(f'/proc/{proc.pid}/net/{protocol}').read_text().splitlines()[1:]:
     fields=line.split()
     if fields[9]in handles and int(fields[2].split(':')[1],16)==c.down_port:ports.add(int(fields[1].split(':')[1],16))
   assert int(host.rsplit(':',1)[1])in ports,(host,ports,value)
   proof.append(dict(pid=proc.pid,at=at,host=host,session=value))
 assert len(proof)>=2,proof
 return proof

def commit(query):return int(c.sql(query+";SELECT JSON_EXTRACT(@@tidb_last_txn_info,'$.commit_ts')"))
def wait(fn,description,attempts=600):
 def ready():healthy();return fn()
 c.wait(ready,description,attempts=attempts)
def caught():
 point=int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
 wait(lambda:state()['checkpoint_ts']>=point,'parallel source barrier',attempts=1800)
 for table,columns in [('a','id,n'),('b','id,n'),('u','id,HEX(s),n'),('w','n')]:
  q=f'SELECT {columns} FROM {db}.{table} ORDER BY 1,2'if table!='w'else f'SELECT n FROM {db}.w ORDER BY n'
  assert c.sql(q)==c.sql(q,True),(q,c.run)

def row_lock(table):
 log=open(c.run/f'row-lock-{len(locks)}.log','w+')
 setup='SET SESSION tidb_txn_mode=pessimistic;'if not c.is_mysql else''
 env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo'if c.is_mysql else'')
 proc=subprocess.Popen(['mysql','--protocol=tcp','--unbuffered','-h127.0.0.1',f'-P{c.down_port}','-uroot','-NB','-e',setup+f'BEGIN;SELECT CONNECTION_ID();SELECT id FROM {db}.{table} WHERE id=1 FOR UPDATE;SELECT SLEEP(120)'],env=env,stdout=log,stderr=log)
 c.locks.append((proc,log))
 def ready():
  assert proc.poll()is None,(c.run,log.read())
  log.seek(0);first=log.readline().strip()
  return first.isdigit()and c.sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={first} AND INFO='SELECT SLEEP(120)'",True)=='1'
 c.wait(ready,'independent target row lock');log.seek(0);connection=int(log.readline());c.lock_connections.append(connection);handle=(connection,proc);locks.append(handle);return handle

def unlock(handle):
 connection,proc=handle;c.sql(f'KILL {"CONNECTION"if c.is_mysql else"TIDB"} {connection}',True);c.lock_connections.remove(connection);proc.wait(timeout=15);locks.remove(handle)


def receipts(*stamps):
 for ts in stamps:assert c.sql(f"SELECT CAST(done AS UNSIGNED) FROM tidb_cdc.dml_commits WHERE feed='{c.key('main')}' AND ts={ts}",True)=='1'

try:
 target.start();receipt['backend']=c.label;receipt['version']=c.sql('SELECT VERSION()',True)
 setup=f'''CREATE DATABASE {db};CREATE TABLE {db}.a(id INT PRIMARY KEY,n INT);CREATE TABLE {db}.b(id INT PRIMARY KEY,n INT);
 CREATE TABLE {db}.u(id INT PRIMARY KEY,s VARCHAR(30) COLLATE utf8mb4_general_ci NOT NULL,n INT,UNIQUE KEY uk(s));CREATE TABLE {db}.w(n INT);
 INSERT INTO {db}.a VALUES(1,0),(2,0);INSERT INTO {db}.b VALUES(1,0);INSERT INTO {db}.u VALUES(1,'A',0),(2,'B',0),(3,'Z',0)'''
 c.sql(setup);c.sql(setup,True);server=c.launch(binary=binary,log_level='debug');processes[c.port]=server;c.settle_preflight_visibility()
 native('POST','changefeeds',dict(changefeed_id='main',start_ts=int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK')),replica_config=dict(force_replicate=True,filter=dict(rules=[db+'.*'])),sink_uri=c.base['DOWNSTREAM']+'?worker-count=8'));caught()
 if capture_count==3:
  initial=c.port
  for i in [1,2]:spawn(initial+i,c.run/f'capture-{i}')
  c.wait(lambda:len(native('GET','captures')['items'])==3,'three registered captures')
  wait(lambda:bool(c.api('GET','/main',at=c.port).get('maintainer_addr')),'distributed maintainer assignment')
  wait(lambda:sum(len(v['table_ids'])for v in native('GET','changefeeds/main/tables')['items'])==4,'distributed catalog placement')
  ids={name:int(table)for name,table in (line.split('\t')for line in c.sql(f"SELECT TABLE_NAME,TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}'").splitlines())}
  nodes=native('GET','captures')['items']
  for name,node in zip(['a','b'],nodes[:2]):native('POST',f"changefeeds/main/move_table?tableID={ids[name]}&targetNodeID={node['id']}&wait=true")
  caught()
 a=row_lock('a');u=row_lock('u')
 ta=commit(f'UPDATE {db}.a SET n=1 WHERE id=1');tu=commit(f"UPDATE {db}.u SET s='c',n=1 WHERE id=1")
 tb=commit(f'UPDATE {db}.b SET n=1 WHERE id=1');t2=commit(f'UPDATE {db}.a SET n=2 WHERE id=2');tw=commit(f'INSERT INTO {db}.w VALUES(7),(7)')
 tc=commit(f"UPDATE {db}.u SET s='a',n=2 WHERE id=2")
 wait(lambda:c.sql(f'SELECT n FROM {db}.b WHERE id=1',True)=='1'and c.sql(f'SELECT n FROM {db}.a WHERE id=2',True)=='2'and c.sql(f'SELECT COUNT(*) FROM {db}.w',True)=='2','independent tables, rows and keyless insert commit')
 assert c.sql(f'SELECT n FROM {db}.a WHERE id=1',True)=='0'and healthy()['checkpoint_ts']<min(ta,tu)
 receipts(tb,t2,tw);receipt['ahead_source_commits']=dict(blocked=ta,blocked_unique=tu,independent=tb,same_table=t2,keyless=tw,conflicting_unique=tc)
 if capture_count==3:receipt['blocked_sql_socket_ownership']=sockets()
 check('independent tables and another row in the same table commit while two target rows are locked; the root stays before the unfinished prefix')
 wait(lambda:c.transaction_planned(tc),'conflicting unique-key event planned')
 for _ in range(10):
  assert c.sql(f"SELECT s FROM {db}.u WHERE id=2",True)=='B'
  q=f'UPDATE `{db}`.`u`';where='WHERE `id`=2'
  assert c.sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE LOCATE(X'{q.encode().hex()}',INFO)>0 AND LOCATE(X'{where.encode().hex()}',INFO)>0",True)=='0'
  time.sleep(.1)
 check('the later case-insensitive UNIQUE-key reuse is queued before SQL submission until the old/new-key predecessor commits')
 if capture_count==3:
  old=[v for at in processes for v in get('/api/rust/dispatchers',at)['items']if v['ts']==ta and v['state']=='applying'];assert len(old)==1,old
  routes={table:node['node_id']for node in native('GET','changefeeds/main/tables')['items']for table in node['table_ids']}
  destination=next(node['id']for node in native('GET','captures')['items']if node['id']!=routes[ids['a']])
  native('POST',f"changefeeds/main/move_table?tableID={ids['a']}&targetNodeID={destination}&wait=true")
  assert c.sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={old[0]['session_id']}",True)=='0'
  assert healthy()['checkpoint_ts']<ta
  check('move_table drains the blocked parallel SQL role before returning and retains the incomplete root for replay on its new capture')
 if capture_count==1:c.stop(server,crash=True);server=c.launch(binary=binary,log_level='debug');processes[c.port]=server
 else:
  maintainer=int(c.api('GET','/main',at=c.port)['maintainer_addr'].rsplit(':',1)[1]);c.stop(processes[maintainer],crash=True)
  directory=c.run/'state'if maintainer==initial else c.run/f'capture-{maintainer-initial}'
  spawn(maintainer,directory);c.wait(owner,'coordinator after maintainer crash');wait(lambda:healthy()['state']=='normal','maintainer restart')
 wait(lambda:c.transaction_planned(ta),'blocked source commit reconstructed after crash')
 for _ in range(15):
  assert c.sql(f'SELECT COUNT(*) FROM {db}.w',True)=='2'and healthy()['checkpoint_ts']<ta
  receipts(tw);time.sleep(.1)
 check('kill/restart reconciles ahead receipts and preserves exactly two identical weak-key rows while the earlier transaction remains blocked')
 unlock(u);wait(lambda:c.sql(f'SELECT s FROM {db}.u WHERE id=2',True)=='a','conflicting unique-key dependency resumes');assert state()['checkpoint_ts']<ta
 unlock(a);caught();assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.dml_commits WHERE feed='{c.key('main')}'",True)=='0'
 check('dependent key reuse follows its predecessor and the contiguous root atomically retires completed receipts')
 a=row_lock('a');atomic=commit(f'BEGIN;UPDATE {db}.a SET n=3 WHERE id=1;UPDATE {db}.b SET n=3 WHERE id=1;INSERT INTO {db}.w VALUES(8),(8);COMMIT')
 wait(lambda:c.transaction_planned(atomic),'cross-table commit planned')
 for _ in range(10):
  assert c.sql(f'SELECT n FROM {db}.b WHERE id=1',True)=='1'and c.sql(f'SELECT COUNT(*) FROM {db}.w',True)=='2'
  assert healthy()['checkpoint_ts']<atomic;time.sleep(.1)
 unlock(a);caught();assert c.sql(f'SELECT COUNT(*) FROM {db}.w WHERE n=8',True)=='2'
 check('one source transaction spanning tables and identical weak-key inserts remains atomic while its first target row is locked')
 a=row_lock('a');blocked=commit(f'UPDATE {db}.a SET n=5 WHERE id=1');c.sql(f'CREATE TABLE {db}.copy LIKE {db}.a');later=commit(f'UPDATE {db}.b SET n=5 WHERE id=1')
 wait(lambda:c.transaction_planned(blocked),'pre-DDL commit planned')
 for _ in range(15):
  assert c.sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name='copy'",True)=='0'
  assert c.sql(f'SELECT n FROM {db}.b WHERE id=1',True)=='3'and healthy()['checkpoint_ts']<blocked
  time.sleep(.1)
 unlock(a);caught();assert c.sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name='copy'",True)=='1'
 check('CREATE TABLE LIKE and its later DML wait for the complete pre-DDL prefix, then resume with the new catalog')
 a=row_lock('a');blocked=commit(f'UPDATE {db}.a SET n=6 WHERE id=1');ahead=commit(f'INSERT INTO {db}.w VALUES(7)')
 wait(lambda:c.sql(f'SELECT COUNT(*) FROM {db}.w',True)=='5','ahead weak-key commit before pause');receipts(ahead)
 native('POST','changefeeds/main/pause',{});c.wait(lambda:state()['state']=='stopped','parallel pause drains')
 assert state()['checkpoint_ts']<blocked and c.sql(f'SELECT n FROM {db}.a WHERE id=1',True)=='5'
 prefix=c.key('main')+'/dispatcher/parallel/'
 assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE LEFT(feed,{len(prefix)})='{prefix}'",True)=='0'
 check('pause fences every active writer and rolls back its blocked data while retaining already committed child receipts')
 unlock(a);native('POST','changefeeds/main/resume',{});caught();assert c.sql(f'SELECT COUNT(*) FROM {db}.w',True)=='5'
 for table in ['a','b','u','w']:
  if c.is_mysql:assert c.sql(f'CHECK TABLE {db}.{table}',True).endswith('\tstatus\tOK')
  else:c.sql(f'ADMIN CHECK TABLE {db}.{table}',True)
 check('resume applies the unfinished transaction once, skips acknowledged weak-key inserts and validates final physical tables')
 native('DELETE','changefeeds/main');assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.dml_commits WHERE feed='{c.key('main')}'",True)=='0'
 check('remove drains the parallel roles and deletes their durable progress without deleting target data')
 receipt['completed']=True
finally:
 c.cleanup();target.stop();receipt['binary_unchanged']=sha(binary)==digest;receipt['owned_processes_stopped']=all(p.poll()is not None for p,_ in c.servers+c.locks)and target.proc is None and target.cid is None and not target.cluster
 (c.run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',c.run/'verification.json',flush=True)
