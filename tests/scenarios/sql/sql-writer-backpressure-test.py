#!/usr/bin/env python3
"""Real full writer backpressure, independent progress and cancellation/replay."""
from pathlib import Path
import hashlib,json,os,subprocess,time,urllib.request
import control_test as c
import shared_sql_target as target

c.base['TICDC_RS_SCENARIO_DIAGNOSTICS'] = '1'

source=int(os.environ.get('WRITER_CACHE_SOURCE_OFFSET',str(c.offset)))
c.up_port=4000+source;c.base.update(UPSTREAM=f'mysql://root@127.0.0.1:{c.up_port}',PD=f'http://127.0.0.1:{2379+source}',STATUS=f'http://127.0.0.1:{10080+source}')
binary=Path(os.environ['WRITER_CACHE_BINARY']).resolve();sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest();digest=sha(binary)
db='pressure_'+hashlib.sha256(c.run.name.encode()).hexdigest()[:12];checks=[]
receipt=dict(completed=False,binary=dict(path=str(binary),sha256=digest),driver=dict(path=str(Path(__file__).resolve()),sha256=sha(__file__)),checks=checks)
capture_count=int(os.environ.get('WRITER_CACHE_CAPTURES','1'));assert capture_count in [1,3];receipt['captures']=capture_count
def check(s):checks.append(s);print('PASS:',c.label,'writer backpressure',s,flush=True)
def request(method,path,body=None):
 req=urllib.request.Request(f'http://127.0.0.1:{c.port}/api/v2/'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
 with urllib.request.urlopen(req,timeout=60)as response:return json.load(response)
def state():return request('GET','changefeeds/main')
def get(path,at):
 with urllib.request.urlopen(f'http://127.0.0.1:{at}'+path,timeout=5)as response:return json.load(response)
def spawn(at,directory):
 log=open(c.run/f'server-{len(c.servers)}.log','w');proc=subprocess.Popen([str(binary),'server','--listen',f'127.0.0.1:{at}','--data-dir',str(directory),'--cluster-id',c.cdc_cluster,'--log-level','debug'],env=c.base,stdout=log,stderr=log);c.servers.append((proc,log))
 def ready():
  assert proc.poll()is None,(proc.returncode,c.run)
  try:return get('/api/v2/status',at)['pid']==proc.pid
  except (OSError,TimeoutError):return False
 c.wait(ready,'cache capture startup');return proc
def wait(fn,description):
 def ready():
  v=state();assert v['state']!='failed',(v,c.run);return fn()
 c.wait(ready,description,attempts=1200)
def commit(sql):return int(c.sql(sql+";SELECT JSON_EXTRACT(@@tidb_last_txn_info,'$.commit_ts')"))
def locked(table):
 log=open(c.run/f'lock-{len(c.locks)}.log','w+');prefix=''if c.is_mysql else'SET SESSION tidb_txn_mode=pessimistic;'
 env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo'if c.is_mysql else'')
 proc=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{c.down_port}','-uroot','-NB','-e',prefix+f'BEGIN;SELECT CONNECTION_ID();SELECT id FROM {db}.{table} WHERE id=1 FOR UPDATE;SELECT SLEEP(180)'],env=env,stdout=log,stderr=log);c.locks.append((proc,log))
 def ready():
  assert proc.poll()is None,c.run;log.seek(0);lines=log.read().splitlines();return len(lines)>=2 and c.sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={lines[0]} AND INFO='SELECT SLEEP(180)'",True)=='1'
 c.wait(ready,'target row locked');log.seek(0);connection=int(log.readline());c.lock_connections.append(connection);return connection,proc
def unlock(handle):
 connection,proc=handle;c.sql(f'KILL {"CONNECTION"if c.is_mysql else"TIDB"} {connection}',True);c.lock_connections.remove(connection);proc.wait(timeout=15)
def received(*stamps):
 for ts in stamps:assert c.sql(f"SELECT CAST(done AS UNSIGNED) FROM tidb_cdc.dml_commits WHERE feed='{c.key('main')}' AND ts={ts}",True)=='1'
try:
 target.start();receipt.update(backend=c.label,version=c.sql('SELECT VERSION()',True))
 setup=f'CREATE DATABASE {db};CREATE TABLE {db}.a(id INT PRIMARY KEY,n INT);CREATE TABLE {db}.w(n INT);INSERT INTO {db}.a VALUES(1,0)';c.sql(setup);c.sql(setup,True)
 server=spawn(c.port,c.run/'state');initial=c.port
 c.wait(lambda:get('/api/v2/status',c.port)['is_owner'],'backpressure initial coordinator')
 uri=c.base['DOWNSTREAM']+'?worker-count=2&max-txn-row=64&safe-mode=true&cache-prep-stmts=false&multi-stmt-enable=false'
 request('POST','changefeeds',dict(changefeed_id='main',sink_uri=uri,start_ts=int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK')),replica_config=dict(force_replicate=True,filter=dict(rules=[db+'.*']))))
 def frontier():
  point=int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'));wait(lambda:state()['checkpoint_ts']>=point,'writer backpressure source frontier')
 frontier()
 if capture_count==3:
  for i in [1,2]:spawn(initial+i,c.run/f'capture-{i}')
  wait(lambda:len(request('GET','captures')['items'])==3,'three backpressure captures')
  wait(lambda:sum(len(v['table_ids'])for v in request('GET','changefeeds/main/tables')['items'])==2,'distributed backpressure table routes')
  destination=next(n for n in request('GET','captures')['items']if n['address']!=state()['maintainer_addr'])
  ids=[int(s)for s in c.sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}'").splitlines()]
  for table in ids:request('POST',f"changefeeds/main/move_table?tableID={table}&targetNodeID={destination['id']}&wait=true")
  frontier();receipt['cache_target']=destination
 a=locked('a');first=commit(f'UPDATE {db}.a SET n=1 WHERE id=1')
 def blocked():
  return c.sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID!=CONNECTION_ID() AND LOCATE(X'{('`'+db+'`.`a`').encode().hex()}',INFO)>0 AND (INFO LIKE 'DELETE%' OR INFO LIKE 'REPLACE%' OR INFO LIKE 'UPDATE%')",True)!='0'
 wait(blocked,'first cache transaction held by a real target row lock')
 tail=commit(';'.join(f'UPDATE {db}.a SET n={n} WHERE id=1'for n in range(2,1102)))
 def full():
  return c.transaction_planned(tail)and any('SQL affinity cache full 'in p.read_text()for p in c.run.glob('server-*.log'))
 wait(full,'1025 queued events fill the affinity cache and its source tail remains planned')
 w1=commit(f'INSERT INTO {db}.w VALUES(7),(7)')
 wait(lambda:c.sql(f'SELECT COUNT(*) FROM {db}.w',True)=='2','independent cache commits while affinity cache is full')
 received(w1);assert state()['checkpoint_ts']<first and c.sql(f'SELECT n FROM {db}.a',True)=='0'
 receipt.update(first=first,tail=tail,source_updates_before_pause=1101)
 check('a full 1025-event affinity cache retains its planned tail while the other writer commits duplicate weak-key rows and the root holds its gap')
 request('POST','changefeeds/main/pause',{});wait(lambda:state()['state']=='stopped','pause interrupts a full cache and its blocked SQL')
 assert not blocked()and state()['checkpoint_ts']<first and c.sql(f'SELECT n FROM {db}.a',True)=='0';received(w1)
 check('pause cancels the blocked flush and full queue without acknowledging its source gap or undoing the independent durable receipt')
 w2=commit(f'INSERT INTO {db}.w VALUES(8),(8)');last=commit(f'UPDATE {db}.a SET n=1102 WHERE id=1');request('POST','changefeeds/main/resume',{})
 wait(blocked,'resumed old source prefix blocks on the same target lock')
 wait(lambda:c.sql(f'SELECT COUNT(*) FROM {db}.w',True)=='4','new independent work passes a replayed saturated queue')
 assert state()['checkpoint_ts']<first and c.sql(f'SELECT COUNT(*) FROM {db}.w WHERE n=7',True)=='2';received(w1,w2)
 check('resume replays the saturated prefix, skips acknowledged weak rows and commits only the new independent duplicate pair')
 unlock(a);frontier()
 assert c.sql(f'SELECT n FROM {db}.a',True)=='1102' and c.sql(f'SELECT * FROM {db}.w ORDER BY n')==c.sql(f'SELECT * FROM {db}.w ORDER BY n',True)
 assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.dml_commits WHERE feed='{c.key('main')}'",True)=='0'
 assert state()['checkpoint_ts']>=last
 check('unlock drains all 1102 ordered updates, advances the contiguous root and retires every exact commit receipt')
 request('DELETE','changefeeds/main');receipt['completed']=True
finally:
 c.cleanup();target.stop();receipt['binary_unchanged']=sha(binary)==digest;receipt['owned_processes_stopped']=all(p.poll()is not None for p,_ in c.servers+c.locks)and target.proc is None and target.cid is None and not target.cluster
 (c.run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',c.run/'verification.json',flush=True)
