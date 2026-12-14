#!/usr/bin/env python3
"""Real queued writer compaction, lost group ACK and reformed exact receipts."""
from pathlib import Path
import hashlib,json,os,re,subprocess,time,urllib.request
import control_test as c
import shared_sql_target as target

c.base['TICDC_RS_SCENARIO_DIAGNOSTICS'] = '1'

source=int(os.environ.get('WRITER_CACHE_SOURCE_OFFSET',str(c.offset)))
c.up_port=4000+source;c.base.update(UPSTREAM=f'mysql://root@127.0.0.1:{c.up_port}',PD=f'http://127.0.0.1:{2379+source}',STATUS=f'http://127.0.0.1:{10080+source}')
binary=Path(os.environ['WRITER_CACHE_BINARY']).resolve();sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest();digest=sha(binary)
db='cache_'+hashlib.sha256(c.run.name.encode()).hexdigest()[:12];checks=[];resources=[]
receipt=dict(completed=False,binary=dict(path=str(binary),sha256=digest),driver=dict(path=str(Path(__file__).resolve()),sha256=sha(__file__)),checks=checks)
wire=c.run/'wire.jsonl';arm=c.run/'commit-arm'
capture_count=int(os.environ.get('WRITER_CACHE_CAPTURES','1'));assert capture_count in [1,3];processes={};receipt['captures']=capture_count
def check(s):checks.append(s);print('PASS:',c.label,'writer cache',s,flush=True)
def request(method,path,body=None):
 req=urllib.request.Request(f'http://127.0.0.1:{c.port}/api/v2/'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
 with urllib.request.urlopen(req,timeout=60)as response:return json.load(response)
def state():return request('GET','changefeeds/main')
def get(path,at):
 with urllib.request.urlopen(f'http://127.0.0.1:{at}'+path,timeout=5)as response:return json.load(response)
def spawn(at,directory):
 log=open(c.run/f'server-{len(c.servers)}.log','w');proc=subprocess.Popen([str(binary),'server','--listen',f'127.0.0.1:{at}','--data-dir',str(directory),'--cluster-id',c.cdc_cluster,'--log-level','debug'],env=c.base,stdout=log,stderr=log);c.servers.append((proc,log));processes[at]=proc
 def ready():
  assert proc.poll()is None,(proc.returncode,c.run)
  try:return get('/api/v2/status',at)['pid']==proc.pid
  except (OSError,TimeoutError):return False
 c.wait(ready,'cache capture startup');return proc
def owner():
 for at,proc in processes.items():
  if proc.poll()is None:
   try:
    if get('/api/v2/status',at)['is_owner']:c.port=at;return True
   except (OSError,TimeoutError):pass
 return False
def wait(fn,description):
 def ready():
  v=state();assert v['state']!='failed',(v,c.run);return fn()
 c.wait(ready,description,attempts=1200)
def commit(sql):return int(c.sql(sql+";SELECT JSON_EXTRACT(@@tidb_last_txn_info,'$.commit_ts')"))
def events():return [json.loads(s)for s in wire.read_text().splitlines()]
def caught():
 point=int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'));wait(lambda:state()['checkpoint_ts']>=point,'writer source frontier')
 for table,order in [('a','id'),('z','id'),('w','n')]:
  q=f'SELECT * FROM {db}.{table} ORDER BY {order}';assert c.sql(q)==c.sql(q,True),(table,c.run)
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
def a_writes(start):return [e['sql']for e in events()[start:]if e['kind']in['query','execute']and re.match(r'^(INSERT INTO|REPLACE INTO|UPDATE|DELETE FROM)\s+`'+db+r'`\.`a`',e.get('sql',''))]
try:
 target.start();receipt.update(backend=c.label,version=c.sql('SELECT VERSION()',True))
 relay=17100+c.offset;log=open(c.run/'proxy.log','w');proxy=subprocess.Popen(['python3',str(c.root/'tests/scenarios/support/sql_commit_proxy.py'),str(relay),str(c.down_port),str(arm),str(wire)],env=dict(c.base,SQL_PROXY_TRACE='1'),stdout=log,stderr=log);resources.append((proxy,log));c.wait(wire.exists,'SQL protocol observer')
 setup=f'CREATE DATABASE {db};CREATE TABLE {db}.z(id INT PRIMARY KEY,n INT);CREATE TABLE {db}.a(id INT PRIMARY KEY,n INT);CREATE TABLE {db}.w(n INT);INSERT INTO {db}.z VALUES(1,0);INSERT INTO {db}.a VALUES(1,0)';c.sql(setup);c.sql(setup,True)
 server=c.launch(binary=binary,log_level='debug');processes[c.port]=server;initial=c.port;uri=re.sub(r':\d+$',':'+str(relay),c.base['DOWNSTREAM'])+'?worker-count=8&max-txn-row=8&safe-mode=true&cache-prep-stmts=false&multi-stmt-enable=false'
 request('POST','changefeeds',dict(changefeed_id='main',sink_uri=uri,start_ts=int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK')),replica_config=dict(force_replicate=True,filter=dict(rules=[db+'.*']))));caught()
 if capture_count==3:
  for i in [1,2]:spawn(initial+i,c.run/f'capture-{i}')
  wait(lambda:len(request('GET','captures')['items'])==3,'three cache captures')
  wait(lambda:sum(len(v['table_ids'])for v in request('GET','changefeeds/main/tables')['items'])==3,'distributed cache table routes')
  nodes=request('GET','captures')['items'];maintainer=state()['maintainer_addr'];destination=next(n for n in nodes if n['address']!=maintainer)
  ids=[int(s)for s in c.sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}'").splitlines()]
  for table in ids:request('POST',f"changefeeds/main/move_table?tableID={table}&targetNodeID={destination['id']}&wait=true")
  caught();receipt['cache_target']=destination
 z=locked('z');a=locked('a');tz=commit(f'UPDATE {db}.z SET n=9 WHERE id=1');ta=commit(f'UPDATE {db}.a SET n=1 WHERE id=1')
 def blocked_a():
  return c.sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID!=CONNECTION_ID() AND LOCATE(X'{('`'+db+'`.`a`').encode().hex()}',INFO)>0 AND INFO LIKE 'DELETE%'",True)!='0'
 wait(blocked_a,'first same-key SQL actually blocked')
 points=[commit(f'UPDATE {db}.a SET n={n} WHERE id=1')for n in [2,3,4]];tw1=commit(f'INSERT INTO {db}.w VALUES(7),(7)');tw2=commit(f'INSERT INTO {db}.w VALUES(8),(8)')
 wait(lambda:c.transaction_planned(points[-1])and c.sql(f'SELECT COUNT(*) FROM {db}.w',True)=='4','cache chain queued while other writer commits')
 assert state()['checkpoint_ts']<tz and c.sql(f'SELECT n FROM {db}.a',True)=='0';received(tw1,tw2)
 check('three same-key successors queue behind a blocked writer while another cache commits weak rows and the root retains its earliest gap')
 begin=len(events());marker=f'REPLACE INTO `{db}`.`a` (`id`,`n`) VALUES (1,4)';arm.write_text(marker)
 unlock(a);wait(lambda:c.sql(f'SELECT n FROM {db}.a',True)=='4','queued compaction completes');wait(lambda:len([e for e in events()if e['kind']=='dropped_successful_commit_response'])==1,'batch COMMIT response lost');wait(lambda:all(c.sql(f"SELECT CAST(done AS UNSIGNED) FROM tidb_cdc.dml_commits WHERE feed='{c.key('main')}' AND ts={ts}",True)=='1'for ts in points),'each batched child acknowledged')
 queries=a_writes(begin);assert sum(q==marker for q in queries)==1 and not any('VALUES (1,2)'in q or'VALUES (1,3)'in q for q in queries),queries
 receipt['compacted_sql']=queries;receipt['queued_source_commits']=points
 check('the queued three-event safe-mode window emits its final replacement once and atomically acknowledges all three source commits after a lost COMMIT reply')
 assert state()['checkpoint_ts']<tz;received(tw1,tw2,*points)
 if capture_count==1:c.stop(server,crash=True)
 else:
  failed=int(state()['maintainer_addr'].rsplit(':',1)[1]);c.stop(processes[failed],crash=True)
 tw3=commit(f'INSERT INTO {db}.w VALUES(7),(7)');later=commit(f'UPDATE {db}.a SET n=5 WHERE id=1');restart=len(events())
 if capture_count==1:server=c.launch(binary=binary,log_level='debug');processes[c.port]=server
 else:
  spawn(failed,c.run/'state'if failed==initial else c.run/f'capture-{failed-initial}');c.wait(owner,'cache coordinator after crash')
 wait(lambda:c.sql(f'SELECT COUNT(*) FROM {db}.w',True)=='6'and c.sql(f'SELECT n FROM {db}.a',True)=='5','new work joins replayed source commits')
 for _ in range(10):assert state()['checkpoint_ts']<tz and c.sql(f'SELECT COUNT(*) FROM {db}.w WHERE n=7',True)=='4';time.sleep(.1)
 received(tw1,tw2,tw3)
 grouped=[e['sql']for e in events()[restart:]if e['kind']=='query'and'SELECT ts,done,schema_hash FROM tidb_cdc.dml_commits'in e.get('sql','')and all(str(ts)in e['sql']for ts in [tw1,tw2,tw3])]
 assert grouped,('recovery did not exercise a mixed acknowledged/unacknowledged flush',c.run)
 receipt['reformed_receipt_queries']=grouped;receipt['weak_source_commits']=[tw1,tw2,tw3]
 check('restart reforms one flush from acknowledged and new weak-key transactions, skips only its acknowledged members and inserts exactly the new duplicate pair')
 unlock(z);caught();assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.dml_commits WHERE feed='{c.key('main')}'",True)=='0'
 check('the contiguous root catches up and retires the exact completed receipt set after the old gap commits')
 a=locked('a');pre=commit(f'UPDATE {db}.a SET n=6 WHERE id=1');wait(blocked_a,'pre-DDL writer blocked');tail=[commit(f'UPDATE {db}.a SET n={n} WHERE id=1')for n in [7,8]];c.sql(f'CREATE TABLE {db}.copy LIKE {db}.a;INSERT INTO {db}.copy VALUES(2,20)');wait(lambda:c.transaction_planned(tail[-1]),'pre-DDL cache tail planned')
 for _ in range(10):assert c.sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name='copy'",True)=='0'and state()['checkpoint_ts']<pre;time.sleep(.1)
 unlock(a);caught();assert c.sql(f'SELECT * FROM {db}.copy',True)==c.sql(f'SELECT * FROM {db}.copy')
 check('DDL drains both the active transaction and its queued compacted tail before CREATE LIKE and later DML use the new catalog')
 request('DELETE','changefeeds/main');receipt['completed']=True
finally:
 c.cleanup()
 for proc,log in reversed(resources):
  if proc.poll()is None:proc.terminate();proc.wait(timeout=15)
  log.close()
 target.stop();receipt['binary_unchanged']=sha(binary)==digest;receipt['owned_processes_stopped']=all(p.poll()is not None for p,_ in c.servers+c.locks+resources)and target.proc is None and target.cid is None and not target.cluster
 if wire.exists():receipt['wire']=dict(path=str(wire),sha256=sha(wire))
 (c.run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',c.run/'verification.json',flush=True)
