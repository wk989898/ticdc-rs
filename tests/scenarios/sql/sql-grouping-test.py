#!/usr/bin/env python3
"""Observe independent physical-table SQL groups and atomic mixed-key recovery."""
import shared_sql_target as target
target.start()
from control_test import *
import hashlib

binary=Path(os.environ.get('SQL_GROUPING_BINARY',root/'target/debug/ticdc-rs')).resolve()
db='compact_'+re.sub('[^A-Za-z0-9]','_',run.name)
trace=run/'protocol.jsonl';arm=run/'commit-arm';resources=[];checks=[];proofs=[]
receipt=dict(completed=False,binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),backend=label,checks=checks,proofs=proofs)
def check(message):checks.append(message);print('PASS:',label,'SQL physical grouping',message,flush=True)
def request(method,path,body=None):
 path=path if path.startswith('/') else '/api/v2/'+path
 req=urllib.request.Request(f'http://127.0.0.1:{port}'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
 try:r=urllib.request.urlopen(req,timeout=60)
 except urllib.error.HTTPError as error:r=error
 raw=r.read();value=json.loads(raw) if raw else {};assert r.code==200,(method,path,r.code,value,run);return value
def caught(feed):
 point=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
 def ready():
  value=request('GET','changefeeds/'+feed);assert value['state']!='failed',(value,run)
  return value.get('checkpoint_tso',value.get('checkpoint_ts',0))>=point
 wait(ready,'compacted source range checkpoint',attempts=1800)
def create(feed,scope,limit=256,memory=64<<20):
 uri=re.sub(r':\d+$',':'+str(17100+offset),base['DOWNSTREAM'])+f'?worker-count=1&safe-mode=true&max-txn-row={limit}&multi-stmt-enable=false'
 request('POST','changefeeds',dict(changefeed_id=feed,sink_uri=uri,start_ts=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK')),replica_config=dict(force_replicate=True,memory_quota=memory,filter=dict(rules=[scope+'.*']))));caught(feed)
def pause(feed):
 request('POST','changefeeds/'+feed+'/pause');wait(lambda:request('GET','changefeeds/'+feed)['state']=='stopped','paused compaction input')
def entries():return [json.loads(line) for line in trace.read_text().splitlines()]
def dml(scope,start):return [v['sql'] for v in entries()[start:] if v['kind'] in ['query','execute'] and re.match(r'^(INSERT INTO|REPLACE INTO|UPDATE|DELETE FROM)\s+`'+scope+r'`\.',v.get('sql',''))]
def commit(query):
 value=json.loads(sql('BEGIN;'+query+';COMMIT;SELECT @@tidb_last_txn_info'));return int(value['commit_ts'])
def same(scope,columns='*'):
 q=f'SELECT {columns} FROM {scope}.a ORDER BY id';assert sql(q)==sql(q,True),(scope,run)

try:
 print('SQL grouping artifacts:',run,flush=True)
 log=open(run/'proxy.log','w');proxy=subprocess.Popen(['python3',str(root/'tests/scenarios/support/sql_commit_proxy.py'),str(17100+offset),str(down_port),str(arm),str(trace)],env=dict(base,SQL_PROXY_TRACE='1'),stdout=log,stderr=log);resources.append((proxy,log));wait(trace.exists,'SQL trace relay')
 server=launch(binary=binary)
 for kind,active in [('keyless',False),('keyless',True),('nullable',True)]:
  feed=kind+('active' if active else 'idle');scope=db+'_'+feed
  weak='CREATE TABLE '+scope+'.w(v INT);INSERT INTO '+scope+'.w VALUES(0),(0)' if kind=='keyless' else 'CREATE TABLE '+scope+'.w(id INT UNIQUE,v INT);INSERT INTO '+scope+'.w VALUES(NULL,0),(NULL,0)'
  ddl=f'CREATE DATABASE {scope};CREATE TABLE {scope}.a(id INT PRIMARY KEY,v INT);'+weak
  sql(ddl);sql(ddl,True);create(feed,scope);pause(feed)
  statements=[f'INSERT INTO {scope}.a VALUES(1,1)',f'UPDATE {scope}.a SET v=2 WHERE id=1',f'UPDATE {scope}.a SET v=3 WHERE id=1',f'DELETE FROM {scope}.a WHERE id=1',f'INSERT INTO {scope}.a VALUES(1,4)']
  points=[commit(q+(f';UPDATE {scope}.w SET v=v+1' if active else '')) for q in statements]
  begin=len(entries());request('POST','changefeeds/'+feed+'/resume',{});caught(feed);same(scope)
  query=f'SELECT v,COUNT(*) FROM {scope}.w GROUP BY v ORDER BY v';assert sql(query)==sql(query,True)==(('5' if active else '0')+'\t2'),(query,run)
  queries=[q for q in dml(scope,begin) if '`'+scope+'`.`a`' in q]
  assert [q.split()[0] for q in queries]==['REPLACE'],(feed,queries,run)
  proofs.append(dict(kind=kind,weak_active=active,source_commits=points,strong_sql=queries,weak_rows=2,checkpoint=request('GET','changefeeds/'+feed)['checkpoint_ts']))
  request('DELETE','changefeeds/'+feed);check('strong table compaction with '+feed+' retains both duplicate weak rows')

 # Block the weak group after the compacted strong group has executed.
 scope=db+'_atomic';ddl=f'CREATE DATABASE {scope};CREATE TABLE {scope}.a(id INT PRIMARY KEY,v INT);CREATE TABLE {scope}.w(v INT);INSERT INTO {scope}.a VALUES(1,0);INSERT INTO {scope}.w VALUES(0),(0)';sql(ddl);sql(ddl,True);create('atomic',scope);pause('atomic')
 log=open(run/'blocker.log','w+');held=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',f'SELECT CONNECTION_ID();BEGIN;SELECT v FROM {scope}.w FOR UPDATE;SELECT SLEEP(180)'],env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo' if is_mysql else ''),stdout=log,stderr=log);locks.append((held,log))
 def locked():log.seek(0);return len(log.read().splitlines())>=3
 wait(locked,'hold duplicate weak rows');log.seek(0);connection=int(log.readline());lock_connections.append(connection)
 points=[commit(f'UPDATE {scope}.a SET v={i} WHERE id=1;UPDATE {scope}.w SET v=v+1') for i in range(1,6)];begin=len(entries());request('POST','changefeeds/atomic/resume',{})
 def blocked():return sql(f"SELECT COUNT(*) FROM information_schema.{'processlist' if is_mysql else 'cluster_processlist'} WHERE INSTR(INFO,'DELETE FROM `{scope}`.`w`')>0 AND ID!=CONNECTION_ID()",True)!='0'
 wait(blocked,'weak preimage write blocked after strong table')
 queries=dml(scope,begin);strong=[q for q in queries if '`'+scope+'`.`a`' in q];assert [q.split()[0] for q in strong]==['REPLACE'],queries
 assert sql(f'SELECT v FROM {scope}.a',True)=='0' and sql(f'SELECT v,COUNT(*) FROM {scope}.w GROUP BY v',True)=='0\t2'
 assert request('GET','changefeeds/atomic')['checkpoint_ts']<points[0]
 sql(f'ALTER TABLE {scope}.a ADD COLUMN extra INT DEFAULT 9');assert sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{scope}' AND table_name='a' AND column_name='extra'",True)=='0'
 stop(server,crash=True);assert sql(f'SELECT v FROM {scope}.a',True)=='0'
 sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {connection}',True);lock_connections.remove(connection);held.wait(timeout=15)
 server=launch(binary=binary);caught('atomic');same(scope);assert sql(f'SELECT v,COUNT(*) FROM {scope}.w GROUP BY v',True)=='5\t2'
 proofs.append(dict(kind='mixed_atomic_kill_ddl',source_commits=points,blocked_sql=queries,weak_rows=2,checkpoint=request('GET','changefeeds/atomic')['checkpoint_ts']));request('DELETE','changefeeds/atomic');check('strong writes and duplicate weak rows remain invisible while blocked; kill/restart commits both before the later DDL')
 # One source transaction contributes a single-row event to each partition.
 scope=db+'_partition';ddl=f'CREATE DATABASE {scope};CREATE TABLE {scope}.a(id INT PRIMARY KEY,v INT) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(2),PARTITION p1 VALUES LESS THAN(MAXVALUE))';sql(ddl);sql(ddl,True);create('partition',scope);pause('partition')
 point=commit(f'INSERT INTO {scope}.a VALUES(1,1),(2,2)');begin=len(entries());request('POST','changefeeds/partition/resume',{});caught('partition');same(scope);queries=dml(scope,begin)
 assert len(queries)==2 and all(q.startswith('REPLACE INTO') and '),(' not in q for q in queries),queries
 proofs.append(dict(kind='partition_single_event',source_commits=[point],sql=queries,checkpoint=request('GET','changefeeds/partition')['checkpoint_ts']));request('DELETE','changefeeds/partition');check('one source transaction keeps each physical partition single-row SQL eligibility')
 stop(server);receipt['completed']=True
finally:
 cleanup()
 for proc,log in reversed(resources):
  if proc.poll() is None:proc.terminate();proc.wait(timeout=15)
  log.close()
 receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==receipt['binary_sha256'],owned_processes_stopped=all(proc.poll() is not None for proc,_ in servers+resources))
 if trace.exists():receipt['protocol_trace']=dict(path=str(trace),sha256=hashlib.sha256(trace.read_bytes()).hexdigest())
 (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)
