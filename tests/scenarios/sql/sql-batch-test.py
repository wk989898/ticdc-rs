#!/usr/bin/env python3
"""Observe actual native/Rust SQL protocol requests for bounded writer batches."""
import shared_sql_target as target
target.start()
from control_test import *
import hashlib

binary=Path(os.environ.get('SQL_BATCH_BINARY',root/'target/debug/ticdc-rs')).resolve()
base.update(TZ='UTC')
checks=[];receipt=dict(completed=False,backend=label,implementation='rust',binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),checks=checks,proofs=[])
resources=[];proxy_port=17100+offset;trace=run/'sql-protocol.jsonl';db='batch_'+re.sub('[^A-Za-z0-9]','_',run.name)
def check(message):checks.append(message);print('PASS:',label,'SQL batch',message,flush=True)
def request(method,path,body=None):
 req=urllib.request.Request(f'http://127.0.0.1:{port}/api/v2/'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
 try:r=urllib.request.urlopen(req,timeout=60)
 except urllib.error.HTTPError as error:r=error
 raw=r.read();value=json.loads(raw) if raw else {};assert r.code==200,(method,path,r.code,value,run);return value

def caught(feed):
 ts=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
 def ready():
  value=request('GET','changefeeds/'+feed);assert value['state']!='failed',(value,run)
  return value.get('checkpoint_tso',value.get('checkpoint_ts',0))>=ts
 wait(ready,'SQL batch frontier '+feed,attempts=1800)

def entries():return [json.loads(line) for line in trace.read_text().splitlines()]
def dml(scope,start):
 values=[]
 for item in entries()[start:]:
  query=item.get('sql','')
  if item['kind'] in ['query','execute'] and re.match(r'^(INSERT INTO|REPLACE INTO|UPDATE|DELETE FROM)\s+`'+scope+r'`\.`t`(?:\s|\()',query):values.append(query)
 return values

def operations(queries):return [s.split()[0] for s in queries]
def start_server():
 return launch(binary=binary)

try:
 print('SQL batch artifacts:',run,flush=True)
 receipt['backend_identity']=dict(version=sql('SELECT VERSION()',True),tidb_version=None if is_mysql else sql('SELECT TIDB_VERSION()',True))
 if not is_mysql and os.environ.get('SQL_TARGET_SERVER_VERSION'):
  assert receipt['backend_identity']['version']==os.environ['SQL_TARGET_SERVER_VERSION'],receipt['backend_identity']
 log=open(run/'proxy.log','w');relay=subprocess.Popen(['python3',str(root/'tests/scenarios/support/sql_commit_proxy.py'),str(proxy_port),str(down_port),str(run/'never-armed'),str(trace)],env=dict(base,SQL_PROXY_TRACE='1'),stdout=log,stderr=log);resources.append((relay,log))
 wait(lambda:trace.exists(),'SQL protocol relay')
 server=start_server()
 cases=[('grouped',True,False,'v2',1024,False),('orwhere',True,False,'v1',1024,False),('zero',True,False,'v2',0,False),('safe',True,True,'v2',1024,False),('ordinary',False,False,'v2',1024,False),('ordinarysafe',False,True,'v2',1024,False),('replica',True,False,'v2',1024,True)]
 for feed,enabled,safe,where,size,nested in cases:
  scope=db+'_'+feed
  ddl=f'CREATE DATABASE {scope};CREATE TABLE {scope}.t(id BIGINT PRIMARY KEY,v VARCHAR(4000),u BIGINT UNIQUE,g BIGINT GENERATED ALWAYS AS(u+1) STORED);'
  baseline=f'INSERT INTO {scope}.t(id,v,u) VALUES'+','.join(f"({i},'old',{100+i})" for i in range(1,10))
  sql(ddl+baseline);sql(ddl+baseline,True)
  uri=re.sub(r':\d+$',':'+str(proxy_port),base['DOWNSTREAM'])
  assert f':{proxy_port}' in uri,uri
  uri+=f'?worker-count=1&multi-stmt-enable=false&where-clause={where}&safe-mode={str(safe).lower()}'
  replica=dict(filter=dict(rules=[scope+'.*']))
  if nested:replica['sink']=dict(mysql_config=dict(max_txn_row=3,max_multi_update_row_count=2,max_multi_update_row_size=size,enable_batch_dml=enabled))
  else:uri+=f'&max-txn-row=3&max-multi-update-row=2&max-multi-update-row-size={size}&batch-dml-enable={str(enabled).lower()}'
  request('POST','changefeeds',dict(changefeed_id=feed,sink_uri=uri,start_ts=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK')),replica_config=replica));caught(feed)
  if nested:
   config=request('GET','changefeeds/'+feed)['config']['sink']['mysql_config'];assert config['max_txn_row']==3 and config['max_multi_update_row_count']==2 and config['enable_batch_dml']==enabled,config
  if safe:sql(f'DELETE FROM {scope}.t WHERE id=1',True)
  start=len(entries())
  sql(f"BEGIN;UPDATE {scope}.t SET v=REPEAT('n',2500) WHERE id<=5;DELETE FROM {scope}.t WHERE id BETWEEN 6 AND 9;INSERT INTO {scope}.t(id,v,u) VALUES"+','.join(f"({i},'new',{100+i})" for i in range(10,17))+';COMMIT')
  caught(feed);q=f'SELECT id,SHA2(v,256),u,g FROM {scope}.t ORDER BY id';assert sql(q)==sql(q,True),(scope,run)
  queries=dml(scope,start);ops=operations(queries)
  if enabled:
   updates=3 if not is_mysql and size>0 else 5
   expected=['DELETE']*3+['REPLACE']*4 if safe else ['DELETE']*2+['UPDATE']*updates+['INSERT']*3
   assert ops==expected,(feed,ops,queries,run)
   for query in queries:
    if query.startswith(('INSERT','REPLACE')):assert 1+len(re.findall(r'\)\s*,\s*\(',query.split('VALUES',1)[1]))<=3,query
    elif query.startswith('UPDATE'):
     assert ('CASE' in query)==(not is_mysql and size>0),(feed,query,run)
     if 'CASE' in query:assert query.count(' WHEN ')<=2*3,query
   assert all('`g`' not in query for query in queries)
  else:
   expected=['DELETE']*4+(['DELETE','REPLACE']*5 if safe else ['UPDATE']*5)+(['REPLACE'] if safe else ['INSERT'])*7
   assert ops==expected,(feed,ops,expected,run)
  receipt['proofs'].append(dict(feed=feed,enabled=enabled,safe=safe,where=where,size=size,nested=nested,sql=queries,operation_order=ops))
  check(feed+' matches SQL branch, row limits, operation order, generated-column omission and target data')
  request('DELETE','changefeeds/'+feed)
 # Preserve the SQL checkpoint while changing only writer parameters.
 scope=db+'_switch';ddl=f'CREATE DATABASE {scope};CREATE TABLE {scope}.t(id INT PRIMARY KEY,v INT);';sql(ddl);sql(ddl,True)
 uri=re.sub(r':\d+$',':'+str(proxy_port),base['DOWNSTREAM'])+'?worker-count=1&multi-stmt-enable=false&max-txn-row=3&batch-dml-enable=true'
 request('POST','changefeeds',dict(changefeed_id='switch',sink_uri=uri,start_ts=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK')),replica_config=dict(filter=dict(rules=[scope+'.*']))));caught('switch')
 receipt['commands']=[];switch_proofs=[]
 for enabled in [False,True]:
  request('POST','changefeeds/switch/pause');wait(lambda:request('GET','changefeeds/switch')['state']=='stopped','switch stopped')
  next_uri=uri.replace('batch-dml-enable=true','batch-dml-enable='+str(enabled).lower())
  command=[str(binary),'cli','changefeed','update','--server',f'http://127.0.0.1:{port}','--changefeed-id','switch','--sink-uri',next_uri,'--no-confirm']
  log=run/f'cli-update-{enabled}.log'
  with log.open('w') as out:result=subprocess.run(command,env=base,stdout=out,stderr=subprocess.STDOUT)
  receipt['commands'].append(dict(command=command,exit_code=result.returncode,log=str(log)));assert result.returncode==0,(log.read_text(),run)
  assert ('batch-dml-enable='+str(enabled).lower()) in request('GET','changefeeds/switch')['sink_uri']
  start=len(entries());first=1 if not enabled else 8
  sql(f'INSERT INTO {scope}.t VALUES'+','.join(f'({i},{i})' for i in range(first,first+7)))
  request('POST','changefeeds/switch/resume',{});caught('switch')
  queries=dml(scope,start);assert operations(queries)==['REPLACE']*(3 if enabled else 7),(enabled,queries,run)
  assert sql(f'SELECT * FROM {scope}.t ORDER BY id')==sql(f'SELECT * FROM {scope}.t ORDER BY id',True)
  switch_proofs.append(dict(enabled=enabled,sql=queries))
  stop(server);server=start_server();caught('switch')
  assert ('batch-dml-enable='+str(enabled).lower()) in request('GET','changefeeds/switch')['sink_uri']
 receipt['switch_proofs']=switch_proofs
 check('CLI --sink-uri --no-confirm switches batching both ways, preserves backlog/checkpoint data and survives server restarts')
 request('DELETE','changefeeds/switch')
 receipt['protocol_trace']=dict(path=str(trace),sha256=hashlib.sha256(trace.read_bytes()).hexdigest())
 receipt['completed']=True
finally:
 cleanup()
 for proc,log in reversed(resources):
  if proc.poll() is None:proc.terminate();proc.wait(timeout=15)
  log.close()
 receipt['binary_unchanged']=hashlib.sha256(binary.read_bytes()).hexdigest()==receipt['binary_sha256']
 receipt['owned_processes_stopped']=all(proc.poll() is not None for proc,_ in servers+resources)
 # The relay can append final connection cleanup records before it stops.
 if trace.exists():receipt['protocol_trace']=dict(path=str(trace),sha256=hashlib.sha256(trace.read_bytes()).hexdigest())
 (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)
