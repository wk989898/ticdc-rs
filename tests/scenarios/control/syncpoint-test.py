#!/usr/bin/env python3
"""Real source barriers, snapshot mappings and ambiguous SQL commit replay."""
from pathlib import Path
import hashlib,json,os,subprocess,time,urllib.error,urllib.request
import control_test as c
import shared_sql_target as target

source=int(os.environ.get('SYNCPOINT_SOURCE_OFFSET','0'))
c.up_port=4000+source;c.base.update(UPSTREAM=f'mysql://root@127.0.0.1:{c.up_port}',PD=f'http://127.0.0.1:{2379+source}',STATUS=f'http://127.0.0.1:{10080+source}')
binary=Path(os.environ['SYNCPOINT_BINARY']).resolve()
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
digest=sha(binary);db='sp_'+hashlib.sha256(c.run.name.encode()).hexdigest()[:12]
workers=int(os.environ.get('SYNCPOINT_WORKERS','2'));captures=int(os.environ.get('SYNCPOINT_CAPTURES','1'));markers=os.environ.get('SYNCPOINT_MARKERS','1')=='1'
assert workers in [1,2,8] and captures in [1,3] and not c.is_mysql
checks=[];resources=[];receipt=dict(completed=False,checks=checks,binary=dict(path=str(binary),sha256=digest),driver=dict(path=str(Path(__file__).resolve()),sha256=sha(__file__)),workers=workers,captures=captures,markers=markers)
arm=c.run/'commit-arm';wire=c.run/'commit-wire.jsonl'
def request(method,path,body=None):
 req=urllib.request.Request(f'http://127.0.0.1:{c.port}/api/v2/'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
 try:
  with urllib.request.urlopen(req,timeout=60)as response:return json.load(response)
 except urllib.error.HTTPError as error:
  raise AssertionError((method,path,error.code,error.read().decode(),c.run))from error
def state():
 value=request('GET','changefeeds/main');assert value['state']!='failed',(value,c.run);return value
def wait(fn,message):
 def ready():state();return fn()
 c.wait(ready,message,attempts=1800)
def check(message):checks.append(message);print('PASS: syncpoint',message,flush=True)
def now():return int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
def commit(query):return int(c.sql(query+";SELECT JSON_EXTRACT(@@tidb_last_txn_info,'$.commit_ts')"))
def mappings():
 return [tuple(map(int,line.split()))for line in c.sql("SELECT primary_ts,secondary_ts FROM tidb_cdc.syncpoint_v1 WHERE changefeed='default/main' ORDER BY primary_ts",True).splitlines()]
def mapping_ready(ts):
 if c.sql("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='tidb_cdc' AND table_name='syncpoint_v1'",True)=='0':return False
 return any(primary==ts for primary,_ in mappings())
def snapshot(ts,downstream=False):
 return c.sql(f"SET @@tidb_snapshot='{ts}';SELECT 'a',id,n FROM {db}.a ORDER BY id;SELECT 'w',n FROM {db}.w ORDER BY n",downstream)
def spawn(at,directory,owner=False):
 log=open(c.run/f'server-{len(c.servers)}.log','w');proc=subprocess.Popen([str(binary),'server','--listen',f'127.0.0.1:{at}','--data-dir',str(directory),'--cluster-id',c.cdc_cluster,'--log-level','debug'],env=c.base,stdout=log,stderr=log);c.servers.append((proc,log))
 def ready():
  assert proc.poll()is None,(proc.returncode,c.run)
  try:
   with urllib.request.urlopen(f'http://127.0.0.1:{at}/api/v2/status',timeout=2)as response:
    value=json.load(response);return value['pid']==proc.pid and (not owner or value['is_owner'])
  except (OSError,TimeoutError):return False
 c.wait(ready,'syncpoint capture startup');return proc
def lock():
 output=open(c.run/'row-lock.log','w+');proc=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{c.down_port}','-uroot','-NB','-e',f'SET SESSION tidb_txn_mode=pessimistic;BEGIN;SELECT CONNECTION_ID();SELECT id FROM {db}.a WHERE id=1 FOR UPDATE;SELECT SLEEP(180)'],env=c.base,stdout=output,stderr=output);c.locks.append((proc,output))
 def ready():
  assert proc.poll()is None,c.run;output.seek(0);lines=output.read().splitlines();return len(lines)>=2 and c.sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={lines[0]} AND INFO='SELECT SLEEP(180)'",True)=='1'
 c.wait(ready,'syncpoint prefix row lock');output.seek(0);connection=int(output.readline());c.lock_connections.append(connection);return connection,proc
def received(ts):
 if c.sql("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='tidb_cdc' AND table_name='dml_commits'",True)=='0':return False
 return c.sql(f"SELECT CAST(done AS UNSIGNED) FROM tidb_cdc.dml_commits WHERE feed='{c.key('main')}' AND ts={ts}",True)=='1'
def dropped():return [r for r in (json.loads(line)for line in wire.read_text().splitlines())if r['kind']=='dropped_successful_commit_response']
try:
 target.start();receipt.update(backend='TiDB',version=c.sql('SELECT VERSION()',True),real_tikv=os.environ.get('SQL_TARGET_TIKV')=='1')
 setup=f'CREATE DATABASE {db};CREATE TABLE {db}.a(id INT PRIMARY KEY,n INT);CREATE TABLE {db}.w(n INT);INSERT INTO {db}.a VALUES(1,0)';c.sql(setup);c.sql(setup,True)
 relay=17140+c.offset;output=open(c.run/'commit-relay.log','w');proxy=subprocess.Popen(['python3',str(c.root/'tests/scenarios/support/sql_commit_proxy.py'),str(relay),str(c.down_port),str(arm),str(wire)],env=dict(c.base,SQL_PROXY_TRACE='1'),stdout=output,stderr=output);resources.append((proxy,output));c.wait(wire.exists,'syncpoint SQL relay')
 coordinator=spawn(c.port,c.run/'state',owner=True)
 if captures==3:
  for index in [1,2]:spawn(c.port+index,c.run/f'capture-{index}')
  c.wait(lambda:len(request('GET','captures')['items'])==3,'three live syncpoint captures')
 # Leave room for startup before the first epoch boundary; the public native
 # minimum interval remains thirty seconds throughout this test.
 c.wait(lambda:((now()>>18)%30000)<20000,'ten seconds remain before first syncpoint')
 start=now();point=(((start>>18)//30000+1)*30000)<<18
 connection,locked=lock()
 uri=c.base['DOWNSTREAM'].rsplit(':',1)[0]+':'+str(relay)+f'/?worker-count={workers}&max-txn-row=1&safe-mode=true&cache-prep-stmts=false&multi-stmt-enable=false&enable-ddl-ts={str(markers).lower()}'
 request('POST','changefeeds',dict(changefeed_id='main',sink_uri=uri,start_ts=start,replica_config=dict(enable_sync_point=True,sync_point_interval=30_000_000_000,sync_point_retention=3_600_000_000_000,force_replicate=True,filter=dict(rules=[db+'.*']))))
 if captures==3:
  wait(lambda:sum(len(v['table_ids'])for v in request('GET','changefeeds/main/tables')['items'])==2,'syncpoint table routes')
  destination=next(n for n in request('GET','captures')['items']if n['address']!=state()['maintainer_addr'])
  for table in map(int,c.sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}'").splitlines()):request('POST',f"changefeeds/main/move_table?tableID={table}&targetNodeID={destination['id']}&wait=true")
  receipt['remote_target']=destination
 first=commit(f'UPDATE {db}.a SET n=1 WHERE id=1');weak=commit(f'INSERT INTO {db}.w VALUES(7),(7)')
 assert first<point and weak<point,(start,first,weak,point,c.run)
 if workers>1:
  wait(lambda:received(weak),'independent duplicate weak rows commit before blocked prefix')
  assert c.sql(f'SELECT COUNT(*) FROM {db}.w',True)=='2'
 wait(lambda:now()>point,'source reaches the first epoch-aligned barrier')
 after=commit(f'UPDATE {db}.a SET n=2 WHERE id=1;INSERT INTO {db}.w VALUES(8),(8)')
 time.sleep(1)
 assert state()['checkpoint_ts']<first and not mapping_ready(point)
 assert c.sql(f'SELECT n FROM {db}.a',True)=='0' and c.sql(f'SELECT COUNT(*) FROM {db}.w WHERE n=8',True)=='0'
 check('a real locked prefix holds the mapping and root checkpoint; transactions beyond the point do not enter its downstream snapshot')
 c.sql(f'KILL TIDB {connection}',True);c.lock_connections.remove(connection);locked.wait(timeout=15)
 wait(lambda:mapping_ready(point),'first syncpoint mapping commits after its source prefix')
 secondary=dict(mappings())[point];expected=snapshot(point);actual=snapshot(secondary,True);assert expected==actual,(expected,actual,point,secondary,c.run)
 assert expected=='a\t1\t1\nw\t7\nw\t7',expected
 assert (point>>18)%30000==0 and point&((1<<18)-1)==0
 receipt.update(start_ts=start,first_point=point,first_secondary=secondary,first_snapshot=expected,first_source_commits=[first,weak,after])
 check('the epoch-aligned source snapshot equals the secondary TiDB snapshot, including exactly two identical weak-key rows and excluding later work')
 wait(lambda:state()['checkpoint_ts']>=after,'post-barrier DML catches up')
 if markers:
  marker=c.sql("SELECT ddl_ts,CAST(finished AS UNSIGNED),CAST(is_syncpoint AS UNSIGNED) FROM tidb_cdc.ddl_ts_v1 WHERE changefeed='default/main' AND table_id=-1",True)
  assert marker==f'{point}\t1\t1',marker
  check('the reserved native table -1 marker is finished and identified as a syncpoint before checkpoint publication')
 arm.write_text('tidb_cdc.syncpoint_v1')
 replay=commit(f'INSERT INTO {db}.w VALUES(9),(9)')
 second=point+(30000<<18);assert replay<second
 wait(lambda:bool(dropped()),'successful mapping COMMIT response is discarded')
 second_secondary=dict(mappings())[second]
 wait(lambda:state()['checkpoint_ts']>second,'ambiguous mapping COMMIT reconnects and publishes its point')
 assert dict(mappings())[second]==second_secondary and len(dropped())==1
 assert snapshot(second)==snapshot(second_secondary,True)
 assert c.sql(f'SELECT COUNT(*) FROM {db}.w WHERE n=9',True)=='2'
 receipt.update(second_point=second,second_secondary=second_secondary,dropped_commit=dropped()[0])
 check('a lost successful mapping COMMIT acknowledgment preserves its secondary TSO and the exact source snapshot on retry')
 request('POST','changefeeds/main/pause',{});wait(lambda:state()['state']=='stopped','syncpoint pause')
 c.stop(coordinator,crash=True)
 # A new process must recover the durable root and mappings independently of
 # the prior coordinator memory and its prepared SQL connections.
 if captures==1:coordinator=spawn(c.port,c.run/'state',owner=True)
 else:
  remaining=[c.port+1,c.port+2]
  def elected():
   for at in remaining:
    with urllib.request.urlopen(f'http://127.0.0.1:{at}/api/v2/status',timeout=2)as response:
     if json.load(response)['is_owner']:c.port=at;return True
   return False
  c.wait(elected,'surviving syncpoint owner')
 request('POST','changefeeds/main/resume',{})
 final=commit(f'UPDATE {db}.a SET n=3 WHERE id=1')
 wait(lambda:state()['checkpoint_ts']>=final,'restart resumes beyond the durable point')
 assert dict(mappings())[second]==second_secondary
 assert c.sql(f'SELECT * FROM {db}.a ORDER BY id')==c.sql(f'SELECT * FROM {db}.a ORDER BY id',True)
 assert c.sql(f'SELECT * FROM {db}.w ORDER BY n')==c.sql(f'SELECT * FROM {db}.w ORDER BY n',True)
 assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.dml_commits WHERE feed='{c.key('main')}'",True)=='0'
 check('pause and coordinator process loss retain both mappings, replay weak rows exactly once and retire committed receipts after restart')
 request('DELETE','changefeeds/main');receipt['completed']=True
finally:
 arm.unlink(missing_ok=True);c.cleanup()
 for proc,output in reversed(resources):
  if proc.poll()is None:proc.terminate();proc.wait(timeout=15)
  output.close()
 target.stop();receipt.update(binary_unchanged=sha(binary)==digest,owned_processes_stopped=all(p.poll()is not None for p,_ in c.servers+c.locks+resources)and target.proc is None and not target.cluster)
 if wire.exists():receipt['wire']=dict(path=str(wire),sha256=sha(wire))
 (c.run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',c.run/'verification.json',flush=True)
