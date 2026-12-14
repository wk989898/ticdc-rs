#!/usr/bin/env python3
"""Real SQL delivery through v1/v2 coordinator resignations and stale-session fencing."""
from pathlib import Path
import base64,hashlib,json,os,subprocess,time,urllib.error,urllib.request,uuid
import control_test as c
import shared_sql_target as target
binary=Path(os.environ['OWNER_RESIGN_TEST_BINARY']).resolve()
tests=Path(os.environ['OWNER_RESIGN_TESTS_BINARY']).resolve()
checks=[];proofs=[];exports={};completed=False
def sha(p):
 with Path(p).open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def ref(p):return dict(path=str(p),sha256=sha(p))
digest=sha(binary)
def passed(message):checks.append(message);print('PASS: owner resign '+message,flush=True)
def request(method,path,body=None,at=None,expected=200,headers=None):
 q=urllib.request.Request(f'http://127.0.0.1:{c.port if at is None else at}'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json',**(headers or {})})
 try:response=urllib.request.urlopen(q,timeout=60)
 except urllib.error.HTTPError as e:response=e
 with response:
  raw=response.read();assert response.status==expected,(method,path,response.status,raw)
  return json.loads(raw) if raw else None
def feed(method,path='',body=None):return request(method,'/api/v2/changefeeds'+path+('&' if '?' in path else '?')+'keyspace=keyspace1',body)
def members():
 prefix=f'/tidb/cdc/{c.cdc_cluster}/__cdc_meta__/'
 return c.etcd_request('range',dict(key=c.encoded(prefix),range_end=c.encoded(prefix[:-1]+'0')))['kvs']
def registrations(value):return sorted([x for x in value if b'/capture/' in base64.b64decode(x['key'])],key=lambda x:x['key'])
def owner(value):return min([x for x in value if b'/owner/' in base64.b64decode(x['key'])],key=lambda x:int(x['create_revision']))
def status(at):return request('GET','/api/v2/status',at=at)
def state():
 v=feed('GET','/main');assert v['state']!='failed',v;return v
def caught():
 tso=int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
 c.wait(lambda:state()['checkpoint_ts']>=tso,'SQL delivery catches complete Source prefix',attempts=1800)
 return state()['checkpoint_ts']
def data(down=False):return c.sql(f'SELECT id,val FROM `{db}`.t ORDER BY id;SELECT n,marker,COUNT(*) FROM `{db}`.w GROUP BY n,marker ORDER BY n,marker',down)
def exact():
 caught();assert data()==data(True),(data(),data(True))
def sql_sessions():
 key=c.key('main').encode().hex()
 raw=c.sql(f"SELECT HEX(feed),epoch,session_id FROM tidb_cdc.worker_sessions WHERE LEFT(feed,{len(c.key('main'))})=UNHEX('{key}') ORDER BY feed",True)
 value=[dict(feed=row[0],epoch=int(row[1]),session_id=int(row[2])) for row in (x.split('\t') for x in raw.splitlines())]
 assert value;return value
def source_ids():return dict((n,int(v)) for n,v in (line.split('\t') for line in c.sql(f"SELECT table_name,tidb_table_id FROM information_schema.tables WHERE table_schema='{db}' ORDER BY table_name").splitlines()))
def export(name,query,down=False):
 p=c.run/(name+'.tsv');p.write_text(c.sql(query,down)+'\n');exports[name]=dict(query=query,downstream=down,**ref(p))
try:
 target.start()
 result=subprocess.run([str(tests),'--exact','sql_session::tests::coordinator_resignation_fences_live_sql_and_stale_reconnects','--ignored','--nocapture'],env=dict(c.base,OWNER_RESIGN_TEST_TARGET=c.base['DOWNSTREAM'],OWNER_RESIGN_TEST_PD=c.base['PD']),text=True,capture_output=True,timeout=120)
 (c.run/'real-sql-fencing-test.log').write_text(result.stdout+result.stderr)
 assert result.returncode==0 and '1 passed; 0 failed' in result.stdout,result.stdout+result.stderr
 passed('real etcd coordinator handoffs kill old SQL holders and reject stale reconnects while both capture registrations remain valid')
 first=c.launch(binary=binary,env=c.base)
 db='resign_'+uuid.uuid4().hex[:12]
 c.sql(f'CREATE DATABASE `{db}`;CREATE TABLE `{db}`.idle(id INT PRIMARY KEY,val INT)')
 feed('POST',body=dict(changefeed_id='main',sink_uri=c.base['DOWNSTREAM'],replica_config=dict(force_replicate=True,memory_quota=8<<20,filter=dict(rules=[db+'.*']))))
 c.sql(f'CREATE TABLE `{db}`.t(id INT PRIMARY KEY,val INT);CREATE TABLE `{db}`.w(n INT,marker INT);INSERT INTO `{db}`.t VALUES(1,10),(2,20);INSERT INTO `{db}`.w VALUES'+','.join('(7,7)' for _ in range(40)))
 exact();before_ids=source_ids();assert data(True)=='1\t10\n2\t20\n7\t7\t40'
 proofs.append(dict(stage='initial',checkpoint=state()['checkpoint_ts'],rows=data(True),source_ids=before_ids,sessions=sql_sessions()))
 passed('native SQL creation consumes real CREATE and DML events with exact keyed rows and forty identical weak rows')
 idle_target_query=f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name='idle'"
 assert c.sql(idle_target_query,True)=='0'
 proofs.append(dict(stage='idle_missing_target',source_ids=before_ids,target_absent=True,target_query=idle_target_query,checkpoint=state()['checkpoint_ts'],rows=data(True)))
 passed('an idle Source table without a target does not block actual later CREATE and exact DML delivery for other selected tables')

 feed('POST','/main/pause',{});paused_cp=state()['checkpoint_ts']
 config_before=feed('GET','/main')['config']
 replacement=dict(force_replicate=True,memory_quota=8<<20,filter=dict(rules=[db+'.*']),mounter=dict(worker_num=32))
 feed('PUT','/main',dict(replica_config=replacement))
 assert feed('GET','/main')['config']['mounter']['worker_num']==32 and state()['checkpoint_ts']==paused_cp
 c.sql(f'UPDATE `{db}`.t SET val=11 WHERE id=1');feed('POST','/main/resume',{});exact()
 proofs.append(dict(stage='inactive_mounter_replaced',before=config_before,config=feed('GET','/main')['config'],paused_checkpoint=paused_cp,checkpoint=state()['checkpoint_ts'],rows=data(True)))
 passed('classic native query names resolve to default while stopped SQL replacement retains inactive mounter32 and later real DML remains exact')
 second_port=c.port+1;second_log=(c.run/'second-server.log').open('x')
 second_env=c.base.copy()
 second=subprocess.Popen([str(binary),'server','--listen',f'127.0.0.1:{second_port}','--data-dir',str(c.run/'second-state'),'--cluster-id',c.cdc_cluster],env=second_env,stdout=second_log,stderr=second_log);c.servers.append((second,second_log))
 def joined():
  assert second.poll() is None
  try:return status(second_port)['pid']==second.pid and len(request('GET','/api/v2/captures')['items'])==2
  except (OSError,urllib.error.URLError):return False
 c.wait(joined,'second SQL capture joins',attempts=1200)
 before_members=members();before_status=[status(at) for at in [c.port,second_port]];before_captures=registrations(before_members)
 assert before_status[0]['is_owner'] and not before_status[1]['is_owner'] and len(before_captures)==2
 proofs.append(dict(stage='joined',members=before_members,status=before_status))
 passed('second capture joins and keeps its independent process and registration')
 assert request('GET','/api/v2/changefeeds/main?keyspace=another-name',at=second_port)['keyspace']=='default'
 legacy_error=request('GET','/api/rust/changefeeds/main?keyspace=another-name',expected=400)
 assert 'only keyspace=default' in legacy_error['error_msg']
 passed('native classic aliases work through a follower and the internal Rust API still enforces its explicit default-keyspace guard')
 lifecycle=[]
 for at in [c.port,second_port]:
  for method,suffix in [('POST','/pause'),('POST','/resume'),('PUT','')]:
   path='/changefeeds/missing-lifecycle'+suffix
   native_error=request(method,'/api/v2'+path+'?keyspace=keyspace1',{},at=at,expected=400)
   assert native_error['error_code']=='CDC:ErrChangeFeedNotExists' and 'missing-lifecycle' in native_error['error_msg'],native_error
   rust_error=request(method,'/api/rust'+path,{},at=at,expected=404)
   assert rust_error['error_code']=='CDC:Err404',rust_error
   lifecycle.append(dict(port=at,method=method,suffix=suffix,native=native_error,rust=rust_error))
 proofs.append(dict(stage='missing_lifecycle',requests=lifecycle,main_state=state()['state'],rows=data(True)))
 passed('missing Native pause, resume and update return RFC400 through owner and follower while the internal Rust lifecycle API retains404 and the live SQL feed remains exact')
 invalid_ids=[]
 for at in [c.port,second_port]:
  for method,suffix in [('POST','/pause'),('POST','/resume'),('PUT','')]:
   error=request(method,'/api/v2/changefeeds/bad%20id'+suffix+'?keyspace=keyspace1',{},at=at,expected=400)
   assert error['error_code']=='CDC:ErrAPIInvalidParam',error
   invalid_ids.append(dict(port=at,method=method,suffix=suffix,error=error))
 proofs.append(dict(stage='invalid_lifecycle_ids',requests=invalid_ids))
 passed('Native lifecycle handlers reject invalid IDs with APIInvalidParam before any state mutation on both captures')

 invalid=[]
 for scheme,protocol in [('kafka','simple'),('pulsar','canal-json')]:
  selected=dict(force_replicate=True,memory_quota=8<<20,filter=dict(rules=[db+'.*']),sink=dict(dispatchers=[dict(matcher=[db+'.*'],partition='columns',columns=['a.b'])]))
  body=dict(changefeed_id='invalid-'+scheme,sink_uri=f'{scheme}://127.0.0.1:9/events?protocol={protocol}',replica_config=selected)
  error=request('POST','/api/v2/changefeeds?keyspace=keyspace1',body,at=second_port,expected=500)
  assert error['error_code']=='CDC:ErrDispatcherFailed' and 'columns not found' in error['error_msg'] and 'a.b' in error['error_msg'],error
  request('GET','/api/v2/changefeeds/invalid-'+scheme+'?keyspace=keyspace1',expected=400)
  invalid.append(dict(scheme=scheme,error=error))
  passed(scheme+' admission verifies actual Source columns before constructing an unavailable sink and does not persist a failed feed')
 feed('POST',body=dict(changefeed_id='admission',sink_uri='blackhole://',replica_config=dict(force_replicate=True,memory_quota=8<<20,filter=dict(rules=[db+'.*']))))
 feed('POST','/admission/pause',{});before_admission=feed('GET','/admission')
 error=request('PUT','/api/v2/changefeeds/admission?keyspace=keyspace1',dict(sink_uri='kafka://127.0.0.1:9/events?protocol=simple',replica_config=dict(force_replicate=True,memory_quota=8<<20,filter=dict(rules=[db+'.*']),sink=dict(dispatchers=[dict(matcher=[db+'.*'],partition='columns',columns=['a.b'])]))),at=second_port,expected=400)
 assert 'ErrDispatcherFailed' in error['error_msg'],error
 after_admission=feed('GET','/admission');assert before_admission['config']==after_admission['config'] and before_admission['sink_uri']==after_admission['sink_uri'] and before_admission['checkpoint_ts']==after_admission['checkpoint_ts']
 passed('rejected blackhole sink replacement validates real dispatcher columns at its durable boundary and leaves URI, config and checkpoint unchanged')
 metadata_payload=dict(changefeed_id='metadata-probe',sink_uri='kafka://127.0.0.1:9/events?protocol=avro',replica_config=dict(force_replicate=True,memory_quota=8<<20,filter=dict(rules=[db+'.*']),sink=dict(kafka_config=dict(glue_schema_registry_config=dict(region='us-west-1',registry_name='ticdc-test')))))
 metadata_error=request('POST','/api/v2/changefeeds?keyspace=keyspace1',metadata_payload,at=second_port,expected=400)
 assert metadata_error['error_code']=='CDC:ErrSinkURIInvalid' and 'ErrNewKafkaSink' in metadata_error['error_msg'],metadata_error
 request('GET','/api/v2/changefeeds/metadata-probe?keyspace=keyspace1',expected=400)
 passed('Kafka metadata admission returns the actual unavailable-broker failure before unsupported encoder execution checks and persists no feed')
 feed('DELETE','/admission');assert [x['id'] for x in feed('GET')['items']]==['main']
 c.sql(f'UPDATE `{db}`.t SET val=21 WHERE id=2');exact()
 proofs.append(dict(stage='http_admission',invalid_creates=invalid,rejected_update=error,config_before=before_admission['config'],config_after=after_admission['config'],checkpoint_before=before_admission['checkpoint_ts'],checkpoint_after=after_admission['checkpoint_ts'],metadata_error=metadata_error,legacy_error=legacy_error,rows=data(True),checkpoint=state()['checkpoint_ts']))
 passed('failed sink admissions and their removal preserve the active SQL feed and subsequent exact Source delivery')
 rounds=[]
 def handoff(path,request_at,old_port,new_port,expected,headers=None):
  prior=members();sessions_before=sql_sessions();cp_before=state()['checkpoint_ts']
  assert request('POST',path,{},at=request_at,expected=expected,headers=headers)=={}
  clocks=[]
  for at in [c.port,second_port]:
   value=request('POST','/api/v2/tso',dict(pd_addrs=['http://127.0.0.1:1']),at=at)
   clock=(value['timestamp']<<18)+value['logic_time'];assert clock>=cp_before,(value,cp_before)
   clocks.append(dict(port=at,value=value,tso=clock,pd_hint_ignored=True))

  def elected():
   assert first.poll() is None and second.poll() is None
   return status(new_port)['is_owner'] and not status(old_port)['is_owner']
  c.wait(elected,'resignation elects the other live SQL coordinator',attempts=1800)
  exact();after=members();after_status=[status(at) for at in [c.port,second_port]];after_sessions=sql_sessions()
  assert registrations(after)==before_captures
  assert [x['pid'] for x in after_status]==[x['pid'] for x in before_status]
  assert int(owner(after)['create_revision'])>int(owner(prior)['create_revision'])
  assert state()['checkpoint_ts']>=cp_before
  assert max(x['epoch'] for x in after_sessions)>max(x['epoch'] for x in sessions_before)
  rounds.append(dict(tso_after_resign=clocks,path=path,requested_port=request_at,old_port=old_port,new_port=new_port,status_code=expected,headers=headers,members_before=prior,members_after=after,status=after_status,checkpoint_before=cp_before,checkpoint_after=state()['checkpoint_ts'],sessions_before=sessions_before,sessions_after=after_sessions,rows=data(True)))
 handoff('/api/v1/owner/resign',second_port,c.port,second_port,202)
 passed('v1 request forwarded through a follower returns202 only after actual ownership changes, preserving SQL data and capture identities')
 c.sql(f'TRUNCATE TABLE `{db}`.t;INSERT INTO `{db}`.t VALUES(3,30),(4,40);UPDATE `{db}`.w SET n=n+1;INSERT INTO `{db}`.w VALUES'+','.join('(8,8)' for _ in range(5)))
 exact();truncated_ids=source_ids();assert truncated_ids['t']!=before_ids['t'] and truncated_ids['w']==before_ids['w']
 assert data(True)=='3\t30\n4\t40\n8\t7\t40\n8\t8\t5'
 proofs.append(dict(stage='truncated',source_ids=truncated_ids,rows=data(True),checkpoint=state()['checkpoint_ts']))
 passed('TRUNCATE changes the real Source physical ID and the successor delivers only the new keyed rows while preserving weak-row multiplicities')
 handoff('/api/v1/owner/resign',c.port,second_port,c.port,202)
 passed('a second forwarded v1 resignation returns ownership to the first process with a higher SQL epoch and exact data')
 c.sql(f'ALTER TABLE `{db}`.t ADD COLUMN extra INT DEFAULT 9;INSERT INTO `{db}`.t VALUES(5,50,11);UPDATE `{db}`.t SET val=31 WHERE id=3')
 exact();assert c.sql(f'SELECT * FROM `{db}`.t ORDER BY id',True)=='3\t31\t9\n4\t40\t9\n5\t50\t11'
 passed('DDL and subsequent inserts and updates use the new schema after ownership returns to the original capture')
 handoff('/api/v2/owner/resign',second_port,c.port,second_port,202,{'from-ticdc-api-v1':'true'})
 handoff('/api/v2/owner/resign',c.port,second_port,c.port,200)
 c.sql(f'INSERT INTO `{db}`.t VALUES(6,60,12);INSERT INTO `{db}`.w VALUES(9,9),(9,9)');exact()
 proofs.append(dict(stage='all_handoffs',rounds=rounds,final_status=[status(at) for at in [c.port,second_port]],checkpoint=state()['checkpoint_ts']))
 passed('v2 native v1-header compatibility returns202 and ordinary v2 returns200 through the same real SQL handoff queue; later DML remains exact')
 assert all(len(row['tso_after_resign'])==2 for row in rounds)
 passed('both live captures allocate real Source TSO immediately after every resignation while ignoring request PD hints and without waiting for coordinator initialization')
 for down,prefix in [(False,'source'),(True,'target')]:
  export(prefix+'_t',f'SELECT * FROM `{db}`.t ORDER BY id',down)
  export(prefix+'_w',f'SELECT n,marker,COUNT(*) FROM `{db}`.w GROUP BY n,marker ORDER BY n,marker',down)
  export(prefix+'_schema',f"SELECT column_name,column_default FROM information_schema.columns WHERE table_schema='{db}' AND table_name='t' ORDER BY ordinal_position",down)
 export('source_ids',f"SELECT table_name,tidb_table_id FROM information_schema.tables WHERE table_schema='{db}' ORDER BY table_name")
 export('source_control_schema',"SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='tidb_cdc'")
 assert c.sql("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='tidb_cdc'")=='0'
 feed('DELETE','/main');assert data()==data(True)
 assert c.sql("SELECT COUNT(*) FROM tidb_cdc.checkpoints",True)=='0'
 passed('removal cleans feed checkpoints and retains exact user data; independent Source and Target exports and schemas are saved without Source control-schema writes')
 feed('POST',body=dict(changefeed_id='missing',sink_uri=c.base['DOWNSTREAM'],replica_config=dict(filter=dict(rules=[db+'.idle']))))
 idle_anchor=int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
 c.wait(lambda:feed('GET','/missing')['checkpoint_ts']>=idle_anchor,'idle missing target advances without inventing target DDL',attempts=1200)
 idle_cp=feed('GET','/missing')['checkpoint_ts']
 commit=int(json.loads(c.sql(f'BEGIN;INSERT INTO `{db}`.idle VALUES(1,99);COMMIT;SELECT @@tidb_last_txn_info'))['commit_ts'])
 c.wait(lambda:feed('GET','/missing')['state']=='failed','first actual DML requires a real matching target table',attempts=1200)
 failed=feed('GET','/missing')
 assert 'target must be an InnoDB table' in json.dumps(failed) and 'DML target schema' in json.dumps(failed),failed
 durable=int(c.sql("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=UNHEX('"+c.key('missing').encode().hex()+"')",True))
 assert idle_cp<=durable<commit and failed['checkpoint_ts']<commit and c.sql(idle_target_query,True)=='0'
 proofs.append(dict(stage='missing_target_dml_rejected',idle_checkpoint=idle_cp,source_commit_ts=commit,durable_checkpoint=durable,failed=failed,target_absent=True,target_query=idle_target_query))
 export('source_idle',f'SELECT id,val FROM `{db}`.idle ORDER BY id')
 export('target_idle_absent',idle_target_query,True)
 feed('DELETE','/missing');assert c.sql("SELECT COUNT(*) FROM tidb_cdc.checkpoints",True)=='0'
 passed('actual DML to the missing baseline target fails before its commit checkpoint and does not create or acknowledge target data')
 completed=True
finally:
 c.cleanup()
 value=dict(completed=completed,checks=checks,proofs=proofs,exports=exports,binary=ref(binary),tests=ref(tests),binary_unchanged=sha(binary)==digest,owned_processes_stopped=all(p.poll() is not None for p,_ in c.servers),backend='mysql' if c.is_mysql else 'tidb',full_goal_complete=False,at=time.time())
 (c.run/'verification.json').write_text(json.dumps(value,indent=2)+'\n')
 print('OWNER_RESIGN_RECEIPT',c.run/'verification.json',completed,flush=True)
