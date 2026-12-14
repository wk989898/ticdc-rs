#!/usr/bin/env python3
"""Real native redo SQL replay across captures.

Exercises phase receipts across split, merge, lost acknowledgements and takeover.
"""
from pathlib import Path
import base64,copy,hashlib,json,os,re,sqlite3,subprocess,time,urllib.error,urllib.request,urllib.parse,uuid
import atexit
import control_test as c
import shared_sql_target as target
atexit.unregister(target.stop)
source=int(os.environ.get('REDO_SPANS_SOURCE_OFFSET','0'))
c.up_port=4000+source;c.base.update(UPSTREAM=f'mysql://root@127.0.0.1:{c.up_port}',PD=f'http://127.0.0.1:{2379+source}',STATUS=f'http://127.0.0.1:{10080+source}')
binary=Path(os.environ['REDO_SQL_RANGES_BINARY']).resolve()
inject=os.environ.get('REDO_SQL_RANGE_INJECT')=='1'
native=os.environ.get('REDO_NATIVE_SCHEDULER_TEST')=='1'
force_route=os.environ.get('REDO_FORCE_ROUTING_TEST')=='1'
assert not force_route or native
def sha(p):
 with Path(p).open('rb')as f:return hashlib.file_digest(f,'sha256').hexdigest()
def ref(p):return dict(path=str(p),sha256=sha(p))
digest=sha(binary);checks=[];proofs=[];resources=[];at=c.port;archive=None;archive_uri=None;store=None
storage=(c.run/'archive').as_uri()
if os.environ.get('REDO_RANGE_S3')=='1':
 from s3_test import Storage
 store=Storage(os.environ['S3_TEST_ENDPOINT'],os.environ['S3_TEST_BUCKET'],os.environ['AWS_ACCESS_KEY_ID'],os.environ['AWS_SECRET_ACCESS_KEY']);storage=store.uri('range-writers/'+c.run.name)
receipt=dict(completed=False,force_routing=force_route,full_goal_complete=False,binary=ref(binary),driver=ref(__file__),checks=checks,proofs=proofs,native_scheduler=native,scope='native redo source/log and SQL dispatchers, independent layouts, phase receipts and standalone SQL admission')
db='rsp_'+hashlib.sha256(c.run.name.encode()).hexdigest()[:12]
target_db=db+'_dst' if force_route else db
def fixture_sql(query,down=False):
 # These are the three controlled fixture relations. Source statements and
 # metadata queries retain their original namespace.
 if down and force_route:
  for name in ['w','t','s']:
   query=query.replace(f'{db}.{name}',f'{target_db}.{name}_routed')
 return c.sql(query,down)

def request(method,path,body=None,port=None,expected=200):
 req=urllib.request.Request(f'http://127.0.0.1:{at if port is None else port}'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
 try:response=urllib.request.urlopen(req,timeout=45)
 except urllib.error.HTTPError as e:response=e
 with response:
  raw=response.read()
  try:value=json.loads(raw)
  except ValueError:value=dict(error=raw.decode())
  assert response.status==expected,(path,response.status,value,c.run);return value

def state():
 v=request('GET','/api/v2/changefeeds/main');assert v['state']!='failed',(v,c.run);return v

def wait(fn,message,attempts=1800):
 def ready():state();return fn()
 c.wait(ready,message,attempts=attempts)
def check(message):checks.append(message);print('PASS: redo SQL ranges',message,flush=True)
def now():return int(fixture_sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
def metadata():
 if store is not None:v=store.meta(archive_uri)
 else:
  assert archive is not None and (archive/'archive.sqlite').is_file()
  with sqlite3.connect(archive/'archive.sqlite',timeout=10)as dbx:v=json.loads(dbx.execute('SELECT json FROM state').fetchone()[0])
 assert v['checkpoint']<=v['resolved']and v['capture']['source_ts']==v['resolved'],v
 return v

def caught():
 t=now();wait(lambda:state()['checkpoint_ts']>=t,'SQL replay catches complete prefix')
def rows(down=False):return fixture_sql(f'SELECT n,marker FROM {db}.w ORDER BY n,marker;SELECT id,n FROM {db}.t ORDER BY id'+(f';SELECT id,n FROM {db}.s ORDER BY id'if native else''),down)
def layout():return request('GET','/api/rust/changefeeds/main/replay-spans')
def put(parts,revision=None,expected=200):
 rev=layout()['revision']if revision is None else revision
 return request('PUT','/api/rust/changefeeds/main/replay-spans',dict(revision=rev,table_id=table,spans=parts),expected=expected)
def comparable(raw):
 result=b''
 while len(raw)>=8:result+=raw[:8]+b'\xff';raw=raw[8:]
 pad=8-len(raw);return list(result+raw+b'\0'*pad+bytes([255-pad]))
def part(start,end,capture):return dict(id=str(uuid.uuid4()),capture=capture,span=dict(table_id=table,start=start,end=end))
def spawn(port,directory,owner=False):
 if owner:return c.launch(directory=directory,at=port,binary=binary)
 log=open(c.run/f'server-{len(c.servers)}.log','a');p=subprocess.Popen([str(binary),'server','--listen',f'127.0.0.1:{port}','--data-dir',str(directory),'--cluster-id',c.cdc_cluster],env=c.base,stdout=log,stderr=log);c.servers.append((p,log))
 def ready():
  assert p.poll()is None,c.run
  try:return request('GET','/api/v2/status',port=port)['pid']==p.pid
  except OSError:return False
 c.wait(ready,'additional capture starts');return p

def retain_mysql():
 cid=target.cid
 if cid is None:return
 running=subprocess.check_output(['docker','inspect','--format','{{.State.Running}}',cid],text=True).strip()
 if running!='true':
  subprocess.run(['docker','start',cid],check=True,stdout=subprocess.DEVNULL)
  def ready():
   try:return fixture_sql('SELECT 1',True)=='1'
   except AssertionError:return False
  c.wait(ready,'owned MySQL starts for retained backup')
 log=c.run/'mysql-retained.log';dump=c.run/'mysql-retained.sql'
 with log.open('w')as f:subprocess.run(['docker','logs',cid],stdout=f,stderr=subprocess.STDOUT,check=True)
 with dump.open('w')as f:
  result=subprocess.run(['docker','exec',cid,'mysqldump','-uroot','-pticdc-rs-demo','--all-databases','--single-transaction','--routines','--events','--triggers','--hex-blob','--set-gtid-purged=OFF'],stdout=f,stderr=subprocess.PIPE,timeout=120)
 assert result.returncode==0,result.stderr
 receipt['mysql_archive']=dict(container=cid,dump=ref(dump),logs=ref(log))

def target_identity():
 if c.is_mysql:return dict(backend='MySQL',container=target.cid)
 with urllib.request.urlopen(f'http://127.0.0.1:{2379+c.offset}/pd/api/v1/cluster',timeout=10)as response:cluster=json.load(response)
 return dict(backend='TiDB',cluster_id=cluster['id'],cluster_pids=[p.pid for p,_ in target.cluster])

def retain_tidb():
 # Export with explicit target identifiers, independently of fixture_sql's
 # relation projection. Raw PD/TiKV data is retained after shutdown as well.
 if target.proc is None or target.proc.poll()is not None:
  receipt['tidb_export']=dict(completed=False,reason='SQL endpoint unavailable; raw cluster data retained')
  return
 queries={
  'w':f'SELECT * FROM `{target_db}`.`'+('w_routed'if force_route else'w')+'` ORDER BY n,marker',
  't':f'SELECT * FROM `{target_db}`.`'+('t_routed'if force_route else't')+'` ORDER BY id',
  'source_namespace':f"SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='{db}'",
  'metadata':"SELECT 'redo_checkpoints',COUNT(*) FROM tidb_cdc.redo_checkpoints UNION ALL SELECT 'redo_pending',COUNT(*) FROM tidb_cdc.redo_pending UNION ALL SELECT 'redo_range_progress',COUNT(*) FROM tidb_cdc.redo_range_progress",
  'version':'SELECT VERSION()',
  'fast_reorg':"SHOW GLOBAL VARIABLES LIKE 'tidb_ddl_enable_fast_reorg'",
  'physical_ids':f"SELECT table_name,tidb_table_id FROM information_schema.tables WHERE table_schema='{target_db}' ORDER BY table_name",
 }
 if native:queries['s']=f'SELECT * FROM `{target_db}`.`'+('s_routed'if force_route else's')+'` ORDER BY id'
 exports={}
 for name,query in queries.items():
  path=c.run/f'tidb-retained-{name}.tsv'
  result=subprocess.run(['mysql','--default-character-set=utf8mb4','--protocol=tcp','-h127.0.0.1',f'-P{c.down_port}','-uroot','-NB','-e',query],env=dict(os.environ,MYSQL_PWD=''),text=True,capture_output=True,timeout=30)
  assert result.returncode==0,(query,result.stderr)
  path.write_text(result.stdout);exports[name]=dict(query=query,**ref(path))
 schemas={}
 for name in ['w','t']+(['s']if native else[]):
  table_name=name+'_routed'if force_route else name
  path=c.run/f'tidb-retained-schema-{name}.tsv';query=f'SHOW CREATE TABLE `{target_db}`.`{table_name}`'
  path.write_text(c.sql(query,True)+'\n');schemas[name]=dict(query=query,**ref(path))
 receipt['tidb_export']=dict(completed=True,identity=target_identity(),tables=exports,schemas=schemas)

def commits(port):
 return request('GET','/api/rust/redo/replay/sessions',port=port)['committed']
def hold(port,phase):
 point='ticdc-rs/redo/AfterRange'+phase+'Commit'
 request('POST','/debug/failpoints',dict(name=point,expr='pause'),port=port)
 return point
def unhold(port,point):request('DELETE','/debug/failpoints',dict(name=point),port=port)
def pending(port,phase,after):
 return next((v for v in reversed(commits(port))if v['phase']==phase and v['ts']>after and v['rows']>0),None)
def receipts():
 return fixture_sql('SELECT HEX(span),table_id,ts,deleted_ts FROM tidb_cdc.redo_range_progress ORDER BY span',True)
def plan_value():
 key=f'/tidb/ticdc-rs/{c.cdc_cluster}/maintainers/'+hashlib.sha256((replay_feed+'/source-spans').encode()).hexdigest()
 req=urllib.request.Request(c.base['PD']+'/v3/kv/range',data=json.dumps(dict(key=base64.b64encode(key.encode()).decode())).encode(),headers={'Content-Type':'application/json'})
 with urllib.request.urlopen(req,timeout=10)as response:v=json.load(response)
 return json.loads(base64.b64decode(v['kvs'][0]['value']))

def native_plan(mode):return request('GET','/api/rust/changefeeds/main/'+('source-spans'if mode else'replay-spans'))
def native_count(mode):return request('GET',f'/api/v2/changefeeds/main/get_dispatcher_count?mode={mode}')['count']
def native_parts(mode,table):return native_plan(mode)['plan']['tables'][str(table)]['spans']
def native_ready(mode):
 expected=1+sum(len(l['spans'])for l in native_plan(mode)['plan']['tables'].values())
 return native_count(mode)==expected
def native_action(mode,table,action,target=None):
 path=f'/api/v2/changefeeds/main/{action}?tableID={table}&mode={mode}'
 if target is not None:path+='&targetNodeID='+target
 return request('POST',path)
def native_checks(table,first_id,second_id,second_port):
 for mode in [0,1]:wait(lambda:native_ready(mode),'native execution objects on both captures')
 assert len(native_parts(0,table))>=2 and len(native_parts(1,table))>=2
 actors=[request('GET','/api/rust/redo/dispatchers',port=p)for p in [at,second_port]]
 proofs.append(dict(stage='native_auto',sql=native_plan(0),redo=native_plan(1),actors=actors,counts=[native_count(0),native_count(1)]))
 fixture_sql(f'INSERT INTO {db}.s VALUES'+('(1,100),(30000,200),(60000,300),(99000,400)'if force_route else'(1,1),(30000,1),(60000,1),(99000,1)'));caught()
 check('native across-node configuration automatically creates executable log and SQL ranges from real PD Regions, including idle-table inventory')
 third_port=at+2;third=spawn(third_port,c.run/'node3')
 third_id=next(v['id']for v in request('GET','/api/v2/captures')['items']if v['address'].endswith(':'+str(third_port)))
 wait(lambda:all(any(r['capture']==third_id for l in native_plan(mode)['plan']['tables'].values()for r in l['spans'])and native_ready(mode)for mode in [0,1]),'new capture receives source and SQL execution objects automatically')
 fixture_sql(f'UPDATE {db}.w SET n=n+1');caught();assert rows()==rows(True)
 assert any(v['segment']['capture']==third_id and v['acknowledged']for v in request('GET','/api/rust/redo/writes',port=third_port)['writes'])
 assert any(v['phase']=='insert'and v['rows']>0 for v in commits(third_port))
 proofs.append(dict(stage='native_join',capture=third_id,sql=native_plan(0),redo=native_plan(1),commits=commits(third_port)))
 c.stop(third,crash=True)
 wait(lambda:all(all(r['capture']!=third_id for l in native_plan(mode)['plan']['tables'].values()for r in l['spans'])and native_ready(mode)for mode in [0,1]),'lost joined capture repairs both execution planes')
 put(parts);caught()
 check('membership changes rebalance executable source and SQL queues onto a joined capture and repair them after loss, with exact duplicate multiplicities')
 sql=native_plan(0);native_action(1,table,'move_split_table',second_id)
 wait(lambda:all(r['capture']==second_id for r in native_parts(1,table))and native_ready(1),'redo-only move installs fresh source execution objects')
 if force_route and inject:
  after=native_plan(0);assert after['plan']['tables'][str(table)]==sql['plan']['tables'][str(table)]
  proofs.append(dict(stage='source_move_preserves_sql_table',table=table,before=sql,after=after))
 else:assert native_plan(0)==sql
 fixture_sql(f'UPDATE {db}.s SET n=n+1');caught();assert rows()==rows(True)
 history=request('GET','/api/rust/redo/writes',port=second_port)['writes'];assert any(v['assignment']['table']==table and v['segment']['capture']==second_id and v['acknowledged']for v in history),history
 check('native mode 1 moves actual native log writes while preserving the independent SQL layout')
 source=native_plan(1);native_action(0,table,'move_split_table',first_id);caught()
 wait(lambda:native_ready(0),'SQL execution objects after native move')
 if force_route and inject:
  after=native_plan(1);assert after['plan']['tables'][str(table)]==source['plan']['tables'][str(table)]
  proofs.append(dict(stage='sql_move_preserves_source_table',table=table,before=source,after=after))
 else:assert native_plan(1)==source
 fixture_sql(f'UPDATE {db}.s SET n=n+1');caught();assert rows()==rows(True)
 assert any(v['range']['table']==table and v['phase']=='insert'and v['rows']>0 for v in commits(at))
 check('native mode 0 moves actual SQL commits and drains old SQL sessions without changing source-log placement')
 row_id=int(fixture_sql(f'SELECT MIN(id) FROM {db}.s'))
 fixture_sql(f'UPDATE {db}.s SET n=n+1 WHERE id={row_id}');caught();assert rows()==rows(True)
 revision=native_plan(0)['revision']
 inventory=[item for port in [at,second_port]for item in request('GET','/api/rust/redo/dispatchers',port=port)['items']if item['kind']=='replay'and item['shape']['table']==table and item['layout_revision']==revision]
 assert any(item.get('sql_connection_reuses',0)>0 for item in inventory),inventory
 def range_connections():
  return int(fixture_sql("SELECT COUNT(DISTINCT c.session_id) FROM tidb_cdc.worker_connections c JOIN information_schema.PROCESSLIST p ON p.ID=c.session_id WHERE LOCATE('/replay-span/',CAST(c.feed AS CHAR))>0",True))
 hot=range_connections();assert hot<=2,hot
 c.wait(lambda:range_connections()==0,'idle SQL range sockets close after the cache lifetime',attempts=100)
 proofs.append(dict(stage='reused_sql_connections',actors=inventory,hot_connections=hot,idle_connections=range_connections()))
 check('fenced SQL range phases reuse a claimed connection, retain at most one idle socket per feed and capture, and close idle sockets while exact row values remain intact')
 for mode in [0,1]:
  before=copy.deepcopy(native_parts(mode,table));before_ids={r['id']for r in before}
  assert len(before_ids)>=2
  native_action(mode,table,'merge_table')
  def retired():
   parts=native_parts(mode,table)
   return len(before_ids-{r['id']for r in parts})>=2 and native_ready(mode)
  wait(retired,'native merge retires the selected parents and installs its resulting geometry')
  proofs.append(dict(stage='native_manual_merge',mode=mode,before=before,after=copy.deepcopy(native_parts(mode,table)),actors=[request('GET','/api/rust/redo/dispatchers',port=p)for p in [at,second_port]]))
  native_action(mode,table,'split_table_by_region_count');wait(lambda:len(native_parts(mode,table))>=2 and native_ready(mode),'native split or an already split automatic replacement has real execution queues')
 fixture_sql(f'UPDATE {db}.s SET n=n+1');caught();assert rows()==rows(True)
 check('both native modes merge and split real execution queues while all source rows retain exact SQL values')

try:
 assert c.is_mysql or os.environ.get('SQL_TARGET_TIKV')=='1','TiDB target must use real private TiKV'
 target.start();receipt.update(backend='MySQL'if c.is_mysql else'TiDB',real_tikv_source=True,target_identity=target_identity())
 if not c.is_mysql:
  assert 'TiDB-v8.5.8'in c.sql('SELECT VERSION()',True)
  assert c.sql("SHOW GLOBAL VARIABLES LIKE 'tidb_ddl_enable_fast_reorg'",True).endswith('ON')
  c.sql(f'CREATE DATABASE {db}_target_identity;CREATE TABLE {db}_target_identity.anchor(id INT PRIMARY KEY)',True)
 if tests_binary:=os.environ.get('REDO_SQL_RANGES_TESTS_BINARY'):
  name='redo::capture::mixed_tests::mixed_tso_publication_and_replay_keep_old_rows_before_ddl_through_failure'
  test_log=c.run/'mixed-prefix-range-recovery.log'
  with test_log.open('w')as output:
   result=subprocess.run([tests_binary,'--ignored','--exact',name,'--nocapture'],env=dict(c.base,MIXED_TEST_TARGET=c.base['DOWNSTREAM'],MIXED_TEST_PD=c.base['PD'],MIXED_TEST_STATUS=c.base['STATUS']),stdout=output,stderr=subprocess.STDOUT,timeout=120)
  assert result.returncode==0 and '1 passed; 0 failed'in test_log.read_text(),test_log
  receipt['external_rust_test']=dict(name=name,binary=ref(tests_binary),log=ref(test_log))
  check('real SQL mixed-TSO failure recovery adopts the staged central DML prefix when ranges are enabled')
  name='redo::ranges::admission::tests::root_witness_rejects_concurrent_late_probes'
  test_log=c.run/'root-witness-concurrent-probes.log'
  with test_log.open('w')as output:
   result=subprocess.run([tests_binary,'--ignored','--exact',name,'--nocapture'],env=dict(c.base,ADMISSION_TEST_TARGET=c.base['DOWNSTREAM']),stdout=output,stderr=subprocess.STDOUT,timeout=120)
  assert result.returncode==0 and '1 passed; 0 failed'in test_log.read_text(),test_log
  receipt['root_witness_test']=dict(name=name,binary=ref(tests_binary),log=ref(test_log))
  check('live SQL root accepts parallel probes and every concurrent delayed probe rejects its ended session')
 setup=f'CREATE DATABASE {db};CREATE TABLE {db}.w(n INT,marker INT DEFAULT 0);CREATE TABLE {db}.t(id INT PRIMARY KEY,n INT UNIQUE)'
 if native:setup+=f';CREATE TABLE {db}.s(id INT PRIMARY KEY,n INT'+(' UNIQUE)'if force_route else')')
 fixture_sql(setup)
 fixture_sql((f'CREATE DATABASE {target_db};'+setup.split(';',1)[1])if force_route else setup,True)
 if native:fixture_sql(f'SPLIT TABLE {db}.s BETWEEN(1)AND(100000)REGIONS 4')
 if force_route:
  fixture_sql(f'SPLIT TABLE {db}.w BY(11),(21),(31);SPLIT TABLE {db}.t BY(2),(3)')
 first=spawn(at,c.run/'state',True);second_port=at+1;second=spawn(second_port,c.run/'node2')
 caps=request('GET','/api/v2/captures')['items'];first_id=next(v['id']for v in caps if v['address'].endswith(':'+str(at)));second_id=next(v['id']for v in caps if v['address'].endswith(':'+str(second_port)))
 initial_point='ticdc-rs/redo/BeforeInitialLayoutCommit'
 if native and inject:
  for port in [at,second_port]:request('POST','/debug/failpoints',dict(name=initial_point,expr='pause'),port=port)
 config=dict(force_replicate=True,filter=dict(rules=[db+'.*']),consistent=dict(level='eventual',storage=storage,compression=os.environ.get('REDO_RANGE_COMPRESSION','none')))
 if native:config['scheduler']=dict(enable_table_across_nodes=True,region_threshold=2,region_count_per_span=2)
 if force_route:
  config['scheduler']['force_split']=True
  config['sink']=dict(dispatchers=[{'matcher':[db+'.*'],'target-schema':target_db,'target-table':'{table}_routed'}])
 request('POST','/api/v2/changefeeds',dict(changefeed_id='main',start_ts=now(),sink_uri=c.base['DOWNSTREAM']+'/?worker-count=2',replica_config=config))
 saved=json.loads((c.run/'state/changefeeds.json').read_text());archive=c.run/'archive'/saved['controller_id']/'main'/saved['feeds']['main']['generation']
 parsed=urllib.parse.urlsplit(storage);archive_uri=urllib.parse.urlunsplit(parsed._replace(path=parsed.path.rstrip('/')+f'/{saved["controller_id"]}/main/{saved["feeds"]["main"]["generation"]}'));receipt['archive_uri']=archive_uri
 def archive_ready():
  if store is not None:
   if not store.exists(archive_uri,'_ticdc_rs/control.json'):return False
  elif not (archive/'archive.sqlite').is_file():return False
  try:return bool(metadata()['capture']['catalog']['tables'])
  except (sqlite3.Error,TypeError):return False
 wait(archive_ready,'native archive initializes')
 if native and inject:
  wait(lambda:any('redo initial source layout ready'in p.read_text(errors='replace')for p in c.run.glob('*.log')),'initial Region scan reaches its commit before SQL delivery starts')
  initial_before=native_plan(1);assert not initial_before['plan']['tables'],initial_before
  initial_table=int(fixture_sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='w'"))
  native_action(1,initial_table,'move_split_table',second_id);initial_moved=native_plan(1)
  assert initial_moved['revision']>initial_before['revision']
  for port in [at,second_port]:request('DELETE','/debug/failpoints',dict(name=initial_point),port=port)
 replay_feed=layout()['replay_feed'];assert '/replay/'in replay_feed
 fixture_sql(f"INSERT INTO {db}.w(n) VALUES"+','.join(f'({i%5})'for i in range(40))+f';INSERT INTO {db}.t VALUES(1,1),(3,2)');caught();assert rows()==rows(True)
 if force_route:
  model=state();assert model['config']['scheduler']['force_split'] and not model['config']['scheduler']['enable_splittable_check'],model
  meta=metadata();assert meta['capture']['scheduler']['check_splittable'] is False,meta['capture']['scheduler']
  source_ids={name:int(fixture_sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='{name}'")) for name in ['w','t','s']}
  wait(lambda:all(len(native_parts(mode,tid))>=2 and native_ready(mode)for mode in [0,1]for tid in source_ids.values()),'forced automatic Source and SQL layouts for keyless and extra-unique tables')
  assert fixture_sql(f"SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='{db}'",True)=='0'
  target_ids=None
  if not c.is_mysql:
   target_ids={name:int(c.sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{target_db}' AND table_name='{name}_routed'",True))for name in ['w','t','s']}
   assert all(source_ids[name]!=target_ids[name]for name in source_ids),(source_ids,target_ids)
   assert meta['capture']['cluster_id']!=receipt['target_identity']['cluster_id']
  proofs.append(dict(stage='forced_routed_initial',source_db=db,target_db=target_db,target_schema_preloaded=True,source_ids=source_ids,target_physical_ids=target_ids,source=native_plan(1),sql=native_plan(0),scheduler=meta['capture']['scheduler'],table_route=meta['capture']['catalog']['table_route']))
  check('force-split creates real Source and SQL Region queues for extra-unique and force-replicated weak tables while only routed target names are created')
 if native and inject:
  if force_route:
   # A forced weak table can split and rebalance immediately after the CAS
   # retry. Prove that the winning operator's replica actually wrote data;
   # its later adaptive children need not keep the operator's destination.
   winners=initial_moved['plan']['tables'][str(initial_table)]['spans']
   history=request('GET','/api/rust/redo/writes',port=second_port)['writes']
   proofs.append(dict(stage='initial_operator_execution',winning=initial_moved,current=native_plan(1),writes=history))
   assert all(any(v['assignment']['table']==initial_table and v['assignment']['replica']==r['id'] and v['segment']['capture']==second_id and v['acknowledged']for v in history)for r in winners),history
  else:
   assert all(r['capture']==second_id for r in native_parts(1,initial_table))
  logs='\n'.join(p.read_text(errors='replace')for p in c.run.glob('*.log'))
  assert re.search(r'redo capture retry from published resolved .*assignment changed',logs),c.run
  proofs.append(dict(stage='initial_layout_race',before=initial_before,moved=initial_moved,recovered=native_plan(1),state=state()))
  check('an operator wins the initial source-layout CAS; capture retries without failing the feed, retains the move and starts SQL replay exactly once')
 table=int(fixture_sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='w'"));weak_table=table
 handles=list(map(int,fixture_sql(f'SELECT _tidb_rowid FROM {db}.w ORDER BY _tidb_rowid').splitlines()));prefix=b't'+(table^(1<<63)).to_bytes(8,'big')+b'_r';start,end=comparable(prefix),comparable(prefix[:-1]+b's');mid=comparable(prefix+(handles[20]^(1<<63)).to_bytes(8,'big'))
 parts=[part(start,mid,first_id),part(mid,end,second_id)];put(parts)
 fixture_sql(f'UPDATE {db}.w SET n=n+1');caught();assert rows()==rows(True)
 if native:
  scheduled=int(fixture_sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='s'"));native_checks(scheduled,first_id,second_id,second_port)
 for port,capture in [(at,first_id),(second_port,second_id)]:
  for phase in ['delete','insert']:assert any(v['capture']==capture and v['phase']==phase and v['rows']==20 for v in commits(port)),commits(port)
 proofs.append(dict(stage='two_captures',layout=layout(),commits=[commits(at),commits(second_port)],receipts=receipts()));check('two real captures execute both SQL phases for distinct source ranges containing identical weak rows')
 request('POST','/api/v2/changefeeds/main/pause');c.wait(lambda:state()['state']=='stopped','managed SQL replay pauses')
 before_rows=rows(True)
 offline=subprocess.run([str(binary),'redo','apply','--storage',archive_uri,'--sink-uri',c.base['DOWNSTREAM']],env=c.base,text=True,capture_output=True,timeout=45)
 offline_log=c.run/'offline-existing-ranges.log';offline_log.write_text(offline.stdout+offline.stderr)
 assert offline.returncode==0,(offline.stdout,offline.stderr)
 assert rows(True)==before_rows
 namespace=layout()['replay_feed'];admitted=fixture_sql(f"SELECT ts,deleted_ts FROM tidb_cdc.redo_range_progress WHERE feed='{namespace}' AND span='admitted-v1'",True).split();assert len(admitted)==2,admitted
 fixture_sql(f"DELETE FROM tidb_cdc.redo_range_progress WHERE feed='{namespace}' AND span='admitted-v1'",True)
 legacy=subprocess.run([str(binary),'redo','apply','--storage',archive_uri,'--sink-uri',c.base['DOWNSTREAM']],env=c.base,text=True,capture_output=True,timeout=45)
 legacy_log=c.run/'offline-legacy-ranges.log';legacy_log.write_text(legacy.stdout+legacy.stderr)
 assert legacy.returncode!=0 and 'legacy SQL range progress requires managed coordinator fencing'in legacy.stderr,(legacy.stdout,legacy.stderr)
 fixture_sql(f"INSERT INTO tidb_cdc.redo_range_progress VALUES('{namespace}','admitted-v1',0,X'',X'',{admitted[0]},{admitted[1]})",True)
 assert rows(True)==before_rows
 marker=fixture_sql("SELECT ts,deleted_ts FROM tidb_cdc.redo_range_progress WHERE span='enabled'",True);assert marker and len(marker.splitlines())==1,marker
 proofs.append(dict(stage='offline_recovery_admission',log=ref(offline_log),durable_enable_marker=marker,legacy_log=ref(legacy_log)))
 request('POST','/api/v2/changefeeds/main/resume');caught()
 check('standalone apply admits an existing distributed target under its SQL root lock and managed resume retains exact data')
 before=layout();put(parts,revision=0,expected=409);bad=copy.deepcopy(parts);bad[0]['capture']='absent-capture';put(bad,expected=400);bad=copy.deepcopy(parts);bad[1]['span']['start']=end;put(bad,expected=400);assert layout()==before
 check('stale CAS, absent targets and incomplete coverage leave the SQL topology unchanged')
 table=int(fixture_sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='t'"));pk_table=table
 pkprefix=b't'+(table^(1<<63)).to_bytes(8,'big')+b'_r';pkstart,pkend=comparable(pkprefix),comparable(pkprefix[:-1]+b's');pkmid=comparable(pkprefix+(2^(1<<63)).to_bytes(8,'big'))
 put([part(pkstart,pkmid,first_id),part(pkmid,pkend,second_id)])
 fixture_sql(f'BEGIN;UPDATE {db}.t SET n=0 WHERE id=1;UPDATE {db}.t SET n=1 WHERE id=3;UPDATE {db}.t SET n=2 WHERE id=1;COMMIT');caught();assert rows()==rows(True)
 check('a unique-key swap across SQL ranges waits for every delete before either insert phase can finish')
 table=weak_table
 if inject:
  point=hold(second_port,'Delete');old=state()['checkpoint_ts'];fixture_sql(f'UPDATE {db}.w SET n=n+1')
  wait(lambda:pending(second_port,'delete',old),'delete receipt exists before SQL root session dies')
  meta=metadata();root_lock='ticdc-redo-'+meta['id'];owner=meta['capture']['owner']
  reported_owner=fixture_sql(f"SELECT IS_USED_LOCK('{root_lock}')",True)
  root_id=fixture_sql(f"SELECT s.session_id FROM tidb_cdc.worker_sessions s JOIN tidb_cdc.worker_connections c ON s.feed=c.feed AND s.token=c.token AND s.session_id=c.session_id WHERE s.feed='{owner}'",True)
  assert root_id.isdigit()and int(root_id)>0,root_id
  assert fixture_sql(f"SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID={root_id}",True)=='1'
  assert reported_owner==root_id if c.is_mysql else reported_owner=='1'
  fixture_sql('KILL CONNECTION '+root_id,True)
  c.wait(lambda:fixture_sql(f"SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID={root_id}",True)=='0'and fixture_sql(f"SELECT IS_USED_LOCK('{root_lock}')",True)=='NULL','actual root SQL session and advisory lock end before standalone admission')
  proofs.append(dict(stage='root_session_terminated',owner=owner,physical_session_id=int(root_id),reported_advisory_owner=reported_owner,root_lock=root_lock,session_gone=True,root_lock_released=True))
  recovery=subprocess.run([str(binary),'redo','apply','--storage',archive_uri,'--sink-uri',c.base['DOWNSTREAM']],env=c.base,text=True,capture_output=True,timeout=90)
  recovered=c.run/'offline-partial-delete-recovery.log';recovered.write_text(recovery.stdout+recovery.stderr);assert recovery.returncode==0,(recovery.stdout,recovery.stderr)
  assert rows()==rows(True)and fixture_sql(f'SELECT COUNT(*) FROM {db}.w',True)=='40'
  unhold(second_port,point);caught();fixture_sql(f'UPDATE {db}.w SET n=n+1');caught();assert rows()==rows(True)
  proofs.append(dict(stage='standalone_after_root_loss',root_connection=root_id,log=ref(recovered),receipts=receipts()))
  check('standalone SQL admission drains a live range after root-session loss, preserves 40 duplicate rows from partial deletes, and managed replay resumes')
  table=weak_table;point=hold(second_port,'Delete');old=state()['checkpoint_ts'];fixture_sql(f'UPDATE {db}.w SET n=n+10')
  wait(lambda:pending(second_port,'delete',old),'range delete commits before acknowledgement');event=pending(second_port,'delete',old);assert state()['checkpoint_ts']<event['ts']
  proofs.append(dict(stage='delete_only',event=event,receipts=receipts()))
  merged=[part(start,end,first_id)];put(merged);unhold(second_port,point);caught();assert rows()==rows(True);assert fixture_sql(f'SELECT COUNT(*) FROM {db}.w',True)=='40'
  check('merging after a committed delete with a lost acknowledgement reuses old geometry receipts and preserves all 40 duplicate rows')
  point=hold(at,'Insert');old=state()['checkpoint_ts'];fixture_sql(f'UPDATE {db}.w SET n=n+1');wait(lambda:pending(at,'insert',old),'merged insert commits before acknowledgement');event=pending(at,'insert',old);assert state()['checkpoint_ts']<event['ts']
  proofs.append(dict(stage='insert_only',event=event,receipts=receipts()))
  parts=[part(start,mid,first_id),part(mid,end,second_id)];put(parts);unhold(at,point);caught();assert rows()==rows(True);assert fixture_sql(f'SELECT COUNT(*) FROM {db}.w',True)=='40'
  check('splitting after committed inserts with a lost acknowledgement does not duplicate weak rows on either new range')
  point=hold(second_port,'Insert');old=state()['checkpoint_ts'];fixture_sql(f'UPDATE {db}.w SET n=n+1');wait(lambda:pending(second_port,'insert',old),'split inserts commit before layout removal')
  table=pk_table;put(None);table=weak_table;put(None);unhold(second_port,point);caught();assert rows()==rows(True)
  if native:
   after=native_parts(0,table)
   if force_route:
    # Removing an explicit shape does not disable native automatic splitting.
    # Check retirement and complete replacement coverage, including automatic
    # children, after the lost insert acknowledgement has been recovered.
    proofs.append(dict(stage='retired_explicit_ranges',old=copy.deepcopy(parts),new=copy.deepcopy(after),checkpoint=state()['checkpoint_ts'],rows=rows(True)))
    ordered=sorted(after,key=lambda r:r['span']['start'])
    assert ordered and ordered[0]['span']['start']==start and ordered[-1]['span']['end']==end
    assert all(a['span']['end']==b['span']['start']for a,b in zip(ordered,ordered[1:]))
    assert all(v['span']['table_id']==table and v['id']not in [p['id']for p in parts]for v in ordered)
   else:assert len(after)==1 and all(v['id']not in [p['id']for p in parts]for v in after)
  else:assert layout()['plan']['tables']=={}
  check('removing explicit SQL ranges preserves durable progress and complete replacement geometry while native automatic queues resume'if force_route else'removing the last explicit SQL range keeps durable progress authoritative during central replay recovery')
  parts=[part(start,mid,first_id),part(mid,end,second_id)];put(parts);point=hold(second_port,'Delete');old=state()['checkpoint_ts'];fixture_sql(f'UPDATE {db}.w SET n=n+1');wait(lambda:pending(second_port,'delete',old),'remote delete is durable before process crash')
  c.stop(second,crash=True);caught();assert rows()==rows(True)
  repaired=layout()['plan']['tables'][str(table)]['spans'];assert all(v['capture']==first_id for v in repaired);assert [v['id']for v in repaired]==[v['id']for v in parts]
  check('SQL range process loss reassigns the same geometry and recovers a committed delete without deleting weak preimages twice')
 else:c.stop(second,crash=True)
 fixture_sql(f'ALTER TABLE {db}.w ADD COLUMN extra_col INT DEFAULT 9;UPDATE {db}.w SET n=n+1');caught();assert rows()==rows(True);assert fixture_sql(f'SELECT SUM(extra_col) FROM {db}.w',True)=='360'
 check('DDL is applied after all preceding range acknowledgements and later DML uses the new schema on every range')
 repaired=layout()['plan']['tables'][str(table)]['spans']
 before=layout();identity_before=target_identity();stopped_target=target.stop_sql()
 fixture_sql(f'INSERT INTO {db}.w(n,marker) VALUES(91,1),(91,1)');mark=now();wait(lambda:metadata()['resolved']>=mark,'independent native capture advances while SQL is offline');assert metadata()['checkpoint']<mark
 put(repaired,expected=500);assert layout()==before
 check('SQL outage leaves the SQL topology intact while native source capture advances beyond the SQL checkpoint')
 restarted_target=target.restart_sql()
 def target_ready():
  try:return fixture_sql('SELECT 1',True)=='1'
  except AssertionError:return False
 c.wait(target_ready,'owned SQL endpoint restarts');assert target_identity()==identity_before
 if not c.is_mysql:
  assert stopped_target['pid']!=restarted_target['pid'] and stopped_target['args']==restarted_target['args']
  assert c.sql("SHOW GLOBAL VARIABLES LIKE 'tidb_ddl_enable_fast_reorg'",True).endswith('ON')
 proofs.append(dict(stage='target_sql_restart',before=identity_before,after=target_identity(),stopped=stopped_target,restarted=restarted_target))
 caught();assert rows()==rows(True);assert fixture_sql(f'SELECT COUNT(*) FROM {db}.w',True)=='42'
 check('SQL restart recovers the same native archive and exact duplicate multiplicities')
 second=spawn(second_port,c.run/'node2');c.stop(first,crash=True);at=second_port;c.wait(lambda:request('GET','/api/v2/status')['is_owner'],'surviving capture becomes coordinator');caught();fixture_sql(f'UPDATE {db}.w SET n=n+1');caught();assert rows()==rows(True)
 check('coordinator takeover drains old range SQL roles and resumes both phases against the same archive')
 if force_route:
  meta=metadata();assert meta['capture']['scheduler']['check_splittable'] is False
  assert fixture_sql(f"SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='{db}'",True)=='0'
  assert fixture_sql(f"SELECT table_name FROM information_schema.tables WHERE table_schema='{target_db}' ORDER BY table_name",True)=='s_routed\nt_routed\nw_routed'
  assert source_ids=={name:int(fixture_sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='{name}'")) for name in ['w','t','s']}
  proofs.append(dict(stage='forced_routed_recovered',source_ids=source_ids,source=native_plan(1),sql=native_plan(0),scheduler=meta['capture']['scheduler'],target_rows=rows(True),metadata=meta))
  check('forced routed redo retains archived policy and Source IDs through unique-key swaps, phase recovery, DDL, SQL restart and coordinator takeover')
 request('DELETE','/api/v2/changefeeds/main');assert plan_value()['tables']=={};assert fixture_sql('SELECT COUNT(*) FROM tidb_cdc.redo_range_progress',True)=='0'
 check('feed removal clears both the replay layout and its durable SQL range receipts')
 receipt['completed']=True
finally:
 for p,_ in c.servers:
  if p.poll()is None:c.stop(p,crash=True)
 resources.extend(p for p,_ in target.cluster);resources.extend(target.retired_sql)
 if target.proc is not None:resources.append(target.proc)
 try:
  if c.is_mysql:retain_mysql()
  else:retain_tidb()
  target.stop()
 except Exception as error:receipt['backup_error']=repr(error)
 receipt.update(owned_processes_stopped=all(p.poll()is not None for p,_ in c.servers)and all(p.poll()is not None for p in resources)and target.cid is None,binary_unchanged=sha(binary)==digest)
 (c.run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Redo SQL range receipt:',c.run/'verification.json',flush=True)
 assert 'backup_error'not in receipt,receipt.get('backup_error')

