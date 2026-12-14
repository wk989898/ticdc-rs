#!/usr/bin/env python3
"""Measure stable adaptive layouts and real SQL data on three and two captures."""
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
def sha(p):
 with Path(p).open('rb')as f:return hashlib.file_digest(f,'sha256').hexdigest()
def ref(p):return dict(path=str(p),sha256=sha(p))
digest=sha(binary);checks=[];proofs=[];resources=[];at=c.port;archive=None;archive_uri=None;store=None
storage=(c.run/'archive').as_uri()
if os.environ.get('REDO_RANGE_S3')=='1':
 from s3_test import Storage
 store=Storage(os.environ['S3_TEST_ENDPOINT'],os.environ['S3_TEST_BUCKET'],os.environ['AWS_ACCESS_KEY_ID'],os.environ['AWS_SECRET_ACCESS_KEY']);storage=store.uri('range-writers/'+c.run.name)
receipt=dict(completed=False,binary=ref(binary),driver=ref(__file__),checks=checks,proofs=proofs,native_scheduler=native,scope='native redo source/log and SQL dispatchers, independent layouts, phase receipts and standalone SQL admission')
db='rsp_'+hashlib.sha256(c.run.name.encode()).hexdigest()[:12]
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
def now():return int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
def metadata():
 if store is not None:v=store.meta(archive_uri)
 else:
  assert archive is not None and (archive/'archive.sqlite').is_file()
  with sqlite3.connect(archive/'archive.sqlite',timeout=10)as dbx:v=json.loads(dbx.execute('SELECT json FROM state').fetchone()[0])
 assert v['checkpoint']<=v['resolved']and v['capture']['source_ts']==v['resolved'],v
 return v

def caught():
 t=now();wait(lambda:state()['checkpoint_ts']>=t,'SQL replay catches complete prefix')
def rows(down=False):return c.sql(f'SELECT n,marker FROM {db}.w ORDER BY n,marker;SELECT id,n FROM {db}.t ORDER BY id'+(f';SELECT id,n FROM {db}.s ORDER BY id'if native else''),down)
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
   try:return c.sql('SELECT 1',True)=='1'
   except AssertionError:return False
  c.wait(ready,'owned MySQL starts for retained backup')
 log=c.run/'mysql-retained.log';dump=c.run/'mysql-retained.sql'
 with log.open('w')as f:subprocess.run(['docker','logs',cid],stdout=f,stderr=subprocess.STDOUT,check=True)
 with dump.open('w')as f:
  result=subprocess.run(['docker','exec',cid,'mysqldump','-uroot','-pticdc-rs-demo','--all-databases','--single-transaction','--routines','--events','--triggers','--hex-blob','--set-gtid-purged=OFF'],stdout=f,stderr=subprocess.PIPE,timeout=120)
 assert result.returncode==0,result.stderr
 receipt['mysql_archive']=dict(container=cid,dump=ref(dump),logs=ref(log))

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
 return c.sql('SELECT HEX(span),table_id,ts,deleted_ts FROM tidb_cdc.redo_range_progress ORDER BY span',True)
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

redo=os.environ.get('ADAPTIVE_POLICY_REDO')=='1'
native=True
receipt['scope']='Measured Region scheduling: stable Plan and installed identities on three and two live captures, plus real SQL data; no dispatcher-count transients accepted'
ports=[at,at+1,at+2]
def policy_plan(mode):
 return request('GET','/api/rust/changefeeds/main/'+('source-spans'if mode or not redo else'replay-spans'))
def stable(nodes,limit):
 deadline=time.monotonic()+240;since={};latest={};observed=[]
 while time.monotonic()<deadline:
  state()
  for mode in ([0,1]if redo else[0]):
   value=policy_plan(mode);plan=value['plan'];wanted={r['id']:r for layout in plan['tables'].values()for r in layout['spans']}
   actual={};inventories=[]
   for port in ports[:nodes]:
    inventory=request('GET','/api/rust/redo/dispatchers'if redo else'/api/rust/dispatchers',port=port);inventories.append(inventory)
    for item in inventory.get('items'if redo else'spans',[]):
     if item.get('layout_revision')!=value['revision']:continue
     if redo and item.get('kind')!=('writer'if mode else'replay'):continue
     identity=item['shape']['replica']if redo else item['id'];actual[identity]=item
   count=native_count(mode)
   valid=len(plan['tables'])==3 and 2<len(wanted)+1<=limit and count==len(wanted)+1 and set(actual)==set(wanted)
   if valid:
    valid = len(wanted) == sum(len(layout['spans'])for layout in plan['tables'].values())
    for layout in plan['tables'].values():
     for physical in layout['physical']:
      spans=sorted([r['span']for r in layout['spans']if r['span']['table_id']==physical],key=lambda span:span['start'])
      prefix=b't'+(physical^(1<<63)).to_bytes(8,'big')
      valid=valid and bool(spans) and spans[0]['start']==comparable(prefix+b'_r')and spans[-1]['end']==comparable(prefix+b'_s')and all(a['end']==b['start']for a,b in zip(spans,spans[1:]))
    for identity,replica in wanted.items():
     item=actual[identity];span=item['shape']['span']if redo else item['span']
     valid=valid and span==replica['span']and item['capture']==replica['capture']
   observed.append(dict(at=time.time(),mode=mode,revision=value['revision'],planned=len(wanted),actual=len(actual),count=count,valid=valid))
   previous=since.get(mode)
   if valid and previous and previous[0]==value['revision']:
    latest[mode]=dict(plan=value,inventories=inventories,count=count,stable_seconds=time.monotonic()-previous[1])
   elif valid:
    since[mode]=(value['revision'],time.monotonic());latest.pop(mode,None)
   else:since.pop(mode,None);latest.pop(mode,None)
  if len(latest)==(2 if redo else 1)and all(v['stable_seconds']>=2 for v in latest.values()):
   proofs.append(dict(stage='stable_policy',live_nodes=nodes,cap=limit,modes=latest,observations=observed));return
  time.sleep(1)
 proofs.append(dict(stage='failed_policy',live_nodes=nodes,cap=limit,observations=observed))
 raise AssertionError(('adaptive layouts did not converge to real installed objects',nodes,c.run))

try:
 assert c.is_mysql
 target.start()
 setup=f'CREATE DATABASE {db};CREATE TABLE {db}.w(n INT,marker INT DEFAULT 0);CREATE TABLE {db}.t(id INT PRIMARY KEY,n INT UNIQUE);CREATE TABLE {db}.s(id INT PRIMARY KEY,n INT)'
 c.sql(setup);c.sql(setup,True);c.sql(f'SPLIT TABLE {db}.s BETWEEN(0)AND(100000)REGIONS 100')
 first=spawn(at,c.run/'state',True);second=spawn(at+1,c.run/'node2');third=spawn(at+2,c.run/'node3')
 c.wait(lambda:len(request('GET','/api/v2/captures')['items'])==3,'three captures register')
 empty_sorter_blocks=[]
 if not redo:
  # A real filesystem obstruction proves that empty prefixes never open the
  # dispatcher sorter; all three processes must still install live Actors.
  for directory in [c.run/'state',c.run/'node2',c.run/'node3']:
   blocker=directory/'dispatchers';assert not blocker.exists(),blocker
   blocker.write_bytes(b'empty range must not open a dispatcher sorter\n')
   empty_sorter_blocks.append(blocker)
 config=dict(force_replicate=True,filter=dict(rules=[db+'.*']),scheduler=dict(enable_table_across_nodes=True,region_threshold=80,region_count_per_span=10))
 if redo:config['consistent']=dict(level='eventual',storage=storage,compression='none')
 request('POST','/api/v2/changefeeds',dict(changefeed_id='main',start_ts=now(),sink_uri=c.base['DOWNSTREAM']+'/?worker-count=4',replica_config=config))
 saved=json.loads((c.run/'state/changefeeds.json').read_text())
 if redo:
  archive=c.run/'archive'/saved['controller_id']/'main'/saved['feeds']['main']['generation']
  parsed=urllib.parse.urlsplit(storage);archive_uri=urllib.parse.urlunsplit(parsed._replace(path=parsed.path.rstrip('/')+f'/{saved["controller_id"]}/main/{saved["feeds"]["main"]["generation"]}'))
 receipt.update(redo=redo,archive_uri=archive_uri if redo else None)
 if not redo:
  empty_point=now();wait(lambda:state()['checkpoint_ts']>=empty_point,'empty ranges publish the durable root checkpoint')
  logical={int(v)for v in c.sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}'").splitlines()}
  idle=[]
  def installed_empty():
   idle.clear()
   for port in ports:
    value=request('GET','/api/rust/dispatchers',port=port)
    idle.extend(a for a in value['spans']if a['feed']==c.key('main'))
   return {a['table']for a in idle}==logical and all(a['checkpoint']>=empty_point for a in idle)
  wait(installed_empty,'all empty tables retain real fenced range Actors above the root barrier')
  prefix=c.key('main')+'/dispatcher/span/'
  registered=int(c.sql(f"SELECT COUNT(*) FROM tidb_cdc.worker_sessions WHERE LEFT(feed,{len(prefix)})='{prefix}'",True))
  assert registered==0,(registered,idle,c.run)
  retained_early={}
  if os.environ.get('ADAPTIVE_DDL_BLOCK_SORTER_TEST')=='1':
   # Only the DDL writer may need a data sorter. Every other participant
   # must accept both empty SQL block actions while its sorter is obstructed.
   tid=int(c.sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='s'"))
   pause_pass=os.environ.get('ADAPTIVE_DDL_PASS_PAUSE_TEST')=='1'
   if pause_pass:stable(3,9)
   before_block=policy_plan(0);parts=before_block['plan']['tables'][str(tid)]['spans'];writer=parts[0]['capture']
   directories={request('GET','/api/rust/dispatchers',port=port)['capture_id']:directory for port,directory in zip(ports,[c.run/'state',c.run/'node2',c.run/'node3'])}
   assert len({part['capture']for part in parts})>=2,(parts,c.run)
   writer_path=directories[writer]/'dispatchers';saved=c.run/('empty-sorter-blocker-'+writer_path.parent.name+'.bin');assert writer_path.is_file()and not saved.exists()
   writer_path.rename(saved);retained_early[writer_path]=saved
   pass_point='ticdc-rs/dispatcher/BlockOrWaitBeforePass'
   if pause_pass:
    assert len(parts)>len({part['capture']for part in parts}),parts
    for port in ports:request('POST','/debug/failpoints',dict(name=pass_point,expr='pause'),port=port)
   c.sql(f'ALTER TABLE {db}.s ADD COLUMN empty_pass_probe INT DEFAULT 7')
   if pause_pass:
    wanted={part['id']for part in parts};arrived=[]
    def all_waiting():
     arrived.clear()
     for _,log in c.servers:
      for line in Path(log.name).read_text().splitlines():
       match=re.search(r'pending event get the action dispatcher=(\S+) innerAction=1 pendingEventCommitTs=(\d+)',line)
       if match and match[1]in wanted:arrived.append(dict(replica=match[1],ts=int(match[2]),line=line))
     return {item['replica']for item in arrived}==wanted
    wait(all_waiting,'every actual range reaches paused pass, including siblings on one capture')
    points={item['ts']for item in arrived};assert len(points)==1,arrived;pending_point=points.pop()
    assert int(c.metadata('main'))==pending_point-1 and state()['checkpoint_ts']<pending_point
    assert c.sql(f"SELECT ts FROM tidb_cdc.pending_ddl WHERE feed='{c.key('main')}'",True)==str(pending_point)
    assert int(c.sql(f"SELECT COUNT(*) FROM tidb_cdc.span_blocks WHERE feed='{c.key('main')}' AND ts={pending_point}",True))==len(parts)
    proofs.append(dict(stage='all_metadata_participants_paused',point=pending_point,parts=parts,arrived=copy.deepcopy(arrived)))
    check('every sibling reaches paused pass with its durable block while root remains before the DDL; no local admission queue is held through the pause')
    for port in ports:request('DELETE','/debug/failpoints',dict(name=pass_point),port=port)
   caught();assert policy_plan(0)==before_block
   assert c.sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{db}' AND table_name='s' AND column_name='empty_pass_probe' AND column_default='7'",True)=='1'
   assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.span_blocks WHERE feed='{c.key('main')}'",True)=='0'
   assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed='{c.key('main')}'",True)=='0'
   observed=[]
   for part in parts:
    if part['capture']==writer:continue
    path=directories[part['capture']]/'dispatchers';assert path.is_file()and path.read_bytes()==b'empty range must not open a dispatcher sorter\n'
    lines=[line for _,log in c.servers for line in Path(log.name).read_text().splitlines()if 'pending event get the action dispatcher='+part['id']+' innerAction=1 'in line]
    assert lines,(part,c.run);observed.extend(lines)
   proofs.append(dict(stage='empty_ddl_participants_without_sorter',writer=writer,parts=parts,pass_actions=observed,blocked_captures=sorted({part['capture']for part in parts if part['capture']!=writer})))
   check('empty DDL participants commit both SQL phases with obstructed sorter paths, then root retires the durable intent and block receipts')
  blockers=[]
  for path in empty_sorter_blocks:
   if path in retained_early:saved=retained_early[path]
   else:
    assert path.is_file()and path.read_bytes()==b'empty range must not open a dispatcher sorter\n'
    saved=c.run/('empty-sorter-blocker-'+path.parent.name+'.bin');assert not saved.exists();path.rename(saved)
   blockers.append(dict(blocked_path=str(path),retained=ref(saved)))
  proofs.append(dict(stage='empty_range_sql_free',barrier=empty_point,registered_sql_roles=registered,actors=copy.deepcopy(idle),blocked_sorters=blockers))
  check('empty resolved ranges advance real Actor and durable root checkpoints with all three dispatcher sorter paths obstructed and no per-range SQL role')
 c.sql(f'INSERT INTO {db}.w(n) VALUES(7),(7);INSERT INTO {db}.t VALUES(1,1),(2,2);INSERT INTO {db}.s(id,n) VALUES'+','.join(f'({i*1000},0)'for i in range(1,101)))
 caught()
 if not redo and os.environ.get('ADAPTIVE_DDL_BLOCK_SORTER_TEST')=='1':assert c.sql(f'SELECT COUNT(*),SUM(empty_pass_probe) FROM {db}.s',True)=='100\t700'
 stable(3,9);check('three-node geometry remains within the native upper bound with identical live execution identities for multiple samples')
 c.sql(f'UPDATE {db}.s SET n=n+1;UPDATE {db}.w SET n=n+1');caught();assert rows()==rows(True);assert c.sql(f'SELECT COUNT(*) FROM {db}.w',True)=='2'
 check('all Region ranges carry real data and preserve weak duplicate multiplicities after adaptive scheduling')
 source_feed=policy_plan(1)['source_feed']if redo else c.key('main')
 table_id=int(c.sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='s'"))
 def source_sessions():
  return sorted((value['capture_id'],item['id'])for port in ports for value in [request('GET','/api/rust/source/subscriptions',port=port)]for item in value['items']if item['feed']==source_feed and item.get('assignment')and item['assignment']['table']==table_id)
 before=source_sessions();assert before
 before_plan=policy_plan(1 if redo else 0)
 c.sql(f'ALTER TABLE {db}.s ADD COLUMN extra_col INT DEFAULT 7;RENAME TABLE {db}.s TO {db}.s_temp;ALTER TABLE {db}.s_temp MODIFY COLUMN extra_col BIGINT;RENAME TABLE {db}.s_temp TO {db}.s;UPDATE {db}.s SET extra_col=9,n=n+1')
 caught();assert rows()==rows(True);assert c.sql(f'SELECT COUNT(*),SUM(extra_col) FROM {db}.s',True)=='100\t900'
 after=source_sessions();assert before==after,(before,after,c.run)
 assert policy_plan(1 if redo else 0)==before_plan
 proofs.append(dict(stage='ddl_subscription_reuse',before=before,after=after,source_plan=before_plan))
 check('column DDL and consecutive renames retain the same live raw subscriptions and exact post-DDL SQL values')
 c.stop(third,crash=True);wait(lambda:len(request('GET','/api/v2/captures')['items'])==2,'third capture lease expires')
 stable(2,7);check('two-node geometry converges to the lower native upper bound with all planned objects installed')
 c.sql(f'UPDATE {db}.s SET n=n+1;UPDATE {db}.w SET n=n+1');caught();assert rows()==rows(True);assert c.sql(f'SELECT COUNT(*) FROM {db}.w',True)=='2'
 check('post-loss source progress and SQL data continue exactly through the stable replacement layouts')
 request('DELETE','/api/v2/changefeeds/main');receipt['completed']=True
finally:
 for process,_ in c.servers:
  if process.poll()is None:c.stop(process,crash=True)
 resources.extend(process for process,_ in target.cluster)
 if target.proc is not None:resources.append(target.proc)
 try:retain_mysql();target.stop()
 except Exception as error:receipt['backup_error']=repr(error)
 receipt.update(owned_processes_stopped=all(process.poll()is not None for process,_ in c.servers)and all(process.poll()is not None for process in resources)and target.cid is None,binary_unchanged=sha(binary)==digest)
 (c.run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Adaptive policy receipt',c.run/'verification.json',flush=True)
