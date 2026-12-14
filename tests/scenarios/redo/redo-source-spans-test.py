#!/usr/bin/env python3
"""Real redo source placement, independent of target availability.

This qualifies range-owned native log writes and the internal source API.
Native scheduler flags and SQL range delivery remain separate work.
"""
from pathlib import Path
import sys
import base64,copy,hashlib,json,os,re,sqlite3,subprocess,time,urllib.error,urllib.request,urllib.parse,uuid
import control_test as c
import shared_sql_target as target
source=int(os.environ.get('REDO_SPANS_SOURCE_OFFSET','0'))
c.up_port=4000+source;c.base.update(UPSTREAM=f'mysql://root@127.0.0.1:{c.up_port}',PD=f'http://127.0.0.1:{2379+source}',STATUS=f'http://127.0.0.1:{10080+source}')
binary=Path(os.environ['REDO_SPANS_BINARY']).resolve()
def sha(p):
 with Path(p).open('rb')as f:return hashlib.file_digest(f,'sha256').hexdigest()
def ref(p):return dict(path=str(p),sha256=sha(p))
digest=sha(binary);checks=[];proofs=[];resources=[];at=c.port;archive=None;archive_uri=None;store=None
storage=(c.run/'archive').as_uri()
if os.environ.get('REDO_RANGE_S3')=='1':
 from s3_test import Storage
 store=Storage(os.environ['S3_TEST_ENDPOINT'],os.environ['S3_TEST_BUCKET'],os.environ['AWS_ACCESS_KEY_ID'],os.environ['AWS_SECRET_ACCESS_KEY']);storage=store.uri('range-writers/'+c.run.name)
receipt=dict(completed=False,binary=ref(binary),driver=ref(__file__),checks=checks,proofs=proofs,scope='durable redo source-range API and range-owned native segment writes; one complete-prefix publisher and existing SQL replay; native redo scheduler and SQL range delivery remain incomplete')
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
def check(message):checks.append(message);print('PASS: redo source spans',message,flush=True)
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
def rows(down=False):return c.sql(f'SELECT n,marker FROM {db}.w ORDER BY n,marker;SELECT id,n FROM {db}.t ORDER BY id',down)
def layout():return request('GET','/api/rust/changefeeds/main/source-spans')
def put(parts,revision=None,expected=200):
 rev=layout()['revision']if revision is None else revision
 return request('PUT','/api/rust/changefeeds/main/source-spans',dict(revision=rev,table_id=table,spans=parts),expected=expected)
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

def subscriptions(ports):
 result=[]
 for port in ports:
  value=request('GET','/api/rust/source/subscriptions',port=port)
  result.extend(dict(v,capture=value['capture_id'])for v in value['items']if v['feed']==source_feed and v.get('assignment')and v['assignment']['table']==table)
 return result

def assigned(parts,ports):
 rev=layout()['revision'];items=subscriptions(ports)
 return len(items)==len(parts)and all(any(v['capture']==p['capture']and v['span']==p['span']and v['assignment']['replica']==p['id']and v['assignment']['revision']==rev for v in items)for p in parts)

def writes(ports):
 result=[]
 for port in ports:
  value=request('GET','/api/rust/redo/writes',port=port)
  result.extend(dict(v,port=port)for v in value['writes']if v['feed']==source_feed)
 return result

def written(parts,ports):
 items=writes(ports)
 return all(any(v.get('acknowledged')and v['segment']['capture']==p['capture']and v['assignment']['replica']==p['id']and v['span']==p['span']for v in items)for p in parts)

def published_segments():
 if store is not None:return {k:(v['size'],v['sha'])for k,v in store.catalog(archive_uri).items()}
 with sqlite3.connect(archive/'archive.sqlite',timeout=10)as connection:return {v[0]:(v[1],v[2])for v in connection.execute('SELECT name,size,sha FROM segments')}
def native_exists(name):return store.exists(archive_uri,name)if store is not None else(archive/name).exists()

def plan_value():
 key=f'/tidb/ticdc-rs/{c.cdc_cluster}/maintainers/'+hashlib.sha256((source_feed+'/source-spans').encode()).hexdigest()
 req=urllib.request.Request(c.base['PD']+'/v3/kv/range',data=json.dumps(dict(key=base64.b64encode(key.encode()).decode())).encode(),headers={'Content-Type':'application/json'})
 with urllib.request.urlopen(req,timeout=10)as response:v=json.load(response)
 return json.loads(base64.b64decode(v['kvs'][0]['value']))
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

try:
 assert c.is_mysql,'target outage test uses an owned persistent MySQL container'
 target.start();receipt['backend']='MySQL';receipt['real_tikv_source']=True
 setup=f'CREATE DATABASE {db};CREATE TABLE {db}.w(n INT,marker INT DEFAULT 0);CREATE TABLE {db}.t(id INT PRIMARY KEY,n INT)'
 c.sql(setup);c.sql(setup,True)
 first=spawn(at,c.run/'state',True);second_port=at+1;second=spawn(second_port,c.run/'node2')
 caps=request('GET','/api/v2/captures')['items'];first_id=next(v['id']for v in caps if v['address'].endswith(':'+str(at)));second_id=next(v['id']for v in caps if v['address'].endswith(':'+str(second_port)))
 request('POST','/api/v2/changefeeds',dict(changefeed_id='main',start_ts=now(),sink_uri=c.base['DOWNSTREAM']+'/?worker-count=2',replica_config=dict(force_replicate=True,filter=dict(rules=[db+'.*']),consistent=dict(level='eventual',storage=storage,compression=os.environ.get('REDO_RANGE_COMPRESSION','none')))))
 saved=json.loads((c.run/'state/changefeeds.json').read_text());archive=c.run/'archive'/saved['controller_id']/'main'/saved['feeds']['main']['generation']
 parsed=urllib.parse.urlsplit(storage);archive_uri=urllib.parse.urlunsplit(parsed._replace(path=parsed.path.rstrip('/')+f'/{saved["controller_id"]}/main/{saved["feeds"]["main"]["generation"]}'));receipt.update(storage_kind='s3'if store is not None else'file',archive_uri=archive_uri,compression=os.environ.get('REDO_RANGE_COMPRESSION','none'))
 def archive_ready():
  if store is not None:
   if not store.exists(archive_uri,'_ticdc_rs/control.json'):return False
  elif not (archive/'archive.sqlite').is_file():return False
  try:return bool(metadata()['capture']['catalog']['tables'])
  except (sqlite3.Error,TypeError):return False
 wait(archive_ready,'published archive initializes')
 source_feed=layout()['source_feed'];assert source_feed==f"{metadata()['capture']['cluster_id']}:redo:{metadata()['id']}"
 c.sql(f"INSERT INTO {db}.w(n) VALUES"+','.join(f'({i%5})'for i in range(40))+f';INSERT INTO {db}.t VALUES(1,0)');caught();assert rows()==rows(True)
 table=int(c.sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='w'"));handles=list(map(int,c.sql(f'SELECT _tidb_rowid FROM {db}.w ORDER BY _tidb_rowid').splitlines()));prefix=b't'+(table^(1<<63)).to_bytes(8,'big')+b'_r';start,end=comparable(prefix),comparable(prefix[:-1]+b's');mid=comparable(prefix+(handles[len(handles)//2]^(1<<63)).to_bytes(8,'big'))
 parts=[part(start,mid,first_id),part(mid,end,second_id)];put(parts);wait(lambda:assigned(parts,[at,second_port]),'bounded source subscriptions on both captures')
 proofs.append(dict(stage='split',layout=layout(),subscriptions=subscriptions([at,second_port])));check('published archive identity owns a durable two-range source layout with real subscriptions on two captures')
 c.sql(f'UPDATE {db}.w SET n=n+1');caught();wait(lambda:written(parts,[at,second_port]),'range-owned native log writes on both captures')
 entries=writes([at,second_port])
 published=published_segments()
 for entry in entries:
  segment=entry['segment'];assert entry['acknowledged']and published[segment['name']]==(segment['size'],segment['sha']);actual=hashlib.sha256(store.get(archive_uri,segment['name'])).hexdigest()if store is not None else sha(archive/segment['name']);assert actual==segment['sha']
 proofs.append(dict(stage='range_writers',writes=entries));check('both source range owners fsync native log segments whose acknowledged bytes and hashes match the published archive index')
 sample=entries[0];subscription=next(v for v in subscriptions([at,second_port])if v['assignment']['replica']==sample['assignment']['replica'])
 stale=dict(source=metadata()['capture']['cluster_id'],feed=source_feed,coordinator=subscription['coordinator'],epoch=0,capture=sample['segment']['capture'],assignment=sample['assignment'],span=sample['span'],uri=archive_uri,owner=metadata()['capture']['owner'],name=sample['segment']['name'],compression='none',remaining=1<<20,concurrency=1,data='')
 request('POST','/api/rust/redo/write',stale,port=sample['port'],expected=409);stale['epoch']=subscription['epoch'];stale['assignment']=dict(stale['assignment'],revision=0);request('POST','/api/rust/redo/write',stale,port=sample['port'],expected=409)
 check('range log writers reject stale coordinator epochs and layout revisions before writing data')
 sibling=next(v for v in entries if v['assignment']['replica']!=sample['assignment']['replica']);segment=sibling['segment'];misroute_input=c.run/'misroute-input';misroute_frames=c.run/'misroute-frames';misroute_input.mkdir()
 (misroute_input/segment['name']).write_bytes(store.get(archive_uri,segment['name'])if store is not None else(archive/segment['name']).read_bytes())
 inspector=c.root / 'tests/scenarios/support/redo-range-inspect.py';exported=subprocess.run([sys.executable,str(inspector),str(misroute_input),str(misroute_frames)],text=True,capture_output=True,timeout=90);export_log=c.run/'misroute-export.log';export_log.write_text(exported.stdout+exported.stderr);assert exported.returncode==0,(exported.stdout,exported.stderr)
 maximum=segment['name'].rsplit('_',2)[1];wrong_name=f'ticdc-rs_default_{metadata()["id"]}_row_{maximum}_{uuid.uuid4()}.log'
 misroute=dict(stale,epoch=subscription['epoch'],assignment=sample['assignment'],name=wrong_name,data=base64.b64encode((misroute_frames/segment['name']).read_bytes()).decode())
 rejected=request('POST','/api/rust/redo/write',misroute,port=sample['port'],expected=500);assert 'outside its assigned source span'in rejected['error'],rejected
 assert wrong_name not in published_segments()and not native_exists(wrong_name)
 if store is not None:assert not store.exists(archive_uri,'_ticdc_rs/data/'+hashlib.sha256(wrong_name.encode()).hexdigest()+'.bin')
 else:assert not(archive/(wrong_name+'.pending')).exists()
 proofs.append(dict(stage='source_key_fence',source_assignment=sibling['assignment'],target_assignment=sample['assignment'],rejection=rejected,export_log=ref(export_log)));check('a valid range owner rejects an authentic sibling-range frame using its archived source key before creating native or private data')
 put(parts);request('POST','/api/v2/changefeeds/main/pause');c.wait(lambda:state()['state']=='stopped','pause immediately after source layout revision');request('POST','/api/v2/changefeeds/main/resume');caught();check('pause and resume preserve the published archive after a source layout revision')
 if os.environ.get('REDO_RANGE_INJECT')=='1':
  point='ticdc-rs/redo/AfterRangePersist';request('POST','/debug/failpoints',dict(name=point,expr='pause'),port=second_port)
  before={v['segment']['name']for v in writes([second_port])};resolved=metadata()['resolved'];c.sql(f'UPDATE {db}.w SET n=n+1');pending_mark=now();wait(lambda:any(not v['acknowledged']and v['segment']['name']not in before for v in writes([second_port])),'private durable segment waits before acknowledgement')
  time.sleep(.5);unpublished=[v['segment']['name']for v in writes([second_port])if not v['acknowledged']and v['segment']['name']not in before];assert unpublished and metadata()['resolved']<pending_mark;assert all(name not in published_segments()and not native_exists(name)for name in unpublished)
  changed=copy.deepcopy(parts);changed[1]['capture']=first_id;put(changed);request('DELETE','/debug/failpoints',dict(name=point),port=second_port);caught();assert rows()==rows(True)
  names=published_segments();assert all(name not in names and not native_exists(name)for name in unpublished)
  proofs.append(dict(stage='unacknowledged_write_fenced',private_names=unpublished,meta=metadata()));check('a layout change after remote fsync fences its acknowledgement and keeps the abandoned segment out of native replay while weak rows recover exactly once')
  parts=changed
 before=layout();put(parts,revision=0,expected=409);bad=copy.deepcopy(parts);bad[0]['capture']='absent-capture';put(bad,expected=400);bad=copy.deepcopy(parts);bad[1]['span']['start']=end;put(bad,expected=400);assert layout()==before
 check('stale revisions, absent captures and invalid coverage leave the published source layout unchanged')
 checkpoint=metadata()['checkpoint'];subprocess.run(['docker','stop','--time','10',target.cid],check=True,stdout=subprocess.DEVNULL)
 c.sql(f'ALTER TABLE {db}.w ADD COLUMN extra_col INT DEFAULT 9;UPDATE {db}.w SET n=n+10;INSERT INTO {db}.w(n,marker) VALUES(91,1),(91,1);UPDATE {db}.t SET n=1 WHERE id=1');mark=now();wait(lambda:metadata()['resolved']>=mark,'durable redo passes source DDL and DML while target is offline')
 assert metadata()['checkpoint']<mark
 moved=copy.deepcopy(parts);moved[0]['capture']=second_id;put(moved);wait(lambda:assigned(moved,[at,second_port]),'move source range with target unavailable');proofs.append(dict(stage='target_offline',meta=metadata(),layout=layout(),subscriptions=subscriptions([at,second_port])));check('redo captures DDL and duplicate weak rows while SQL is offline, and source placement remains independent of SQL availability')
 victim=second;victim_id=second_id;dead_directory=c.run/'node2'
 if store is not None:
  maintainer=request('GET','/api/rust/changefeeds/main')['maintainer_addr']
  if maintainer.endswith(':'+str(at)):victim=first;victim_id=first_id;dead_directory=c.run/'state'
 merged=[part(start,end,victim_id)];put(merged);wait(lambda:assigned(merged,[at,second_port]),'merged source subscription')
 c.sql(f'INSERT INTO {db}.w(n,marker) VALUES(92,2),(92,2)');mark=now();wait(lambda:metadata()['resolved']>=mark,'merged source publishes complete redo prefix')
 c.stop(victim,crash=True)
 if victim is first:
  first,second=second,first;at,second_port=second_port,at;first_id,second_id=second_id,first_id
  c.wait(lambda:request('GET','/api/v2/status')['is_owner'],'surviving capture becomes coordinator while SQL is offline')
 merged[0]['capture']=first_id;wait(lambda:assigned(merged,[at]),'dead source capture repairs durable ownership')
 c.sql(f'INSERT INTO {db}.w(n,marker) VALUES(93,3),(93,3)');mark=now();wait(lambda:metadata()['resolved']>=mark,'surviving source continues capture');assert metadata()['checkpoint']<mark
 proofs.append(dict(stage='source_crash',meta=metadata(),layout=layout(),subscriptions=subscriptions([at]),killed_capture=victim_id,publisher_killed=store is not None));check('merge and source-process loss preserve the same range identity and advance only the complete archive prefix while SQL is offline')
 subprocess.run(['docker','start',target.cid],check=True,stdout=subprocess.DEVNULL)
 def target_ready():
  try:return c.sql('SELECT 1',True)=='1'
  except AssertionError:return False
 c.wait(target_ready,'MySQL restarts');caught();assert rows()==rows(True);assert c.sql(f'SELECT COUNT(*) FROM {db}.w',True)=='46';assert c.sql(f'SELECT SUM(extra_col) FROM {db}.w',True)==str(46*9)
 check('SQL recovery applies the captured DDL and all 46 weak rows with exact duplicate multiplicities')
 second=spawn(second_port,dead_directory);old=metadata()['resolved'];c.stop(first,crash=True);at=second_port;c.wait(lambda:request('GET','/api/v2/status')['is_owner'],'remaining capture becomes coordinator');wait(lambda:state().get('state')=='normal','redo restarts under surviving coordinator')
 c.sql(f'INSERT INTO {db}.w(n,marker) VALUES(94,4),(94,4)');mark=now();caught();assert rows()==rows(True);assert c.sql(f'SELECT COUNT(*) FROM {db}.w',True)=='48';assert metadata()['resolved']>=old
 current=layout()['plan']['tables'][str(table)]['spans'];assert len(current)==1 and current[0]['id']==merged[0]['id']and current[0]['span']==merged[0]['span'];wait(lambda:assigned(current,[at]),'recovered merged source identity')
 check('coordinator loss reopens the same archive and merged source identity without replaying an already captured weak-row prefix')
 inspector=c.root / 'tests/scenarios/support/redo-range-inspect.py';native_input=c.run/'range-input';native_input.mkdir();published=published_segments()
 if store is not None:
  assert {name for name in store.objects(archive_uri)if name.endswith('.log')}==set(published)
  expected={name:segment['last_seq']-segment['first_seq']+1 for name,segment in store.catalog(archive_uri).items()}
  for name in published:(native_input/name).write_bytes(store.get(archive_uri,name))
 else:
  assert {p.name for p in archive.glob('*.log')}==set(published)
  with sqlite3.connect(archive/'archive.sqlite',timeout=10)as connection:expected=dict(connection.execute('SELECT name,COUNT(*) FROM events GROUP BY name'))
  for name in published:(native_input/name).write_bytes((archive/name).read_bytes())
 decoded=subprocess.run([sys.executable,str(inspector),str(native_input)],text=True,capture_output=True,timeout=90);decoder_log=c.run/'range-decoder.log';decoder_log.write_text(decoded.stdout+decoded.stderr);assert decoded.returncode==0,(decoded.stdout,decoded.stderr);assert json.loads(decoded.stdout)==expected
 receipt['native_range_decoder']=dict(script=ref(inspector),log=ref(decoder_log),segments=len(expected),records=sum(expected.values()));check('the Python decoder reads every published range log with exact per-file record counts and no abandoned segment in the visible native namespace')
 request('DELETE','/api/v2/changefeeds/main');c.wait(lambda:not subscriptions([at]),'removal closes redo source subscriptions')
 assert plan_value()['tables']=={};check('removal clears the archive-specific durable source layout after the capture has stopped')
 receipt['completed']=True
finally:
 for p,_ in c.servers:
  if p.poll()is None:c.stop(p,crash=True)
 for p,_ in target.cluster:resources.append(p)
 if target.proc is not None:resources.append(target.proc)
 try:
  retain_mysql();target.stop()
 except Exception as error:
  # A failed backup retains the owned container instead of deleting its data.
  receipt['backup_error']=repr(error)
 receipt.update(owned_processes_stopped=all(p.poll()is not None for p,_ in c.servers)and all(p.poll()is not None for p in resources)and target.cid is None,binary_unchanged=sha(binary)==digest)
 (c.run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Redo source range receipt:',c.run/'verification.json',flush=True)
 assert 'backup_error'not in receipt,receipt.get('backup_error')
