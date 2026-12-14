#!/usr/bin/env python3
"""Resume native per-table progress through real CDC, SQL and dispatcher moves."""
import hashlib,json,os,re,signal,subprocess,urllib.error,urllib.request
from pathlib import Path
import control_test as c
import shared_sql_target as target

binary=Path(os.environ['DDL_TS_BINARY']).resolve();sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
digest=sha(binary);db='startup_'+hashlib.sha256(c.run.name.encode()).hexdigest()[:12]
checks=[];resources=[];trace=c.run/'wire.jsonl';arm=c.run/'faults.json'
receipt=dict(completed=False,backend=c.label,binary=dict(path=str(binary),sha256=digest),checks=checks)
where=f"ticdc_cluster_id='{c.cdc_cluster}' AND changefeed='default/main'"
def request(method,path,body=None,at=None):
 req=urllib.request.Request(f'http://127.0.0.1:{at or c.port}/api/v2/'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
 try:r=urllib.request.urlopen(req,timeout=60)
 except urllib.error.HTTPError as error:r=error
 v=json.load(r);assert r.code==200,(method,path,r.code,v,c.run);return v
def point():return int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
def caught(feed='main'):
 ts=point()
 def ready():
  v=request('GET','changefeeds/'+feed);assert v['state']!='failed',(v,c.run)
  return v['state']=='normal'and v.get('checkpoint_ts',v.get('checkpoint_tso',0))>=ts
 c.wait(ready,'native startup frontier',attempts=1800)
def events():return [json.loads(line)for line in trace.read_text().splitlines()]
def check(s):checks.append(s);print('PASS:',c.label,'startup',s,flush=True)
def schema(name):
 with urllib.request.urlopen(c.base['STATUS']+'/schema/'+db+'/'+name,timeout=10)as r:return json.load(r)
def ids(name):
 s=schema(name);return [p['id']for p in(s.get('partition')or{}).get('definitions',[])]or[s['id']]
def regions(name):
 with urllib.request.urlopen(c.base['STATUS']+'/tables/'+db+'/'+name+'/regions',timeout=10)as r:return json.load(r)
def job_ts(query):
 jobs=[json.loads(bytes.fromhex(line))for line in c.sql('SELECT HEX(job_meta) FROM mysql.tidb_ddl_history ORDER BY job_id DESC LIMIT 30').splitlines()]
 job=next(j for j in jobs if j['query']==query)
 with urllib.request.urlopen(c.base['STATUS']+f'/mvcc/key/mysql/tidb_ddl_job/{job["id"]}?decode=true',timeout=10)as r:raw=json.load(r)
 done=[w['commit_ts']for w in raw['info']['writes']if raw['data'].get(str(w['start_ts']),{}).get('job_meta')and json.loads(raw['data'][str(w['start_ts'])]['job_meta'])['state']==4]
 assert len(done)==1,(job,raw,c.run)
 path=c.run/f'source-{job["id"]}.json';path.write_text(json.dumps(raw,indent=2)+'\n')
 receipt.setdefault('source_events',[]).append(dict(query=query,source_ts=done[0],mvcc=dict(path=str(path),sha256=sha(path))))
 return done[0]
def source_ddl(query):c.sql(query);return job_ts(query)
def marker(table_ids,ts,finished=True,feed='main',cluster=None):
 values=','.join(f"('{cluster or c.cdc_cluster}','default/{feed}','{ts}',{i},{int(finished)},0)"for i in table_ids)
 c.sql('INSERT INTO tidb_cdc.ddl_ts_v1 VALUES '+values+' ON DUPLICATE KEY UPDATE ddl_ts=VALUES(ddl_ts),finished=VALUES(finished),is_syncpoint=VALUES(is_syncpoint)',True)
def cp():return int(c.sql(f"SELECT ts FROM tidb_cdc.checkpoints WHERE feed='{c.key('main')}'",True))
def same(*names):
 for name in names:
  q=f'SELECT * FROM {db}.{name} ORDER BY 1';assert c.sql(q)==c.sql(q,True),(q,c.run)
def tagged(fragment,start):return [e for e in events()[start:]if e.get('command')==3 and e.get('sql','').startswith('/*ticdc-rs:')and fragment in e['sql']and db in e['sql']]
def stop_all():
 for p,_ in c.servers:
  if p.poll()is None:c.stop(p)
try:
 target.start()
 if tests:=os.environ.get('STARTUP_TEST_BINARY'):
  tests=Path(tests).resolve();proof=c.run/'row-boundaries.json';log=c.run/'row-boundaries.log'
  env=dict(c.base,STARTUP_ROWS_TEST_TARGET=c.base['DOWNSTREAM'],MIXED_TEST_PD=c.base['PD'],STARTUP_ROWS_PROOF=str(proof))
  with log.open('w')as out:r=subprocess.run([str(tests),'--ignored','--exact','ddl_ts::startup_tests::real_native_startup_row_boundaries','--test-threads=1','--nocapture'],env=env,stdout=out,stderr=subprocess.STDOUT,timeout=180)
  assert r.returncode==0,log.read_text()[-8000:]
  v=json.loads(proof.read_text());assert v['completed']and len(v['findings'])==3
  receipt['row_boundaries']=dict(binary=dict(path=str(tests),sha256=sha(tests)),proof=dict(path=str(proof),sha256=sha(proof)),log=dict(path=str(log),sha256=sha(log)))
  check('real SQL keeps the native 99/100/101 skip boundary through pre-initialization 2PC matching and atomic checkpoint commit')
 log=open(c.run/'proxy.log','w');p=subprocess.Popen(['python3',str(c.root/'tests/scenarios/support/sql_timeout_proxy.py'),str(17100+c.offset),str(c.down_port),str(arm),str(trace)],env=dict(os.environ,SQL_PROXY_TRACE_FULL='1'),stdout=log,stderr=log);resources.append((p,log));c.wait(trace.exists,'startup relay')
 setup=f'CREATE DATABASE {db};CREATE TABLE {db}.a(id INT PRIMARY KEY,n INT);CREATE TABLE {db}.b(v INT);CREATE TABLE {db}.c(id INT PRIMARY KEY,n INT);INSERT INTO {db}.c VALUES(5,50);CREATE TABLE {db}.p(id INT PRIMARY KEY) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(100),PARTITION p1 VALUES LESS THAN(200))'
 c.sql(setup);c.sql(setup,True)
 source_regions={n:regions(n)for n in ['a','b']};receipt['initial_source_regions']=source_regions
 shared=set(r['region_id']for r in source_regions['a']['record_regions'])&set(r['region_id']for r in source_regions['b']['record_regions'])
 assert shared,('test source must start with split-table=false',source_regions,c.run)
 server=c.launch(binary=binary);uri=re.sub(r':\d+$',':'+str(17100+c.offset),c.base['DOWNSTREAM'])+'?worker-count=1&safe-mode=true'
 request('POST','changefeeds',dict(changefeed_id='main',sink_uri=uri,start_ts=point(),replica_config=dict(force_replicate=True,filter=dict(rules=[db+'.*']))));caught();c.stop(server)
 base=cp();txn=json.loads(c.sql(f'BEGIN;INSERT INTO {db}.a VALUES(1,10);INSERT INTO {db}.b VALUES(7),(7);COMMIT;SELECT @@tidb_last_txn_info'))
 ddl=f'ALTER TABLE {db}.a ADD c INT DEFAULT 9';ts=source_ddl(ddl);a=ids('a')[0]
 c.sql(f'INSERT INTO {db}.a VALUES(1,10);'+ddl,True)
 c.sql('CREATE DATABASE IF NOT EXISTS tidb_cdc;CREATE TABLE IF NOT EXISTS tidb_cdc.ddl_ts_v1(ticdc_cluster_id VARCHAR(255),changefeed VARCHAR(255),ddl_ts VARCHAR(18),table_id BIGINT,finished BOOL,is_syncpoint BOOL,PRIMARY KEY(ticdc_cluster_id,changefeed,table_id))',True);marker([a],ts)
 current_regions={n:regions(n)for n in ['a','b']};receipt['recovery_source_regions']=current_regions
 shared=set(r['region_id']for r in current_regions['a']['record_regions'])&set(r['region_id']for r in current_regions['b']['record_regions']);assert shared,(current_regions,c.run)
 start=len(events());server=c.launch(binary=binary);caught();same('a','b','c','p')
 assert c.sql(f'SELECT COUNT(*) FROM {db}.b WHERE v=7',True)=='2'
 assert not tagged('ALTER TABLE',start)
 logs='\n'.join(Path(l.name).read_text()for _,l in c.servers)
 assert any(re.search(rf'native region startup region={region} checkpoint={base}\b',logs)for region in shared),(shared,base,logs[-6000:],c.run)
 assert c.sql(f'SELECT ddl_ts FROM tidb_cdc.ddl_ts_v1 WHERE {where} AND table_id={a}',True)==str(ts)
 receipt['different_starts']=dict(input=base,cross_table_commit=int(txn['commit_ts']),ahead_table=a,ahead_start=ts,shared_regions=sorted(shared))
 check('different table starts sharing a real TiKV region keep the lagging weak-key rows and skip already delivered advanced rows and DDL')
 c.sql(f'SPLIT TABLE {db}.a BY (2)');c.sql(f'INSERT INTO {db}.a(id,n)VALUES(2,20);INSERT INTO {db}.b VALUES(8),(8)');caught();same('a','b')
 check('source region split/reload preserves the recovery boundary and later rows')
 c.stop(server);ddl=f'ALTER TABLE {db}.a ADD d INT DEFAULT 8';ts=source_ddl(ddl);c.sql(ddl,True);marker([a],ts,False)
 server=c.launch(binary=binary);caught();same('a','b')
 assert c.sql(f'SELECT CONCAT(ddl_ts,\':\',CAST(finished AS UNSIGNED)) FROM tidb_cdc.ddl_ts_v1 WHERE {where} AND table_id={a}',True)==f'{ts}:1'
 check('an unfinished native DDL replays its barrier and completes its marker while keeping input progress per table')
 c.stop(server);old=ids('c')[0];c.sql(f'INSERT INTO {db}.c VALUES(6,60);INSERT INTO {db}.b VALUES(9),(9)');ddl=f'TRUNCATE TABLE {db}.c';ts=source_ddl(ddl);new=ids('c')[0];assert new!=old;c.sql(ddl,True);marker([0,new],ts)
 server=c.launch(binary=binary);c.sql(f'INSERT INTO {db}.c VALUES(7,70)');caught();same('a','b','c','p')
 assert not tagged('TRUNCATE TABLE',start)
 check('table-trigger recovery discovers a replaced physical ID, suppresses retired rows and preserves unrelated lagging tables')
 c.stop(server);ren=f'RENAME TABLE {db}.a TO {db}.renamed';rts=source_ddl(ren);c.sql(ren,True);marker([a],rts)
 c.sql(f'INSERT INTO {db}.renamed(id,n)VALUES(3,30)')
 view=f'CREATE VIEW {db}.v AS SELECT id,n FROM {db}.renamed';source_ddl(view);c.sql(view,True)
 create=f'CREATE TABLE {db}.later(id INT PRIMARY KEY,n INT)';cts=source_ddl(create);c.sql(create,True);later=ids('later')[0];marker([later],cts)
 c.sql(f'INSERT INTO {db}.later VALUES(1,100);INSERT INTO {db}.b VALUES(10),(10)')
 c.sql(f'INSERT INTO {db}.p VALUES(1),(101)');c.sql(f'INSERT INTO {db}.p VALUES(1),(101)',True)
 dropped=ids('p');drop=f'DROP TABLE {db}.p';dts=source_ddl(drop);c.sql(drop,True);marker([0],dts)
 start=len(events())
 log=open(c.run/f'server-{len(c.servers)}.log','a');server=subprocess.Popen([str(binary),'server','--listen',f'127.0.0.1:{c.port}','--data-dir',str(c.run/'state'),'--cluster-id',c.cdc_cluster],env=c.base,stdout=log,stderr=log);c.servers.append((server,log))
 arm.write_text(json.dumps(dict(mode='ddl_ts_errors',errors=[dict(match='INSERT INTO tidb_cdc.schema_history',code=9999,stop_pid=server.pid)])))
 c.wait(lambda:any(e['kind']=='stopped_client_after_error'and e['pid']==server.pid for e in events()[start:]),'historical catalog failure freezes capture')
 pending=json.loads(c.sql(f"SELECT job_json FROM tidb_cdc.pending_ddl WHERE feed='{c.key('main')}'",True));assert pending['native_history']is True,(pending,c.run)
 receipt['historical_intent']=pending
 c.stop(server,crash=True);server=c.launch(binary=binary)
 caught();same('renamed','b','c','later','v')
 assert not tagged('RENAME TABLE',start)and not tagged('CREATE TABLE',start)and not tagged('DROP TABLE',start)and not tagged('CREATE VIEW',start)
 assert c.sql(f'SELECT ddl_ts FROM tidb_cdc.ddl_ts_v1 WHERE {where} AND table_id=0',True)==str(dts)
 receipt['structural']=dict(rename_ts=rts,create_ts=cts,drop_ts=dts,new_table=later,dropped_ids=dropped)
 check('historical RENAME/CREATE/DROP catch up after metadata failure without repeating user DDL or regressing native metadata')
 # A join forces remote event-service subscriptions; route subsequent writes
 # to another capture as well so the recovery context crosses both protocols.
 c.stop(server);c.sql(f'INSERT INTO {db}.renamed(id,n)VALUES(4,40);INSERT INTO {db}.b VALUES(11),(11)');ddl=f'ALTER TABLE {db}.renamed ADD e INT DEFAULT 6';ts=source_ddl(ddl)
 c.sql(f'INSERT INTO {db}.renamed(id,n)VALUES(4,40);'+ddl,True);marker([a],ts)
 remote_start=len(events());log_offset=len(c.servers)
 arm.write_text(json.dumps(dict(mode='delay',match='SELECT table_id, ddl_ts',commands=[3],once=True,delay_ms=10000)))
 server=c.launch(binary=binary)
 log=open(c.run/f'server-{len(c.servers)}.log','a');second=subprocess.Popen([str(binary),'server','--listen',f'127.0.0.1:{c.port+1}','--data-dir',str(c.run/'second'),'--cluster-id',c.cdc_cluster],env=c.base,stdout=log,stderr=log);c.servers.append((second,log))
 def joined():
  assert second.poll()is None,c.run
  try:return request('GET','status',at=c.port+1)['pid']==second.pid
  except (urllib.error.URLError,TimeoutError,ConnectionError):return False
 c.wait(joined,'second capture joins')
 captures=request('GET','captures')['items'];remote=next(n['id']for n in captures if n['address'].endswith(':'+str(c.port+1)))
 request('POST',f'changefeeds/main/move_table?tableID={a}&targetNodeID={remote}&wait=false',{})
 caught();same('renamed','b','c','later','v')
 assert not tagged('ALTER TABLE',remote_start)
 assert not any(e.get('command')==3 and 'INSERT INTO tidb_cdc.ddl_ts_v1'in e.get('sql','')for e in events()[remote_start:])
 stage_lines=sorted(line for _,log in c.servers[log_offset:]for line in Path(log.name).read_text().splitlines()if line.startswith('['))
 first_remote=next(line[:26]for line in stage_lines if 'event-service subscription'in line)
 assert any('native region startup'in line and f'checkpoint={ts} 'in line and line[:26]>=first_remote for line in stage_lines),(stage_lines,c.run)
 receipt['remote_startup']=dict(table=a,start_ts=ts,first_remote_subscription=first_remote,native_publications=0,user_ddl_executions=0)
 request('POST',f'changefeeds/main/move_table?tableID={a}&targetNodeID={remote}&wait=true',{})
 c.sql(f'INSERT INTO {db}.renamed(id,n)VALUES(5,50)');caught();same('renamed','b')
 check('capture joins and dispatcher moves retain per-table filtering across remote source and SQL assignment protocols')
 request('DELETE','changefeeds/main');stop_all()
 # A covered EXCHANGE must not swap the already exchanged data a second time.
 c.sql('SET GLOBAL tidb_enable_exchange_partition=ON')
 setup=f'CREATE TABLE {db}.p2(id INT PRIMARY KEY,n INT) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(100));CREATE TABLE {db}.swap(id INT PRIMARY KEY,n INT);INSERT INTO {db}.p2 VALUES(1,10);INSERT INTO {db}.swap VALUES(2,20)'
 c.sql(setup);c.sql(setup,True);server=c.launch(binary=binary)
 request('POST','changefeeds',dict(changefeed_id='exchange',sink_uri=uri,start_ts=point(),replica_config=dict(filter=dict(rules=[db+'.p2',db+'.swap']))));caught('exchange');c.stop(server)
 ddl=f'ALTER TABLE {db}.p2 EXCHANGE PARTITION p0 WITH TABLE {db}.swap';ts=source_ddl(ddl);c.sql(ddl,True);marker([0,*ids('p2'),*ids('swap')],ts,feed='exchange')
 start=len(events());server=c.launch(binary=binary);caught('exchange');same('p2','swap');assert not tagged('EXCHANGE PARTITION',start)
 c.sql(f'INSERT INTO {db}.p2 VALUES(3,30);INSERT INTO {db}.swap VALUES(4,40)');caught('exchange');same('p2','swap')
 request('DELETE','changefeeds/exchange');c.stop(server)
 check('historical EXCHANGE preserves the already swapped rows and subscribes to both replacement physical spans')
 # The legacy single-table worker uses the same recovery boundaries and must
 # also persist a historical intent without requiring a catalog worker.
 single_cluster=c.cdc_cluster+'-single';single_state=c.run/'single-state';single_env=dict(c.base,DOWNSTREAM=uri)
 setup=f'CREATE TABLE {db}.single(id INT PRIMARY KEY,n INT)';c.sql(setup);c.sql(setup,True)
 server=c.launch(directory=single_state,binary=binary,cluster_id=single_cluster,env=single_env)
 c.api('POST',body=dict(changefeed_id='single',table=db+'.single',snapshot=False,start_ts=point()),expected=201);caught('single');c.stop(server)
 c.sql(f'INSERT INTO {db}.single VALUES(1,10)');ddl=f'ALTER TABLE {db}.single ADD z INT DEFAULT 4';ts=source_ddl(ddl);c.sql(f'INSERT INTO {db}.single VALUES(1,10);'+ddl,True);marker(ids('single'),ts,feed='single',cluster=single_cluster)
 start=len(events());server=c.launch(directory=single_state,binary=binary,cluster_id=single_cluster,env=single_env);caught('single');same('single');assert not tagged('ALTER TABLE',start)
 c.sql(f'INSERT INTO {db}.single(id,n)VALUES(2,20)');caught('single');same('single');c.api('DELETE','/single');c.stop(server)
 check('managed single-table startup skips an advanced native boundary and historical DDL before delivering later rows')
 receipt['completed']=True

finally:
 for p,_ in c.servers:
  if p.poll()is None:p.send_signal(signal.SIGCONT)
 c.cleanup()
 for p,l in reversed(resources):
  if p.poll()is None:p.terminate();p.wait(timeout=15)
  l.close()
 target.stop();receipt.update(binary_unchanged=sha(binary)==digest,owned_processes_stopped=all(p.poll()is not None for p,_ in c.servers+resources)and target.proc is None and target.cid is None)
 if trace.exists():receipt['wire']=dict(path=str(trace),sha256=sha(trace))
 (c.run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',c.run/'verification.json',flush=True)
