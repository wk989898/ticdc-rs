#!/usr/bin/env python3
"""A native completed marker can refer to an independently running TiDB index."""
import hashlib,json,os,re,subprocess,time,urllib.error,urllib.request
from pathlib import Path
import control_test as c
import shared_sql_target as target

if shared_offset:=os.environ.get('FOREIGN_DDL_SOURCE_OFFSET'):
 source_offset=int(shared_offset);c.up_port=4000+source_offset
 c.base.update(UPSTREAM=f'mysql://root@127.0.0.1:{c.up_port}',PD=f'http://127.0.0.1:{2379+source_offset}',STATUS=f'http://127.0.0.1:{10080+source_offset}')
binary=Path(os.environ['FOREIGN_DDL_BINARY']).resolve();sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest();digest=sha(binary)
db='foreign_'+hashlib.sha256(c.run.name.encode()).hexdigest()[:12];checks=[];resources=[];trace=c.run/'wire.jsonl';arm=c.run/'faults.json'
form=os.environ.get('FOREIGN_DDL_FORM','plain');assert form in ['plain','seed-invisible','invisible','expression','prefix','unique','partial'],form
def index_sql(name):
 definitions={'plain':f'INDEX {name}(n)','seed-invisible':f'INDEX {name}(n)','invisible':f'INDEX {name}(n) INVISIBLE','expression':f'INDEX {name}((n+1))','prefix':f'INDEX {name}(v(12))','unique':f'UNIQUE INDEX {name}(n)','partial':f'INDEX {name}(n) WHERE n>100'}
 return f'ALTER TABLE {db}.t ADD '+definitions[form]
receipt=dict(completed=False,binary=dict(path=str(binary),sha256=digest),form=form,checks=checks,expected_blocked=os.environ.get('FOREIGN_DDL_EXPECT_BLOCKED')=='1')
def request(method,path,body=None):
 req=urllib.request.Request(f'http://127.0.0.1:{c.port}/api/v2/'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
 try:r=urllib.request.urlopen(req,timeout=45)
 except urllib.error.HTTPError as error:r=error
 v=json.load(r);assert r.code==200,(method,path,r.code,v,c.run);return v
def point():return int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
def caught():
 ts=point()
 def ready():
  v=request('GET','changefeeds/main');assert v['state']!='failed',(v,c.run)
  return v['state']=='normal'and v['checkpoint_ts']>=ts
 c.wait(ready,'foreign job checkpoint',attempts=1800)
def jobs():
 prefix='ADMIN SHOW DDL JOBS 1'if tuple(map(int,os.environ.get('SQL_TARGET_TIDB_VERSION','v8.5.8').lstrip('v').split('.')[:3]))<(8,5,0)else'SELECT JOB_ID,JOB_TYPE,SCHEMA_STATE,STATE,QUERY FROM information_schema.ddl_jobs'
 return c.sql(prefix+f" WHERE DB_NAME='{db}' AND TABLE_NAME='t' AND JOB_TYPE LIKE 'add index%' AND STATE IN ('running','queueing')",True)
def check(s):checks.append(s);print('PASS: foreign DDL',s,flush=True)
def source_ts(query):
 encoded=query.encode().hex()
 jobs=[json.loads(bytes.fromhex(line))for line in c.sql(f"SELECT HEX(job_meta) FROM mysql.tidb_ddl_history WHERE JSON_UNQUOTE(JSON_EXTRACT(CONVERT(job_meta USING utf8mb4),'$.query'))=CONVERT(X'{encoded}' USING utf8mb4) ORDER BY job_id DESC LIMIT 1").splitlines()];job=next(j for j in jobs if j['query']==query)
 with urllib.request.urlopen(c.base['STATUS']+f'/mvcc/key/mysql/tidb_ddl_job/{job["id"]}?decode=true',timeout=15)as r:v=json.load(r)
 writes=[w['commit_ts']for w in v['info']['writes']if v['data'].get(str(w['start_ts']),{}).get('job_meta')and json.loads(v['data'][str(w['start_ts'])]['job_meta'])['state']==4];assert len(writes)==1
 p=c.run/f'source-index-job-{job["id"]}.json';p.write_text(json.dumps(v,indent=2)+'\n');event=dict(query=query,job_id=job['id'],source_ts=writes[0],mvcc=dict(path=str(p),sha256=sha(p)));receipt.setdefault('source_events',[]).append(event);receipt.setdefault('source_event',event);return writes[0]
lag_value=2
def delivered():return c.sql(f'SELECT CAST(n AS SIGNED),v FROM {db}.t WHERE id=1',True)=='9000001\trow_1'and c.sql(f'SELECT n FROM {db}.lag WHERE id=1',True)==str(lag_value)
try:
 assert not c.is_mysql
 if form=='partial':os.environ['SQL_TARGET_TIKV']='1'
 target.start()
 variables=['tidb_enable_dist_task','tidb_ddl_enable_fast_reorg','tidb_ddl_reorg_worker_cnt','tidb_ddl_reorg_batch_size'];saved={v:c.sql('SELECT @@GLOBAL.'+v,True)for v in variables}
 fast='ON'if form=='partial'else'OFF'
 if form=='partial':c.sql("SET GLOBAL tidb_ddl_reorg_max_write_speed='128KiB'",True)
 c.sql(f'SET GLOBAL tidb_enable_dist_task=OFF;SET GLOBAL tidb_ddl_enable_fast_reorg={fast};SET GLOBAL tidb_ddl_reorg_worker_cnt=1;SET GLOBAL tidb_ddl_reorg_batch_size=32',True)
 receipt['target_version']=c.sql('SELECT VERSION()',True)
 receipt['target_storage']='tikv'if target.cluster else'unistore'
 seed=',KEY seed_invisible(id) INVISIBLE'if form=='seed-invisible'else''
 number_type="BIGINT"if form=="partial"else"DECIMAL(65,30)"
 setup=f"CREATE DATABASE {db};CREATE TABLE {db}.t(id INT PRIMARY KEY,n {number_type},v VARCHAR(64){seed});INSERT INTO {db}.t VALUES(0,0,LPAD(0,16,'0'));"
 rows_power=21
 for i in range(16):setup+=f"INSERT INTO {db}.t SELECT id+{1<<i},n+{1<<i},LPAD(id+{1<<i},16,'0') FROM {db}.t;"
 for start in range(1<<16,1<<rows_power,1<<16):setup+=f"INSERT INTO {db}.t SELECT id+{start},n+{start},LPAD(id+{start},16,'0') FROM {db}.t WHERE id<{1<<16};"
 setup+=f'CREATE TABLE {db}.lag(id INT PRIMARY KEY,n INT);INSERT INTO {db}.lag VALUES(1,1)'
 for statement in setup.split(';'):
  if statement:c.sql(statement);c.sql(statement,True)
 assert c.sql(f'SELECT COUNT(*) FROM {db}.t')==c.sql(f'SELECT COUNT(*) FROM {db}.t',True)==str(1<<rows_power)
 receipt['rows_per_side']=1<<rows_power
 log=(c.run/'proxy.log').open('w');proxy=subprocess.Popen(['python3',str(c.root/'tests/scenarios/support/sql_timeout_proxy.py'),str(17100+c.offset),str(c.down_port),str(arm),str(trace)],env=dict(os.environ,SQL_PROXY_TRACE_FULL='1'),stdout=log,stderr=log);resources.append((proxy,log));c.wait(trace.exists,'foreign job SQL relay')
 server=c.launch(binary=binary);c.settle_preflight_visibility();uri=re.sub(r':\d+$',':'+str(17100+c.offset),c.base['DOWNSTREAM'])+'?worker-count=1'
 request('POST','changefeeds',dict(changefeed_id='main',sink_uri=uri,start_ts=point(),replica_config=dict(filter=dict(rules=[db+'.*']))));caught();c.stop(server)
 baseline=int(c.sql(f"SELECT ts FROM tidb_cdc.checkpoints WHERE feed='{c.key('main')}'",True));query=index_sql('idx_n');c.sql(query,timeout=180);ts=source_ts(query)
 output=(c.run/'external-index.log').open('w');env=dict(os.environ,MYSQL_PWD='');external=subprocess.Popen(['mysql','--protocol=tcp','-h127.0.0.1',f'-P{c.down_port}','-uroot','-e',query],env=env,stdout=output,stderr=output);resources.append((external,output));c.wait(jobs,'independent target index running');running=jobs();job=int(running.split('\t')[0])
 table=int(c.sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='t'"));where=f"ticdc_cluster_id='{c.cdc_cluster}' AND changefeed='default/main'"
 c.sql('CREATE DATABASE IF NOT EXISTS tidb_cdc;CREATE TABLE IF NOT EXISTS tidb_cdc.ddl_ts_v1(ticdc_cluster_id VARCHAR(255),changefeed VARCHAR(255),ddl_ts VARCHAR(18),table_id BIGINT,finished BOOL,is_syncpoint BOOL,PRIMARY KEY(ticdc_cluster_id,changefeed,table_id))',True)
 c.sql(f"INSERT INTO tidb_cdc.ddl_ts_v1 VALUES('{c.cdc_cluster}','default/main','{ts}',{table},1,0) ON DUPLICATE KEY UPDATE ddl_ts=VALUES(ddl_ts),finished=1,is_syncpoint=0",True)
 assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.ddl_jobs WHERE feed='{c.key('main')}'",True)=='0'
 receipt.update(input_checkpoint=baseline,source_index_ts=ts,source_table_id=table,external_job_id=job,external_job=running)
 check('a genuine independent index is running behind a completed native marker with no Rust-owned job record')
 c.sql(f'UPDATE {db}.t SET n=9000001,v=CONCAT(CHAR(114,111,119,95),1) WHERE id=1;UPDATE {db}.lag SET n=2 WHERE id=1');server=c.launch(binary=binary)
 if receipt['expected_blocked']:
  deadline=time.monotonic()+8
  while time.monotonic()<deadline:
   assert str(job)in jobs().split('\t')[0],(jobs(),c.run)
   assert not delivered(),c.run
   time.sleep(.2)
  receipt['blocked_status']=request('GET','changefeeds/main');check('accepted baseline blocks post-index DML while the external index remains running')
 else:
  c.wait(delivered,'DML during imported index backfill',attempts=100)
  assert str(job)in jobs().split('\t')[0],(jobs(),c.run)
  caught();check('DML and checkpoint advance while the same external index is still running')
  adopted=json.loads(c.sql(f"SELECT JSON_OBJECT('job_id',job_id,'proof',CAST(proof_json AS JSON),'indexes',CAST(index_names AS JSON),'done',CAST(done AS UNSIGNED)) FROM tidb_cdc.ddl_adoptions WHERE feed='{c.key('main')}' AND job_id={job}",True))
  assert adopted['job_id']==job and adopted['done']==0 and adopted['indexes']==['idx_n'];receipt['adopted']=adopted
  assert external.poll()is None
  c.stop(server,crash=True);server=c.launch(binary=binary)
  lag_value=3
  c.sql(f'UPDATE {db}.t SET n=9000002,v=CONCAT(CHAR(114,111,119,95),2) WHERE id=2;UPDATE {db}.lag SET n=3 WHERE id=1')
  c.wait(lambda:c.sql(f'SELECT CAST(n AS SIGNED) FROM {db}.t WHERE id=2',True)=='9000002'and c.sql(f'SELECT n FROM {db}.lag',True)=='3','DML after imported-job crash recovery',attempts=100)
  caught();assert str(job)in jobs().split('\t')[0]and external.poll()is None
  check('controller kill/restart preserves the external job identity and permits subsequent DML')
  if os.environ.get('FOREIGN_DDL_PROOF_FAULT')=='1':
   c.stop(server,crash=True)
   proof=json.dumps(adopted['proof'],separators=(',',':'))
   c.sql(f"UPDATE tidb_cdc.ddl_adoptions SET proof_json=JSON_SET(proof_json,'$.table_id',{adopted['proof']['table_id']+1}) WHERE feed='{c.key('main')}' AND job_id={job}",True)
   server=c.launch(binary=binary);c.sql(f'UPDATE {db}.t SET n=9000006,v=CONCAT(CHAR(114,111,119,95),6) WHERE id=6')
   for _ in range(20):
    assert str(job)==jobs().split('\t')[0]and external.poll()is None
    assert c.sql(f'SELECT CAST(n AS SIGNED) FROM {db}.t WHERE id=6',True)!='9000006'
    time.sleep(.1)
   c.wait(lambda:request('GET','changefeeds/main')['state']=='failed','invalid imported identity fails feed')
   receipt['identity_fault_status']=request('GET','changefeeds/main')
   c.stop(server);c.sql(f"UPDATE tidb_cdc.ddl_adoptions SET proof_json=CONVERT(X'{proof.encode().hex()}' USING utf8mb4) WHERE feed='{c.key('main')}' AND job_id={job}",True)
   server=c.launch(binary=binary);request('POST','changefeeds/main/resume',{})
   c.wait(lambda:c.sql(f'SELECT CAST(n AS SIGNED) FROM {db}.t WHERE id=6',True)=='9000006','DML after restoring imported physical identity',attempts=100)
   assert str(job)==jobs().split('\t')[0]
   check('a mismatched durable physical-table identity blocks delivery and never resubmits the external job')
  c.sql(f'CREATE TABLE {db}.t_like LIKE {db}.t;UPDATE {db}.t SET n=9000003,v=CONCAT(CHAR(114,111,119,95),3) WHERE id=3')
  for _ in range(10):
   assert str(job)in jobs().split('\t')[0]
   assert c.sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name='t_like'",True)=='0'
   time.sleep(.1)
  check('dependent CREATE TABLE LIKE waits behind the imported index without resubmitting it')
 if form=='partial':c.sql(f'ADMIN ALTER DDL JOBS {job} MAX_WRITE_SPEED=0',True)
 c.sql('SET GLOBAL tidb_ddl_reorg_worker_cnt=4;SET GLOBAL tidb_ddl_reorg_batch_size=256',True)
 c.wait(lambda:not jobs(),'external index completes',attempts=3000);assert external.wait(timeout=30)==0,(c.run/'external-index.log').read_text();caught();assert delivered()
 if not receipt['expected_blocked']:
  assert c.sql(f'SELECT CAST(n AS SIGNED) FROM {db}.t WHERE id=3',True)=='9000003'
  assert c.sql(f"SELECT CAST(done AS UNSIGNED) FROM tidb_cdc.ddl_adoptions WHERE feed='{c.key('main')}' AND job_id={job}",True)=='1'
 assert c.sql(f"SELECT COUNT(*) FROM information_schema.ddl_jobs WHERE DB_NAME='{db}' AND TABLE_NAME='t' AND JOB_TYPE LIKE 'add index%'",True)=='1'
 events=[json.loads(line)for line in trace.read_text().splitlines()];alters=[e for e in events if e.get('command')==3 and e.get('sql','').startswith('/*ticdc-rs:')and'ALTER TABLE'in e['sql']and db in e['sql']];assert not alters,alters
 receipt['user_ddl_executions']=0;receipt['first_index_target_jobs']=1
 check('completion resumes delivery without resubmitting the external DDL')
 metadata=f"SELECT INDEX_NAME,NON_UNIQUE,SEQ_IN_INDEX,COALESCE(CAST(SUB_PART AS CHAR),'-'),IS_VISIBLE,INDEX_TYPE FROM information_schema.statistics WHERE table_schema='{db}' AND table_name='t' ORDER BY INDEX_NAME,SEQ_IN_INDEX"
 assert c.sql(metadata)==c.sql(metadata,True)
 assert c.sql(f'SELECT id,CAST(n AS SIGNED),v FROM {db}.t WHERE id BETWEEN 1 AND 3 ORDER BY id')==c.sql(f'SELECT id,CAST(n AS SIGNED),v FROM {db}.t WHERE id BETWEEN 1 AND 3 ORDER BY id',True)
 c.sql(f'ADMIN CHECK TABLE {db}.t',True,timeout=180)
 if form=='partial':
  assert '`n` > 100'in c.sql(f'SHOW CREATE TABLE {db}.t',True)
 if form!='invisible':
  condition={'expression':'n+1=9000002','prefix':'v=CONCAT(CHAR(114,111,119,95),1)'}.get(form,'n=9000001')
  assert c.sql(f'SELECT id FROM {db}.t FORCE INDEX(idx_n) WHERE {condition}',True)=='1'
 check('completed index visibility, uniqueness, prefix metadata and indexed rows match the source; ADMIN CHECK TABLE succeeds')
 if not receipt['expected_blocked'] and os.environ.get('FOREIGN_DDL_CANCELLATION')=='1':
  c.stop(server)
  c.sql('SET GLOBAL tidb_ddl_reorg_worker_cnt=1;SET GLOBAL tidb_ddl_reorg_batch_size=32',True)
  query=index_sql('idx_cancel');c.sql(query,timeout=180);ts=source_ts(query)
  c.sql(f"UPDATE tidb_cdc.ddl_ts_v1 SET ddl_ts='{ts}',finished=1 WHERE {where} AND table_id={table}",True)
  def submit(query,name):
   out=(c.run/(name+'.log')).open('w');proc=subprocess.Popen(['mysql','--protocol=tcp','-h127.0.0.1',f'-P{c.down_port}','-uroot','-e',query],env=env,stdout=out,stderr=out);resources.append((proc,out));c.wait(jobs,name+' running');return proc,int(jobs().split('\t')[0])
  wrong_query=query.replace('INVISIBLE','VISIBLE')if form=='invisible'else query.replace('n>100','n>200')if form=='partial'else f'ALTER TABLE {db}.t ADD INDEX idx_cancel(id)'
  receipt['wrong_definition']='visibility'if form=='invisible'else'predicate'if form=='partial'else'columns'
  wrong,wrong_id=submit(wrong_query,'wrong-index')
  c.sql(f'UPDATE {db}.t SET n=9000004,v=CONCAT(CHAR(114,111,119,95),4) WHERE id=4');server=c.launch(binary=binary)
  for _ in range(20):
   assert str(wrong_id)==jobs().split('\t')[0]
   assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.ddl_adoptions WHERE feed='{c.key('main')}' AND job_id={wrong_id}",True)=='0'
   assert c.sql(f'SELECT CAST(n AS SIGNED) FROM {db}.t WHERE id=4',True)!='9000004'
   time.sleep(.1)
  check('a same-name external index with the wrong definition is refused without permitting subsequent DML')
  c.stop(server);receipt['wrong_cancel_result']=c.sql(f'ADMIN CANCEL DDL JOBS {wrong_id}',True);c.wait(lambda:not jobs(),'wrong index rollback',attempts=1200);assert wrong.wait(timeout=30)!=0
  correct,correct_id=submit(query,'cancelled-index');server=c.launch(binary=binary)
  c.wait(lambda:c.sql(f'SELECT CAST(n AS SIGNED) FROM {db}.t WHERE id=4',True)=='9000004','DML under corrected independent index',attempts=200)
  caught();assert str(correct_id)==jobs().split('\t')[0]
  receipt['cancelled_adopted_id']=correct_id;receipt['cancel_result']=c.sql(f'ADMIN CANCEL DDL JOBS {correct_id}',True)
  c.wait(lambda:request('GET','changefeeds/main')['state']=='failed','cancelled adopted job fails feed')
  c.sql(f'UPDATE {db}.t SET n=9000005,v=CONCAT(CHAR(114,111,119,95),5) WHERE id=5');time.sleep(.5)
  assert c.sql(f'SELECT CAST(n AS SIGNED) FROM {db}.t WHERE id=5',True)!='9000005'
  check('cancelling an accepted independent job fails the feed and prevents later DML delivery')
  request('DELETE','changefeeds/main');assert not jobs();assert correct.wait(timeout=30)!=0
  assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.ddl_adoptions WHERE feed='{c.key('main')}'",True)=='0'
  check('remove waits for rollback and deletes imported job records without taking submission ownership')
 events=[json.loads(line)for line in trace.read_text().splitlines()]
 alters=[e for e in events if e.get('command')==3 and e.get('sql','').startswith('/*ticdc-rs:')and'ALTER TABLE'in e['sql']and db in e['sql']];assert not alters,alters
 receipt['user_ddl_executions']=0
 legacy=tuple(map(int,os.environ.get('SQL_TARGET_TIDB_VERSION','v8.5.8').lstrip('v').split('.')[:3]))<(8,5,0)
 if legacy:
  admin=[e['sql']for e in events if e.get('command')in[3,22]and e.get('sql','').startswith('ADMIN SHOW DDL JOB')]
  assert any(q.startswith('ADMIN SHOW DDL JOBS 1')for q in admin)and any(q.startswith('ADMIN SHOW DDL JOB QUERIES ')for q in admin),admin
  receipt['legacy_query_proof']=dict(show_jobs=True,show_queries=True)
 capacities=list(map(int,re.findall(r'SQL control pool initialized capacity=(\d+)','\n'.join(p.read_text()for p in c.run.glob('server-*.log')))))
 assert capacities and set(capacities)=={int(os.environ.get('FOREIGN_DDL_EXPECT_CAPACITY','4'))},capacities
 receipt['observed_control_capacities']=capacities
 receipt['completed']=True
finally:
 c.cleanup()
 for proc,log in reversed(resources):
  if proc.poll()is None:proc.terminate();proc.wait(timeout=15)
  log.close()
 target.stop()
 receipt['binary_unchanged']=sha(binary)==digest;receipt['owned_processes_stopped']=all(p.poll()is not None for p,_ in resources+c.servers)and target.proc is None and target.cid is None and not target.cluster
 (c.run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',c.run/'verification.json',flush=True)
