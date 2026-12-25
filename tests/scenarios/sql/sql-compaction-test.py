#!/usr/bin/env python3
"""Observe complete-source-event compaction and atomic recovery over real CDC."""
import shared_sql_target as target
import os
import subprocess
from pathlib import Path
import hashlib

root=Path(__file__).resolve().parents[3]
binary=Path(os.environ.get('SQL_COMPACTION_BINARY',root/'target/debug/ticdc-rs')).resolve()
old=os.environ.get('SQL_COMPACTION_EXPECT_OLD')=='1'
if not old:
 ordered_binary=Path(os.environ.get('ORDERED_BINARY',root/'target/sorter-txn/debug/ticdc-rs')).resolve()
 if 'ORDERED_BINARY' not in os.environ:
  # Keep the table binary intact for the rest of the catalog suite.
  subprocess.run(['cargo','build','--locked','--features','sorter-txn','--target-dir',str(root/'target/sorter-txn')],cwd=root,check=True)
target.start()
from control_test import *
db='compact_'+re.sub('[^A-Za-z0-9]','_',run.name)
trace=run/'protocol.jsonl';arm=run/'commit-arm';resources=[];checks=[];proofs=[]
receipt=dict(completed=False,binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),backend=label,previous_writer_probe=old,checks=checks,proofs=proofs)
def check(message):checks.append(message);print('PASS:',label,'SQL compaction',message,flush=True)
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
def create(feed,scope,limit=256,memory=64<<20,ordered=False):
 uri=re.sub(r':\d+$',':'+str(17100+offset),base['DOWNSTREAM'])+f'?worker-count=1&safe-mode=true&max-txn-row={limit}&multi-stmt-enable=false'
 # Default span dispatchers commit independently even with one SQL worker.
 if ordered:
  if not is_mysql:uri+='&tidb-txn-mode=pessimistic'
 request('POST','changefeeds',dict(changefeed_id=feed,sink_uri=uri,start_ts=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK')),replica_config=dict(memory_quota=memory,filter=dict(rules=[scope+'.*']))));caught(feed)
def pause(feed):
 request('POST','changefeeds/'+feed+'/pause');wait(lambda:request('GET','changefeeds/'+feed)['state']=='stopped','paused compaction input')
def entries():return [json.loads(line) for line in trace.read_text().splitlines()]
def dml(scope,start):return [v['sql'] for v in entries()[start:] if v['kind'] in ['query','execute'] and re.match(r'^(INSERT INTO|REPLACE INTO|UPDATE|DELETE FROM)\s+`'+scope+r'`\.',v.get('sql',''))]
def commit(query):
 value=json.loads(sql('BEGIN;'+query+';COMMIT;SELECT @@tidb_last_txn_info'));return int(value['commit_ts'])
def same(scope,columns='*'):
 q=f'SELECT {columns} FROM {scope}.a ORDER BY id';assert sql(q)==sql(q,True),(scope,run)
def compact_case(feed,limit,lost=False):
 scope=db+'_'+feed;ddl=f'CREATE DATABASE {scope};CREATE TABLE {scope}.a(id INT PRIMARY KEY,v INT)';sql(ddl);sql(ddl,True);create(feed,scope,limit);pause(feed)
 points=[commit(q) for q in [f'INSERT INTO {scope}.a VALUES(1,1)',f'UPDATE {scope}.a SET v=2 WHERE id=1',f'UPDATE {scope}.a SET v=3 WHERE id=1',f'DELETE FROM {scope}.a WHERE id=1',f'INSERT INTO {scope}.a VALUES(1,4)']]
 assert points==sorted(set(points)) and sql(f'SELECT COUNT(*) FROM {scope}.a',True)=='0'
 # Resume only once the entire test window is available. A partial
 # resolved frontier legitimately produces more than one compacted batch.
 if not old:
  wait(lambda:all(p['resolved']>=points[-1] for p in request('GET','/api/rust/source/subscriptions')['shared_producers']),'complete SQL compaction backlog')
 if lost:arm.write_text(f'`{scope}`.`a`')
 begin=len(entries());request('POST','changefeeds/'+feed+'/resume',{});caught(feed);same(scope)
 queries=dml(scope,begin);ops=[s.split()[0] for s in queries]
 expected=['REPLACE','DELETE','REPLACE'] if limit==2 else ['REPLACE']
 if old:expected=['REPLACE','DELETE','REPLACE','DELETE','REPLACE','DELETE','REPLACE']
 # When the COMMIT response is lost, there is no in-transaction SQL
 # checkpoint to distinguish success from rollback. Retry the same safe DML.
 if lost:
  assert ops==expected*2 and queries[:len(expected)]==queries[len(expected):],(feed,points,queries,run)
 else:
  assert ops==expected,(feed,points,queries,run)
 if lost:
  dropped=[v for v in entries()[begin:] if v['kind']=='dropped_successful_commit_response'];assert len(dropped)==1 and dropped[0]['ok_packet'].startswith('00')
  stop(server);globals()['server']=launch(binary=binary);caught(feed);same(scope);assert dml(scope,begin)==queries
 proofs.append(dict(kind='lost_commit_ack' if lost else 'complete_event_compaction',feed=feed,source_commits=points,sql=queries,checkpoint=request('GET','changefeeds/'+feed)['checkpoint_ts']))
 request('DELETE','changefeeds/'+feed)

def check_compaction_boundaries():
    scope = db + '_boundaries'
    setup = f"""CREATE DATABASE {scope}; USE {scope};
        CREATE TABLE letters(id VARCHAR(20) COLLATE utf8mb4_general_ci PRIMARY KEY, v INT)
          DEFAULT CHARSET=utf8mb4;
        INSERT INTO letters VALUES ('K',1);
        CREATE TABLE filtered(id INT PRIMARY KEY, v INT);
        INSERT INTO filtered VALUES (1,1)"""
    for downstream in (False, True):
        sql(setup, downstream)
        assert sql("SELECT _utf8mb4'K' COLLATE utf8mb4_general_ci = _utf8mb4'k'", downstream) == '0'
    start = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    # Queue independent commits before starting the feed to exercise compaction.
    sql(f"""USE {scope}; INSERT INTO letters VALUES ('k',2); DELETE FROM letters WHERE id='K';
        DELETE FROM filtered; INSERT INTO filtered VALUES (1,3); DELETE FROM filtered""")
    request('POST', 'changefeeds', {
        'changefeed_id': 'boundaries', 'sink_uri': base['DOWNSTREAM'], 'start_ts': start,
        'replica_config': {'filter': {'rules': [scope + '.*'], 'event_filters': [
            {'matcher': [scope + '.filtered'], 'ignore_event': ['insert']},
        ]}},
    })
    caught('boundaries')
    for name, expected in [('letters', 'k\t2'), ('filtered', '')]:
        query = f'SELECT * FROM {scope}.{name} ORDER BY id'
        assert sql(query) == sql(query, True) == expected, (name, run)
    request('DELETE', 'changefeeds/boundaries')
    check('distinct collated keys and consecutive filtered deletes survive backlog replay')

try:
 print('SQL compaction artifacts:',run,flush=True)
 log=open(run/'proxy.log','w');proxy=subprocess.Popen(['python3',str(root/'tests/scenarios/support/sql_commit_proxy.py'),str(17100+offset),str(down_port),str(arm),str(trace)],env=dict(base,SQL_PROXY_TRACE='1'),stdout=log,stderr=log);resources.append((proxy,log));wait(trace.exists,'SQL trace relay')
 server=launch(binary=binary)
 compact_case('whole',256);check('five source commits preserve their final value and follow the recorded whole-window SQL shape')
 if not old:
  check_compaction_boundaries()
  compact_case('limit',2);check('whole source events respect max-txn-row=2 and compact into REPLACE, DELETE, REPLACE windows')
  compact_case('ack',256,True);check('a lost COMMIT reply retries identical safe DML once and confirmed progress survives restart')
  stop(server)
  atomic = dict(binary=ordered_binary, directory=run/'atomic-state', cluster_id=cdc_cluster+'-atomic')
  server=launch(**atomic)
  scope=db+'_atomic';ddl=f'CREATE DATABASE {scope};CREATE TABLE {scope}.a(id INT PRIMARY KEY,v INT);CREATE TABLE {scope}.b LIKE {scope}.a;INSERT INTO {scope}.a VALUES(1,0);INSERT INTO {scope}.b VALUES(1,10)';sql(ddl);sql(ddl,True);create('atomic',scope,ordered=True);pause('atomic')
  log=open(run/'blocker.log','w+');held=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',f'SELECT CONNECTION_ID();BEGIN;SELECT v FROM {scope}.b WHERE id=1 FOR UPDATE;SELECT SLEEP(180)'],env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo' if is_mysql else ''),stdout=log,stderr=log);locks.append((held,log))
  def locked():log.seek(0);return len(log.read().splitlines())>=2
  wait(locked,'hold second table row');log.seek(0);connection=int(log.readline());lock_connections.append(connection)
  points=[commit(f'UPDATE {scope}.a SET v={i} WHERE id=1;UPDATE {scope}.b SET v={10+i} WHERE id=1') for i in range(1,6)]
  begin=len(entries());request('POST','changefeeds/atomic/resume',{})
  # The ordered safe-mode UPDATE first deletes its old row and blocks there.
  def blocked():return sql(f"SELECT COUNT(*) FROM information_schema.{'processlist' if is_mysql else 'cluster_processlist'} WHERE INSTR(INFO,'DELETE FROM `{scope}`.`b`')>0 AND ID!=CONNECTION_ID()",True)!='0'
  wait(blocked,'ordered second table blocked before COMMIT')
  queries=dml(scope,begin);assert any(q.startswith('REPLACE INTO `'+scope+'`.`a`') for q in queries),queries
  assert sql(f'SELECT v FROM {scope}.a',True)=='0' and sql(f'SELECT v FROM {scope}.b',True)=='10'
  assert request('GET','changefeeds/atomic')['checkpoint_ts']<points[0]
  sql(f'ALTER TABLE {scope}.a ADD COLUMN extra INT DEFAULT 9')
  assert sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{scope}' AND table_name='a' AND column_name='extra'",True)=='0'
  stop(server,crash=True);assert sql(f'SELECT v FROM {scope}.a',True)=='0'
  sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {connection}',True);lock_connections.remove(connection);held.wait(timeout=15)
  server=launch(**atomic);caught('atomic');same(scope);assert sql(f'SELECT * FROM {scope}.b')==sql(f'SELECT * FROM {scope}.b',True)
  proofs.append(dict(kind='cross_table_kill_ddl_barrier',source_commits=points,blocked_sql=queries,checkpoint=request('GET','changefeeds/atomic')['checkpoint_ts']))
  request('DELETE','changefeeds/atomic');check('ordered cross-table writes stay invisible and retain their checkpoint across kill -9; recovery applies rows before the later DDL')
  stop(server)
  server=launch(binary=binary)
  scope=db+'_bounded';ddl=f'CREATE DATABASE {scope};CREATE TABLE {scope}.a(id INT PRIMARY KEY,v LONGBLOB)';sql(ddl);sql(ddl,True);create('bounded',scope,memory=1<<20);pause('bounded')
  points=[commit(f'INSERT INTO {scope}.a VALUES'+','.join(f"({i},REPEAT('x',8192))" for i in range(1,301))),commit(f"UPDATE {scope}.a SET v=REPEAT('y',8192)"),commit(f"DELETE FROM {scope}.a WHERE id=1;UPDATE {scope}.a SET v='z' WHERE id=2")]
  request('POST','changefeeds/bounded/resume',{});caught('bounded');same(scope,'id,LENGTH(v),SHA2(v,256)')
  native_config=request('GET','changefeeds/bounded')['config'];assert native_config['memory_quota']==1<<20,native_config
  request('DELETE','changefeeds/bounded')
  # Native DTOs intentionally omit the Rust sorter counters, and a single
  # capture runs its local worker without a remote maintainer task. Keep the
  # native data/limit check above, then observe the same bounded SQL path via
  # the rich extension API, with the existing target as its no-snapshot base.
  api('POST',body=dict(changefeed_id='observed',filter=dict(rules=[scope+'.*']),snapshot=False,start_ts=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK')),sorter=dict(memory_quota_bytes=1<<20,disk_quota_bytes=64<<20)),expected=201)
  caught('observed');pause('observed')
  def node_usage():
   return request('GET','/api/rust/source/subscriptions')['node_store']
  before=node_usage()
  observed=[commit(f"UPDATE {scope}.a SET v=REPEAT('x',8192)"),commit(f"UPDATE {scope}.a SET v=REPEAT('y',8192)")]
  request('POST','changefeeds/observed/resume',{});caught('observed');same(scope,'id,LENGTH(v),SHA2(v,256)')
  stats=info('observed')['sorter_stats'];(run/'bounded-stats.json').write_text(json.dumps(stats,indent=2)+'\n')
  assert 0<stats['max_batch_rows']<=256 and 0<stats['max_batch_bytes']<=(1<<20)//4,stats
  # A local reader borrows the raw values. The feed records reads and SQL
  # writes, while the shared producer owns the only raw sorter writes.
  after=node_usage()
  rows=int(sql(f'SELECT COUNT(*) FROM {scope}.a'))
  assert rows*8192>2<<20 and stats['peak_disk_bytes']>0,stats
  assert after['local_source_rows']-before['local_source_rows']>=len(observed)*rows,(before,after)
  assert after['local_source_bytes']-before['local_source_bytes']>=len(observed)*rows*8192,(before,after)
  assert stats['telemetry']['sorter_write']['rows']==0,stats
  assert stats['telemetry']['sorter_read']['bytes']>=len(observed)*rows*8192,stats
  assert stats['telemetry']['sql_write']['rows']==len(observed)*rows,stats
  proofs.append(dict(kind='oversized_event_fallback',source_commits=points,observed_source_commits=observed,native_memory_quota_bytes=native_config['memory_quota'],memory_quota_bytes=1<<20,stats=stats));request('DELETE','changefeeds/observed')
  check('oversized complete events use the bounded single-event path within a 1 MiB feed memory quota and preserve the later small transaction')
 stop(server);receipt['completed']=True
finally:
 cleanup()
 for proc,log in reversed(resources):
  if proc.poll() is None:proc.terminate();proc.wait(timeout=15)
  log.close()
 receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==receipt['binary_sha256'],owned_processes_stopped=all(proc.poll() is not None for proc,_ in servers+resources))
 if trace.exists():receipt['protocol_trace']=dict(path=str(trace),sha256=hashlib.sha256(trace.read_bytes()).hexdigest())
 (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)
