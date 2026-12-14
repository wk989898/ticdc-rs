#!/usr/bin/env python3
"""Reject visibility/predicate drift before snapshot or CDC progress commits."""
import hashlib,json,os,re
from pathlib import Path
import control_test as c
import shared_sql_target as target

source_offset=int(os.environ.get('INDEX_OPTIONS_SOURCE_OFFSET',str(c.offset)))
c.up_port=4000+source_offset
c.base.update(UPSTREAM=f'mysql://root@127.0.0.1:{c.up_port}',PD=f'http://127.0.0.1:{2379+source_offset}',STATUS=f'http://127.0.0.1:{10080+source_offset}')
os.environ['SQL_TARGET_TIKV']='1'
binary=Path(os.environ['SQL_CONTROL_BINARY']).resolve()
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
digest=sha(binary);checks=[]
receipt=dict(completed=False,binary=dict(path=str(binary),sha256=digest),checks=checks,rejections=[])
db='index_options_'+re.sub('[^a-zA-Z0-9]','_',c.run.name)

def check(message):
 checks.append(message);print('PASS: index options',message,flush=True)

def caught(feed):
 barrier=int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
 def ready():
  value=c.info(feed);assert value['state']!='failed',value
  return value['snapshot_done']and value['checkpoint_tso']>=barrier
 c.wait(ready,'index-options checkpoint',attempts=1200)
 query=f'SELECT * FROM {db}.{feed} ORDER BY id'
 assert c.sql(query)==c.sql(query,True),c.run

def failed(feed,error,checkpoint,expected_rows):
 c.wait(lambda:c.info(feed)['state']=='failed',feed+' drift failure',attempts=1200)
 value=c.info(feed);assert error in str(value),value
 assert value['checkpoint_tso']==checkpoint,value
 assert c.sql(f'SELECT COUNT(*) FROM {db}.{feed}',True)==str(expected_rows)
 receipt['rejections'].append(dict(feed=feed,checkpoint=checkpoint,status=value,expected_rows=expected_rows))

def repair(feed):
 if feed=='invisible':c.sql(f'ALTER TABLE {db}.{feed} ALTER INDEX idx INVISIBLE',True)
 else:c.sql(f'ALTER TABLE {db}.{feed} DROP INDEX idx;ALTER TABLE {db}.{feed} ADD INDEX idx(n) WHERE n>100',True)

try:
 assert not c.is_mysql
 target.start();receipt['target_version']=c.sql('SELECT VERSION()',True)
 c.sql(f'CREATE DATABASE {db}');c.sql(f'CREATE DATABASE {db}',True)
 server=c.launch(binary=binary);c.settle_preflight_visibility()
 for feed in ['invisible','partial']:
  definition='KEY idx(n) INVISIBLE'if feed=='invisible'else'KEY idx(n) WHERE n>100'
  wrong='KEY idx(n) VISIBLE'if feed=='invisible'else'KEY idx(n) WHERE n>200'
  c.sql(f'CREATE TABLE {db}.{feed}(id INT PRIMARY KEY,n BIGINT,{definition});INSERT INTO {db}.{feed} VALUES(1,150),(2,50)')
  c.sql(f'CREATE TABLE {db}.{feed}(id INT PRIMARY KEY,n BIGINT,{wrong}) COLLATE utf8mb4_bin',True)
  c.api('POST',body=dict(changefeed_id=feed,table=db+'.'+feed),expected=201)
  initial=c.info(feed)['checkpoint_tso'];error='index visibility mismatch'if feed=='invisible'else'index predicate mismatch'
  failed(feed,error,initial,0);assert c.info(feed)['rows_copied']==0
  check(feed+' mismatch blocks every snapshot row and preserves the initial checkpoint')
  repair(feed);c.api('POST','/'+feed+'/resume');caught(feed)
  assert c.info(feed)['rows_copied']==2
  check(feed+' repair and explicit resume copy the complete original snapshot')
  checkpoint=c.info(feed)['checkpoint_tso'];c.stop(server,crash=True)
  if feed=='invisible':c.sql(f'ALTER TABLE {db}.{feed} ALTER INDEX idx VISIBLE',True)
  else:c.sql(f'ALTER TABLE {db}.{feed} DROP INDEX idx;ALTER TABLE {db}.{feed} ADD INDEX idx(n) WHERE n>200',True)
  commit=int(c.sql(f"UPDATE {db}.{feed} SET n=160 WHERE id=1;SELECT JSON_EXTRACT(@@tidb_last_txn_info,'$.commit_ts')"))
  server=c.launch(binary=binary);failed(feed,error,checkpoint,2)
  assert checkpoint<commit and c.sql(f'SELECT n FROM {db}.{feed} WHERE id=1',True)=='150'
  check(feed+' drift across restart blocks subsequent CDC data and checkpoint advancement')
  repair(feed);c.api('POST','/'+feed+'/resume');caught(feed)
  assert c.info(feed)['rows_copied']==2
  c.sql(f'ADMIN CHECK TABLE {db}.{feed}',True)
  if feed=='partial':assert c.sql(f'SELECT id FROM {db}.{feed} FORCE INDEX(idx) WHERE n>100',True)=='1'
  check(feed+' repair resumes the retained CDC update without recopying and passes ADMIN CHECK TABLE')
  c.api('DELETE','/'+feed)
 # This table has no precreated target, exercising metadata-based snapshot CREATE.
 c.sql(f'CREATE TABLE {db}.snapshot(id INT PRIMARY KEY,n BIGINT,KEY idx(n) WHERE n>100);INSERT INTO {db}.snapshot VALUES(1,150),(2,50)')
 c.api('POST',body=dict(changefeed_id='snapshot',table=db+'.snapshot'),expected=201);caught('snapshot')
 assert '`n` > 100'in c.sql(f'SHOW CREATE TABLE {db}.snapshot',True)
 assert c.sql(f'SELECT id FROM {db}.snapshot FORCE INDEX(idx) WHERE n>100',True)=='1'
 c.sql(f'ADMIN CHECK TABLE {db}.snapshot',True);c.api('DELETE','/snapshot')
 check('historical snapshot CREATE retains the partial predicate and its physical indexed rows')
 receipt['completed']=True
finally:
 c.cleanup();target.stop()
 receipt['binary_unchanged']=sha(binary)==digest
 receipt['owned_processes_stopped']=all(p.poll()is not None for p,_ in c.servers)and target.proc is None and target.cid is None and not target.cluster
 (c.run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',c.run/'verification.json',flush=True)
