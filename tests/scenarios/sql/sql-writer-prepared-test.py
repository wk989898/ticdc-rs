#!/usr/bin/env python3
"""A full prepared-writer burst must retain its separate preparation slot."""
from pathlib import Path
import os,time,json,hashlib,urllib.request
import control_test as c
import shared_sql_target as target
binary=Path(os.environ['WRITER_CACHE_BINARY']);c.up_port=4000;c.base.update(UPSTREAM='mysql://root@127.0.0.1:4000',PD='http://127.0.0.1:2379',STATUS='http://127.0.0.1:10080')
db='prep_'+hashlib.sha256(c.run.name.encode()).hexdigest()[:12];receipt=dict(completed=False,expected=os.environ.get('EXPECT_PROGRESS','1')=='1')
def api(method,path,body=None):
 req=urllib.request.Request(f'http://127.0.0.1:{c.port}/api/v2/'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
 with urllib.request.urlopen(req,timeout=45)as r:return json.load(r)
def caught():
 ts=int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'));c.wait(lambda:api('GET','changefeeds/main')['checkpoint_ts']>=ts,'prepared source barrier')
try:
 target.start();setup=f'CREATE DATABASE {db};CREATE TABLE {db}.a(id INT PRIMARY KEY,n INT);INSERT INTO {db}.a VALUES(1,0),(2,0)';c.sql(setup);c.sql(setup,True);server=c.launch(binary=binary)
 api('POST','changefeeds',dict(changefeed_id='main',sink_uri=c.base['DOWNSTREAM']+'?worker-count=2&multi-stmt-enable=false&cache-prep-stmts=true',start_ts=int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK')),replica_config=dict(filter=dict(rules=[db+'.*']))));caught();api('POST','changefeeds/main/pause',{})
 c.sql(f'UPDATE {db}.a SET n=1 WHERE id=1;UPDATE {db}.a SET n=2 WHERE id=2');api('POST','changefeeds/main/resume',{})
 samples=[];deadline=time.monotonic()+8
 while time.monotonic()<deadline:
  v=api('GET','changefeeds/main');assert v['state']!='failed',v
  n=c.sql(f'SELECT SUM(n) FROM {db}.a',True);samples.append(dict(checkpoint=v['checkpoint_ts'],sum=n))
  if n=='3':break
  time.sleep(.1)
 receipt.update(samples=samples,progressed=samples[-1]['sum']=='3',binary=dict(path=str(binary),sha256=hashlib.sha256(binary.read_bytes()).hexdigest()))
 assert receipt['progressed']==receipt['expected'],(receipt,c.run)
 receipt['completed']=True;print('PASS: prepared saturation progressed='+str(receipt['progressed']),flush=True)
finally:
 c.cleanup();target.stop();receipt['owned_processes_stopped']=all(p.poll()is not None for p,_ in c.servers)and target.proc is None and target.cid is None
 (c.run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',c.run/'verification.json',flush=True)
