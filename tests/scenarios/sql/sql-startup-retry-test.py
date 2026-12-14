#!/usr/bin/env python3
"""A real SQL initialization timeout retains its source frontier and is cancellable."""
from pathlib import Path
import hashlib,json,os,subprocess,time,urllib.request
import control_test as c
import shared_sql_target as target
source=int(os.environ.get('STARTUP_SOURCE_OFFSET','0'))
c.up_port=4000+source;c.base.update(UPSTREAM=f'mysql://root@127.0.0.1:{c.up_port}',PD=f'http://127.0.0.1:{2379+source}',STATUS=f'http://127.0.0.1:{10080+source}')
binary=Path(os.environ['SQL_STARTUP_BINARY']).resolve()
def sha(p):
 with Path(p).open('rb')as f:return hashlib.file_digest(f,'sha256').hexdigest()
digest=sha(binary);db='startup_'+hashlib.sha256(c.run.name.encode()).hexdigest()[:12];checks=[];resources=[]
receipt=dict(completed=False,binary=dict(path=str(binary),sha256=digest),checks=checks)
control=c.run/'relay.json';wire=c.run/'relay.jsonl'
def set_fault(value):
 tmp=control.with_suffix('.tmp');tmp.write_text(json.dumps(value));tmp.replace(control)
def records():return [json.loads(line)for line in wire.read_text().splitlines()]if wire.exists()else[]
def delays():return [r for r in records()if r['kind']=='response_delay']
def api(method,path,body=None):
 req=urllib.request.Request(f'http://127.0.0.1:{c.port}/api/v2/'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
 with urllib.request.urlopen(req,timeout=45)as response:return json.load(response)
def state(feed='main'):
 value=api('GET','changefeeds/'+feed);assert value['state']!='failed',(value,c.run);return value
def passed(message):checks.append(message);print('PASS:',c.label,'SQL startup',message,flush=True)
try:
 target.start();receipt.update(backend=c.label,version=c.sql('SELECT VERSION()',True))
 setup=f'CREATE DATABASE {db};CREATE TABLE {db}.a(id INT PRIMARY KEY,n INT);CREATE TABLE {db}.b(id INT PRIMARY KEY,n INT);INSERT INTO {db}.a VALUES(1,0);INSERT INTO {db}.b VALUES(1,0)';c.sql(setup);c.sql(setup,True)
 relay=17110+c.offset;set_fault(dict(mode='delay',match='information_schema.schemata',delay_ms=600))
 output=open(c.run/'relay.log','w');proxy=subprocess.Popen(['python3',str(c.root/'tests/scenarios/support/sql_timeout_proxy.py'),str(relay),str(c.down_port),str(control),str(wire)],env=dict(c.base,SQL_PROXY_TRACE_FULL='1'),stdout=output,stderr=output);resources.append((proxy,output))
 c.wait(wire.exists,'startup SQL relay');server=c.launch(binary=binary)
 uri=c.base['DOWNSTREAM'].rsplit(':',1)[0]+':'+str(relay)
 start=int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
 api('POST','changefeeds',dict(changefeed_id='main',start_ts=start,sink_uri=uri+'/?read-timeout=300ms',replica_config=dict(filter=dict(rules=[db+'.a']))))
 c.wait(lambda:len(delays())>=2,'two startup SQL attempts hit the real socket deadline')
 assert state()['state']=='normal'and state()['checkpoint_ts']==start
 assert c.sql("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='tidb_cdc' AND table_name='checkpoints'",True)=='0'
 assert any('worker startup retry:'in p.read_text()for p in c.run.glob('server-*.log'))
 passed('two socket timeouts during metadata initialization retain a normal task and its initial frontier without a checkpoint table')
 point=c.gc_point(c.key('main'));receipt['startup_gc_point']=point;receipt['start_ts']=start
 assert 0<int(point['safe_point'])<=start-1,point
 passed('the source GC service point protects the initial TSO while no durable SQL checkpoint exists')
 set_fault({});c.sql(f'UPDATE {db}.a SET n=42 WHERE id=1')
 barrier=int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
 c.wait(lambda:state()['checkpoint_ts']>=barrier,'startup retry finishes after downstream responses recover',attempts=1800)
 assert c.sql(f'SELECT n FROM {db}.a',True)=='42'
 passed('response recovery reconnects initialization and delivers the actual CDC update above the retained source frontier')
 api('DELETE','changefeeds/main')
 before=len(delays());set_fault(dict(mode='delay',match='information_schema.schemata',delay_ms=15000))
 api('POST','changefeeds',dict(changefeed_id='cancel',start_ts=int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK')),sink_uri=uri+'/?read-timeout=10s',replica_config=dict(filter=dict(rules=[db+'.b']))))
 c.wait(lambda:len(delays())>before,'startup query is in flight under a ten second socket budget')
 set_fault({});began=time.monotonic();api('POST','changefeeds/cancel/pause',{});c.wait(lambda:state('cancel')['state']=='stopped','pause cancels initialization');elapsed=time.monotonic()-began
 assert elapsed<3,(elapsed,c.run);receipt['startup_pause_seconds']=elapsed
 passed('pause cancels an in-flight startup query before its ten second socket deadline and acknowledges the drained task')
 api('DELETE','changefeeds/cancel');receipt['completed']=True
finally:
 set_fault({});c.cleanup()
 for proc,output in reversed(resources):
  if proc.poll()is None:proc.terminate();proc.wait(timeout=15)
  output.close()
 target.stop();receipt.update(binary_unchanged=sha(binary)==digest,owned_processes_stopped=all(p.poll()is not None for p,_ in c.servers+resources)and target.proc is None and target.cid is None and not target.cluster)
 if wire.exists():receipt['wire']=dict(path=str(wire),sha256=sha(wire))
 (c.run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',c.run/'verification.json',flush=True)
