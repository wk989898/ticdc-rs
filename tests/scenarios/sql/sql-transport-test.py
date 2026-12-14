#!/usr/bin/env python3
"""Check typed SQL transport, protocol modes, server limits and atomic fallback."""
import shared_sql_target as target
target.start()
from control_test import *
import hashlib
import struct

binary=Path(os.environ.get('SQL_TRANSPORT_BINARY',root/'target/debug/ticdc-rs')).resolve()
db='compact_'+re.sub('[^A-Za-z0-9]','_',run.name)
trace=run/'protocol.jsonl';arm=run/'commit-arm';resources=[];checks=[];proofs=[]
receipt=dict(completed=False,binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),backend=label,checks=checks,proofs=proofs,raw_rows=[])
def check(message):checks.append(message);print('PASS:',label,'SQL transport',message,flush=True)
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
def create(feed,scope,multi,cached):
 uri=re.sub(r':\d+$',':'+str(17100+offset),base['DOWNSTREAM'])+f'?has-vector-type=true&worker-count=1&safe-mode=true&max-txn-row=1&max-multi-update-row=1&multi-stmt-enable={str(multi).lower()}&cache-prep-stmts={str(cached).lower()}'
 request('POST','changefeeds',dict(changefeed_id=feed,sink_uri=uri,start_ts=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK')),replica_config=dict(force_replicate=True,filter=dict(rules=[scope+'.*']))));caught(feed)
def pause(feed):
 request('POST','changefeeds/'+feed+'/pause');wait(lambda:request('GET','changefeeds/'+feed)['state']=='stopped','paused compaction input')
def entries():return [json.loads(line) for line in trace.read_text().splitlines()]
def dml(scope,start):return [v['sql'] for v in entries()[start:] if v['kind'] in ['query','execute'] and re.match(r'^(INSERT INTO|REPLACE INTO|UPDATE|DELETE FROM)\s+`'+scope+r'`\.',v.get('sql',''))]
def commit(query):
 value=json.loads(sql('BEGIN;'+query+';COMMIT;SELECT @@tidb_last_txn_info'));return int(value['commit_ts'])
def same(scope,columns='*'):
 q=f'SELECT {columns} FROM {scope}.a ORDER BY id';assert sql(q)==sql(q,True),(scope,run)

def read_rows(scope,downstream=False):
 vector='v'if downstream and is_mysql else'VEC_AS_TEXT(v)'
 columns=f"id,s,CAST(u AS CHAR),CAST(f AS CHAR),CAST(d AS CHAR),CAST(n AS CHAR),DATE_FORMAT(t,'%Y-%m-%d %H:%i:%s.%f'),DATE_FORMAT(z,'%Y-%m-%d %H:%i:%s.%f'),HEX(b),HEX(CONVERT(c USING utf8mb4)),JSON_TYPE(JSON_EXTRACT(j,'$.n')),JSON_UNQUOTE(JSON_EXTRACT(j,'$.n')),JSON_UNQUOTE(JSON_EXTRACT(j,'$.u')),CAST(e AS UNSIGNED),{vector}"
 rows={name:sql(f'SELECT {columns} FROM {scope}.{name} ORDER BY id',downstream)for name in ['a','b']}
 receipt['raw_rows'].append(dict(scope=scope,downstream=downstream,rows=rows))
 # The engines format a DOUBLE differently (fixed versus scientific).
 # Compare exact IEEE-754 bits; DECIMAL and all other columns stay textual.
 def canonical(text):
  result=[]
  for line in text.splitlines():
   values=line.split('\t')
   for index,code in [(3,'!f'),(4,'!d')]:
    if values[index]!='NULL':values[index]=struct.pack(code,float(values[index])).hex()
   result.append('\t'.join(values))
  return '\n'.join(result)
 return {name:canonical(text)for name,text in rows.items()}
def trace_scope(scope,start):
 pattern=r'^(INSERT INTO|REPLACE INTO|UPDATE|DELETE FROM)\s+`'+scope+r'`\.'
 return [p for p in entries()[start:]if re.match(pattern,p.get('sql',''))or any(re.match(pattern,q)for q in p.get('statements',[]))]
try:
 print('SQL transport artifacts:',run,flush=True)
 multi_error=run/'multi-error';log=open(run/'proxy.log','w');proxy=subprocess.Popen(['python3',str(root/'tests/scenarios/support/sql_commit_proxy.py'),str(17100+offset),str(down_port),str(arm),str(trace)],env=dict(base,SQL_PROXY_TRACE='1',SQL_PROXY_MULTI_ERROR_FILE=str(multi_error)),stdout=log,stderr=log);resources.append((proxy,log));wait(trace.exists,'SQL transport relay')
 original_count=int(sql('SELECT CAST(@@global.max_prepared_stmt_count AS SIGNED)',True));original_packet=int(sql('SELECT CAST(@@global.max_allowed_packet AS UNSIGNED)',True))
 server=launch(binary=binary)
 for feed,multi,cached,limit,packet_limit,injected,size in [('prepared',False,True,None,None,False,4),('text',False,False,None,None,False,4),('multi',True,True,None,None,False,4),('multitext',True,False,None,None,False,4),('fallback',True,True,None,None,True,4),('noprepare',False,True,0,None,False,4),('lowprepare',False,True,1,None,False,4),('packet',True,True,None,65536,False,32)]:
  scope=db+'_'+feed
  sql('SET GLOBAL max_prepared_stmt_count='+str(original_count if limit is None else limit),True);sql('SET GLOBAL max_allowed_packet='+str(original_packet if packet_limit is None else packet_limit),True)
  columns='id BIGINT PRIMARY KEY,s TINYINT,u BIGINT UNSIGNED,f FLOAT,d DOUBLE,n DECIMAL(65,30),t DATETIME(6),z TIMESTAMP(6) NULL,b LONGBLOB,c VARCHAR(64) CHARACTER SET gbk COLLATE gbk_bin,j JSON,e ENUM(\'a\',\'β\'),v VECTOR(3)'
  ddl=f'CREATE DATABASE {scope};CREATE TABLE {scope}.a({columns});CREATE TABLE {scope}.b LIKE {scope}.a;CREATE TABLE {scope}.w(v INT)'
  sql(ddl);sql(ddl.replace('VECTOR(3)','LONGTEXT')if is_mysql else ddl,True);create(feed,scope,multi,cached);pause(feed)
  number='12345678901234567890123456789012345.123456789012345678901234567890';json_expr="JSON_OBJECT('n',CAST(-1.25e-200 AS DOUBLE),'u',CAST(18446744073709551615 AS UNSIGNED))"
  values=','.join(f"({i},-128,18446744073709551615,1.5,-1.25e-200,{number},'2020-01-02 03:04:05.123456','2020-01-02 03:04:05.654321',X'00275cff','你好',{json_expr},'β','[-0,1.5,2]')"for i in range(1,size+1))
  points=[commit(f'INSERT INTO {scope}.a VALUES'+values+f';INSERT INTO {scope}.b VALUES'+values+f';INSERT INTO {scope}.w VALUES(0),(0)')]
  points.append(commit(';'.join(f"UPDATE {scope}.{name} SET s=-127,b=X'ff005c27',c='再见',n=n-1,v=IF(id%2=0,NULL,'[3,-0,2]'),e='a'"for name in ['a','b'])+f';UPDATE {scope}.w SET v=v+1'))
  points.append(commit(';'.join(f"UPDATE {scope}.{name} SET s=-126,b=X'0027ff5c',n=n+1,v=IF(id%2=0,'[-0,1.5,2]',NULL),e='β'"for name in ['a','b'])+f';UPDATE {scope}.w SET v=v+1'))
  if injected:multi_error.write_text('`'+scope+'`.')
  start=len(entries());request('POST','changefeeds/'+feed+'/resume',{});caught(feed)
  expected=read_rows(scope);actual=read_rows(scope,True);assert expected==actual,(feed,expected,actual,run)
  weak=sql(f'SELECT v,COUNT(*) FROM {scope}.w GROUP BY v',True);assert weak=='2\t2',weak
  packets=trace_scope(scope,start);prepares=[p for p in packets if p['kind']=='prepare'and p['sql'].startswith(('INSERT','REPLACE','UPDATE','DELETE'))];executed=[p for p in packets if p['kind']=='execute'];frames=[p for p in packets if p['kind']=='multi_query']
  reuse={}
  for p in executed:reuse.setdefault((p['connection'],p['statement_id']),[]).append(p)
  reused=[dict(connection=k[0],statement_id=k[1],template=v[0]['template'],executions=len(v),distinct_parameters=len({tuple(p['parameters'])for p in v}))for k,v in reuse.items()if len({tuple(p['parameters'])for p in v})>1]
  if not cached or limit in [0,1]:assert not prepares and not executed,(feed,prepares,executed)
  if feed in ['prepared','fallback','packet']:assert prepares and executed and reused,(feed,packets)
  if feed in ['multi','multitext','fallback']:assert frames,(feed,packets)
  if feed in ['text','prepared','noprepare','lowprepare','packet']:assert not frames,(feed,frames)
  errors=[p for p in entries()[start:]if p['kind']=='injected_multi_statement_server_error']
  if injected:assert len(errors)==1 and not multi_error.exists()and any(p['kind']=='server_error'and p['code']==1242 for p in entries()[start:]),errors
  proof=dict(kind=feed,multi=multi,cached=cached,max_prepared=limit,max_packet=packet_limit,source_commits=points,checkpoint=request('GET','changefeeds/'+feed)['checkpoint_ts'],expected=expected,actual=actual,weak=weak,prepares=len(prepares),executes=len(executed),multi_frames=len(frames),reused_templates=reused,injected_errors=errors);proofs.append(proof);request('DELETE','changefeeds/'+feed);check(feed+' preserves typed rows and duplicate counts with independently observed protocol mode and template reuse')
 stop(server);receipt['completed']=True
finally:
 cleanup()
 if 'original_count'in globals():sql('SET GLOBAL max_prepared_stmt_count='+str(original_count),True);sql('SET GLOBAL max_allowed_packet='+str(original_packet),True)
 for proc,log in reversed(resources):
  if proc.poll() is None:proc.terminate();proc.wait(timeout=15)
  log.close()
 receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==receipt['binary_sha256'],owned_processes_stopped=all(proc.poll() is not None for proc,_ in servers+resources))
 if trace.exists():receipt['protocol_trace']=dict(path=str(trace),sha256=hashlib.sha256(trace.read_bytes()).hexdigest())
 (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)
