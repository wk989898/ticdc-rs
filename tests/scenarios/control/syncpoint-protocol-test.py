#!/usr/bin/env python3
"""Run native syncpoint SQL error and retention contracts on disposable TiDB."""
from pathlib import Path
import hashlib,json,os,subprocess
import control_test as c
import shared_sql_target as target

binary=Path(os.environ['SYNCPOINT_TEST_BINARY']).resolve()
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
digest=sha(binary);resources=[];receipt=dict(completed=False,binary=dict(path=str(binary),sha256=digest))
try:
 assert not c.is_mysql
 target.start();receipt.update(backend='TiDB',real_tikv=os.environ.get('SQL_TARGET_TIKV')=='1')
 arm=c.run/'protocol-control.json';arm.write_text('{}');wire=c.run/'protocol-wire.jsonl';proof=c.run/'protocol-proof.json'
 relay=17170+c.offset;output=open(c.run/'protocol-relay.log','w')
 proxy=subprocess.Popen(['python3',str(c.root/'tests/scenarios/support/sql_timeout_proxy.py'),str(relay),str(c.down_port),str(arm),str(wire)],env=dict(c.base,SQL_PROXY_TRACE_FULL='1'),stdout=output,stderr=output);resources.append((proxy,output))
 c.wait(wire.exists,'syncpoint protocol relay')
 uri=c.base['DOWNSTREAM'].rsplit(':',1)[0]+':'+str(relay)
 env=dict(c.base,SYNCPOINT_TEST_TARGET=uri,SYNCPOINT_TEST_ADMIN=c.base['DOWNSTREAM'],SYNCPOINT_CONTROL=str(arm),SYNCPOINT_PROOF=str(proof))
 command=[str(binary),'syncpoint::tests::real_native_retention_errors_and_mapping_reuse','--ignored','--exact','--nocapture']
 with (c.run/'protocol-test.log').open('w')as output:result=subprocess.run(command,env=env,stdout=output,stderr=subprocess.STDOUT)
 receipt.update(command=command,exit_code=result.returncode)
 assert result.returncode==0,(c.run/'protocol-test.log').read_text()[-6000:]
 value=json.loads(proof.read_text());assert value['completed']and len(value['findings'])==6,value
 receipt.update(completed=True,findings=value['findings'],proof=dict(path=str(proof),sha256=sha(proof)))
 for finding in value['findings']:print('PASS: syncpoint protocol',finding,flush=True)
finally:
 c.cleanup()
 for proc,output in reversed(resources):
  if proc.poll()is None:proc.terminate();proc.wait(timeout=15)
  output.close()
 target.stop();receipt.update(binary_unchanged=sha(binary)==digest,owned_processes_stopped=all(p.poll()is not None for p,_ in resources)and target.proc is None and not target.cluster)
 if 'wire'in globals()and wire.exists():receipt['wire']=dict(path=str(wire),sha256=sha(wire))
 (c.run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',c.run/'verification.json',flush=True)
