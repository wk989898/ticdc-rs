#!/usr/bin/env python3
"""Run the native DDL-ts recovery cases through a real SQL connection."""
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time

import control_test as c
import shared_sql_target as target

binary=Path(os.environ['DDL_TS_TEST_BINARY']).resolve()
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
digest=sha(binary)
assert digest==os.environ['DDL_TS_TEST_SHA256']
kind=os.environ.get('DDL_TS_RECOVERY_KIND','writer');assert kind in ['writer','start']
fixture='tests/fixtures/ddl-ts-'+('start-'if kind=='start'else'')+'native.json'
native=json.loads((c.root/fixture).read_text());count=len(native)
trace=c.run/'wire.jsonl';arm=c.run/'faults.json';proof=c.run/'rust-proof.json'
receipt=dict(completed=False,backend=c.label,scope=kind,test_binary=dict(path=str(binary),sha256=digest))
proxy=None;log=None
try:
    target.start();port=17100+c.offset
    with socket.socket()as s:assert s.connect_ex(('127.0.0.1',port))!=0
    log=open(c.run/'proxy.log','w')
    proxy=subprocess.Popen([sys.executable,str(c.root/'tests/scenarios/support/sql_timeout_proxy.py'),str(port),str(c.down_port),str(arm),str(trace)],stdout=log,stderr=log)
    for _ in range(100):
        assert proxy.poll()is None,c.run
        if trace.exists()and'listening'in trace.read_text():break
        time.sleep(.05)
    else:raise AssertionError('DDL-ts protocol relay startup')
    uri=f'mysql://root:{"ticdc-rs-demo"if c.is_mysql else ""}@127.0.0.1:{port}'
    env=dict(os.environ,DDL_TS_TEST_TARGET=uri,DDL_TS_TEST_ADMIN=c.base['DOWNSTREAM'],DDL_TS_CONTROL=str(arm),DDL_TS_PROOF=str(proof),DDL_TS_WIRE=str(trace))
    test='real_native_ddl_ts_start_merge'if kind=='start'else'real_native_ddl_ts_recovery_and_cleanup'
    command=[str(binary),'--ignored','--exact','ddl_ts::tests::'+test,'--test-threads=1','--nocapture']
    output=c.run/'rust.log'
    with output.open('w')as stream:r=subprocess.run(command,env=env,stdout=stream,stderr=subprocess.STDOUT,timeout=300)
    receipt.update(command=command,exit_code=r.returncode,log=dict(path=str(output),sha256=sha(output)))
    assert r.returncode==0,output.read_text()[-8000:]
    actual=json.loads(proof.read_text());assert actual['completed']and len(actual['findings'])==count
    assert [f['name']for f in actual['findings']]==[f['name']for f in native]
    if kind=='writer':assert [f['operation']for f in actual['findings']]==[f['operation']for f in native]
    events=[json.loads(line)for line in trace.read_text().splitlines()]
    assert not any(e.get('command')==22 for e in events),c.run
    queries=[e['sql']for e in events if e['kind']=='request'and e.get('command')==3]
    assert all(case['query']in queries for case in native),c.run
    injected=[e for e in events if e['kind']=='injected_server_error']
    expected=sum((1 if f['fault'].startswith('metadata_')or f['fault']=='missing_database'else 2 if f['fault']=='retry'else 3 if f['fault']in['create_fail','retry_fail']else 0)for f in native)
    assert len(injected)==expected,(len(injected),expected,c.run)
    assert any(e['kind']=='server_error'and e['code']==1146 for e in events)
    if kind=='writer':assert any(e['kind']=='injected_server_error'and e['code']==1049 for e in events)
    receipt.update(completed=True,native_fixture=dict(path=fixture,sha256=sha(c.root/fixture)),proof=dict(path=str(proof),sha256=sha(proof)),native_cases=count,injected_errors=len(injected),metadata_prepares=0)
    for finding in actual['findings']:print('PASS:',c.label,'native DDL-ts',kind,finding['name'],flush=True)
finally:
    if proxy is not None:
        if proxy.poll()is None:proxy.terminate();proxy.wait(timeout=15)
        log.close()
    target.stop()
    receipt.update(binary_unchanged=sha(binary)==digest,owned_processes_stopped=(proxy is None or proxy.poll()is not None)and target.proc is None and target.cid is None)
    if trace.exists():receipt['wire']=dict(path=str(trace),sha256=sha(trace))
    (c.run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',c.run/'verification.json',flush=True)
