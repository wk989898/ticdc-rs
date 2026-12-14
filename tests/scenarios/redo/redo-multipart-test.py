#!/usr/bin/env python3
"""Single-log multipart concurrency, failed completion and durable frontiers."""
from control_test import *
from s3_test import Storage, FaultProxy
import hashlib
import shutil

binary=root/'target/debug/ticdc-rs'
binary_hash=hashlib.sha256(binary.read_bytes()).hexdigest()
store=Storage(base['S3_TEST_ENDPOINT'],base['S3_TEST_BUCKET'],base['AWS_ACCESS_KEY_ID'],base['AWS_SECRET_ACCESS_KEY'])
proxy=FaultProxy(store.endpoint,17000+offset)
uri=store.uri('multipart/'+run.name,proxy.url)
db='multipart_'+re.sub('[^A-Za-z0-9]','_',run.name)
checks=[]
base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
base.update(SNAPSHOT='1',SNAPSHOT_BATCH_SIZE='1',REDO_CACHE_DIR=str(run/'cache'),SORTER_DIR=str(run/'sorter'))
offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1',REDO_CACHE_DIR=str(run/'reader-cache'))
receipt=dict(completed=False,checks=checks,binary_sha256=binary_hash)

def check(text):
    checks.append(text);print(f'PASS: {label} redo multipart {text}',flush=True)

def capture():
    log=open(run/f'capture-{len(servers)}.log','w')
    proc=subprocess.Popen([str(binary),'redo','capture','--storage',uri,'--filter',db+'.*','--no-apply','--flush-concurrency','2'],env=base,stdout=log,stderr=log)
    servers.append((proc,log));return proc

def captured(proc):
    point=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        assert proc.poll() is None,(proc.returncode,run)
        m=store.meta(uri);return m['capture']['snapshot_done'] and m['resolved']>=point
    wait(ready,'multipart capture frontier',attempts=1800)

def command(binary,*args):
    result=subprocess.run([str(binary),'redo',*args,'--storage',uri],env=offline,text=True,capture_output=True,timeout=180)
    (run/f'command-{time.time_ns()}.log').write_text(result.stdout+result.stderr)
    assert result.returncode==0,(args,result.stderr,run)

def equal():
    query=f'SELECT id,LENGTH(b),SHA2(b,256) FROM {db}.a ORDER BY id'
    assert sql(query)==sql(query,True),(sql(query),sql(query,True),run)

def failure(mode,value):
    proc=capture();captured(proc)
    before=store.root(uri);native=store.native_meta(uri)
    event_start=len(proxy.multipart_events)
    proxy.arm(mode)
    tx=json.loads(sql(f"UPDATE {db}.a SET b=REPEAT('{value}',5767168) WHERE id=1; SELECT @@tidb_last_txn_info"))['commit_ts']
    assert proc.wait(timeout=90)==1,(mode,run)
    wait(lambda:proxy.parts_active==0,'failed multipart parts drained')
    events=proxy.multipart_events[event_start:]
    assert any(e['method']=='DELETE' and e['upload'] for e in events),(mode,events,run)
    published=store.root(uri);after=store.native_meta(uri)
    assert published['head']==before['head'] and published['meta']['resolved']<tx
    assert native['resolvedTs']<=after['resolvedTs']<tx and after['checkpointTs']==native['checkpointTs']
    receipt[mode]=dict(transaction_tso=tx,published_resolved=published['meta']['resolved'],native=after,events=events)
    proxy.clear();proc=capture();captured(proc);stop(proc)
    assert not any(k.startswith('_ticdc_rs/data/') for k in store.objects(uri))
    command(binary,'apply','--format=json');equal()
    check(f'{mode} aborts the upload without publishing its data or advancing watermarks; restart removes the reservation and replays the transaction')

try:
    print('Redo multipart artifacts:',run,flush=True)
    sql(f"CREATE DATABASE {db}; CREATE TABLE {db}.a(id INT PRIMARY KEY CLUSTERED,b MEDIUMBLOB); INSERT INTO {db}.a VALUES(1,REPEAT('a',5767168))")
    proxy.arm('multipart-hold');proc=capture()
    wait(lambda:proxy.parts_peak==2,'two simultaneous parts of one redo file')
    before=store.root(uri);native=store.native_meta(uri)
    assert before['meta']['resolved']<before['meta']['capture']['baseline']
    time.sleep(.25)
    assert store.root(uri)['head']==before['head'] and store.native_meta(uri)==native
    assert proxy.parts_peak==2
    receipt['held_upload']=dict(peak_parts=proxy.parts_peak,root_resolved=before['meta']['resolved'],baseline=before['meta']['capture']['baseline'],native=native)
    check('two real S3 parts overlap while the snapshot row and its resolved watermark remain unpublished')
    proxy.clear();captured(proc);stop(proc)
    assert any(s['size']>5<<20 for s in store.catalog(uri).values())
    assert proxy.parts_peak==2
    sql(f'DROP DATABASE {db}',True)
    shutil.rmtree(run/'cache')
    command(binary,'apply','--format=json');equal()
    check('Rust replays completed multipart files offline from a cold S3 cache with exact binary values')
    failure('multipart-fail','b')
    failure('multipart-complete','c')
    receipt.update(completed=True,peak_parts=proxy.parts_peak)
finally:
    proxy.clear();cleanup();proxy.close()
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==binary_hash,
                   owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
