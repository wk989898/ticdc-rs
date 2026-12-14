#!/usr/bin/env python3
"""Explicit S3 checkpoint rewind republishes skipped rows for native consumers."""
from control_test import *
from s3_test import Storage
import hashlib,re,sys

store=Storage(os.environ['S3_TEST_ENDPOINT'],os.environ['S3_TEST_BUCKET'],os.environ['AWS_ACCESS_KEY_ID'],os.environ['AWS_SECRET_ACCESS_KEY'])
upstream=store.uri('resume-storage/'+run.name)
sink=upstream+'&protocol=canal-json&content-compatible=true&file-size=1024'
db='resume_storage_'+run.name.replace('.','_').replace('-','_')
checks=[];consumers=[];receipt=dict(completed=False,checks=checks)

def request(method,path,body=None,expected=200):
    data=None if body is None else json.dumps(body).encode()
    req=urllib.request.Request(f'http://127.0.0.1:{port}'+path,data=data,method=method,headers={'Content-Type':'application/json'})
    try:r=urllib.request.urlopen(req,timeout=45)
    except urllib.error.HTTPError as e:r=e
    value=json.load(r);assert r.code==expected,(path,r.code,value,run)
    return value

def action(name,body=None):return request('POST','/api/v2/changefeeds/storage/'+name,body)
def state():return request('GET','/api/v2/changefeeds/storage')
def tso():
    v=request('POST','/api/v2/tso',{});return v['timestamp']<<18|v['logic_time']
def caught():
    barrier=tso()
    def ready():
        v=state();assert v['state']!='failed',(v,run)
        return v['checkpoint_ts']>=barrier
    wait(ready,'S3 source checkpoint',attempts=1200)
def create(i):sql(f'CREATE TABLE {db}.t{i}(id INT PRIMARY KEY,n INT);INSERT INTO {db}.t{i} VALUES(1,{i})')
def events():
    values=[]
    for name in store.objects(upstream):
        if not re.search(r'/CDC_[a-f0-9]{32}_\d+\.json$',name):continue
        values.extend(json.loads(v) for v in store.get(upstream,name).split(b'\r\n') if v)
    return values
def data_tables():return {v['table'] for v in events() if v.get('data') and not v.get('isDdl')}
def check(text):checks.append(text);print('PASS: S3 native resume',text,flush=True)
try:
    sql(f'CREATE DATABASE {db}');server=launch();settle_preflight_visibility();earliest=tso()
    request('POST','/api/v2/changefeeds',dict(changefeed_id='storage',start_ts=earliest,sink_uri=sink,replica_config=dict(filter=dict(rules=[db+'.*']))))
    create(1);create(2);caught();action('pause')
    assert {'t1','t2'}<=data_tables()
    create(3);create(4);forward=tso();create(5);create(6)
    action('resume',{'overwrite_checkpoint_ts':forward});caught();action('pause')
    assert {'t1','t2','t5','t6'}<=data_tables() and not {'t3','t4'}&data_tables()
    old=json.loads(store.get(upstream,'metadata'))
    assert old['checkpoint-ts']>forward
    check('forward checkpoint override leaves skipped DDL/DML absent from immutable S3 data files')
    action('resume',{'overwrite_checkpoint_ts':earliest});caught();action('pause')
    assert all('t'+str(i) in data_tables() for i in range(1,7)),(data_tables(),run)
    meta=json.loads(store.get(upstream,'metadata'))
    token=sql(f"SELECT CAST(token AS CHAR) FROM tidb_cdc.resume_markers WHERE feed='{key('storage')}'",True)
    assert meta['_ticdc_rs_resume_token']==token and meta['checkpoint-ts']>old['checkpoint-ts']
    (run/'remote-checkpoints.json').write_text(json.dumps(dict(before=old,after=meta),indent=2)+'\n')
    check('backward override lowers the deduplication frontier and republishes the formerly skipped tables; normal publication retains its operation token')
    before=[v for v in events() if v.get('data') and not v.get('isDdl')]
    stop(server);server=launch();action('resume');caught();action('pause')
    after=[v for v in events() if v.get('data') and not v.get('isDdl')]
    assert len(before)==len(after)
    check('ordinary resume/restart keeps the advanced publication watermark and does not repeat an old reset')
    action('resume');sql(f'INSERT INTO {db}.t3 VALUES(2,33)');caught();action('pause')
    # The source database predates start-ts, so its CREATE DATABASE is outside
    # this archive. A new consumer needs that baseline before replaying tables.
    sql(f'CREATE DATABASE {db}',True)
    directory=run/'consumer';directory.mkdir()
    (directory/'consumer.toml').write_text('[sink]\nprotocol = "canal-json"\ndate-separator = "day"\nenable-partition-separator = true\n')
    binary = root / 'target/debug/ticdc-rs'
    driver = root / 'tests/integration_tests/_utils/workloads/storage_consumer.py'
    log = open(directory / 'consumer.log', 'w')
    proc = subprocess.Popen(
        [sys.executable, '-B', str(driver), '--upstream-uri', upstream,
         '--downstream-uri', base['DOWNSTREAM'], '--config', str(directory / 'consumer.toml'),
         '--flush-interval', '100ms', '--log-file', str(directory / 'replay.log')],
        env=dict(base, CDC_BINARY=str(binary)), stdout=log, stderr=log,
    )
    consumers.append((proc, log))
    def equal():
        assert proc.poll() is None,(proc.returncode,run)
        if sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}'",True)!='6':return False
        return all(sql(f'SELECT id,n FROM {db}.t{i} ORDER BY id')==sql(f'SELECT id,n FROM {db}.t{i} ORDER BY id',True) for i in range(1,7))
    wait(equal,'local consumer replay after S3 checkpoint rewind',attempts=1800)
    receipt['consumer_rows_equal']=True
    proc.send_signal(signal.SIGTERM)
    try:proc.wait(timeout=20)
    except subprocess.TimeoutExpired:
        receipt['consumer_forced_shutdown']=True
        proc.kill();proc.wait(timeout=10)
    assert proc.returncode in [0,-signal.SIGKILL],(proc.returncode,run)
    receipt['consumer_sha256']=hashlib.sha256(binary.read_bytes()).hexdigest()
    check('the local storage consumer reads reset metadata and all replayed versions into matching real SQL tables')
    receipt['completed']=True
except BaseException as error:
    receipt['error']=repr(error);raise
finally:
    for proc,log in consumers:
        if proc.poll() is None:
            proc.terminate()
            try:proc.wait(timeout=30)
            except subprocess.TimeoutExpired:proc.kill();proc.wait(timeout=10)
        log.close()
    cleanup()
    receipt.update(binary_sha256=hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest(),process_exit_codes=[p.poll() for p,_ in servers],consumer_exit_codes=[p.poll() for p,_ in consumers],owned_processes_stopped=all(p.poll() is not None for p,_ in servers+consumers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)
