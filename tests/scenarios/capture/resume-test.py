#!/usr/bin/env python3
"""Native resume DTO, checkpoint skips/rewinds, real failures and durable reset."""
from control_test import *
import hashlib

checks=[]
receipt=dict(completed=False,checks=checks)
db='resume_'+run.name.replace('.','_').replace('-','_')
uri=base['DOWNSTREAM']

def request(method,path,body=None,expected=200):
    data=body if isinstance(body,bytes) else None if body is None else json.dumps(body).encode()
    req=urllib.request.Request(f'http://127.0.0.1:{port}'+path,data=data,method=method,headers={'Content-Type':'application/json'})
    try:r=urllib.request.urlopen(req,timeout=45)
    except urllib.error.HTTPError as e:r=e
    value=json.load(r);assert r.code in (expected if isinstance(expected,(tuple,list)) else [expected]),(method,path,r.code,value,run)
    return value

def native(action,id='main',body=None,expected=200):
    return request('POST',f'/api/v2/changefeeds/{id}/{action}',body,expected)

def status(id='main'):
    return request('GET','/api/v2/changefeeds/'+id)

def tso():
    v=request('POST','/api/v2/tso',{});return (v['timestamp']<<18)|v['logic_time']

def caught(id='main'):
    barrier=tso()
    def ready():
        v=status(id);assert v['state']!='failed',(v,run)
        return v['state']=='normal' and v['checkpoint_ts']>=barrier
    wait(ready,f'{id} native checkpoint')

def check(text):
    checks.append(text);print('PASS:',label,'native resume',text,flush=True)

def table(i):
    sql(f'CREATE TABLE {db}.t{i}(id INT PRIMARY KEY,n INT); INSERT INTO {db}.t{i} VALUES(1,{i})')

def present(i):
    return sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name='t{i}'",True)=='1'

def manifest():return json.loads((run/'state/changefeeds.json').read_text())

def command(binary,id='main',point=None):
    args=[str(binary),'cli','changefeed','resume','--server',f'http://127.0.0.1:{port}','--changefeed-id',id,'--no-confirm=true']
    if point is not None:args+=['--overwrite-checkpoint-ts',str(point)]
    return subprocess.run(args,env=base,text=True,capture_output=True,timeout=60)

try:
    sql(f'CREATE DATABASE {db}')
    server=launch()
    settle_preflight_visibility()
    earliest=tso()
    request('POST','/api/v2/changefeeds',dict(changefeed_id='main',sink_uri=uri,start_ts=earliest,replica_config=dict(filter=dict(rules=[db+'.*']))))
    created=status();gid=created['gid'];start=created['start_ts']
    table(1);table(2);caught()
    assert present(1) and present(2)
    native('pause')
    for raw in [b'{} {}',b'{"overwrite_checkpoint_ts":-1}',b'{"overwrite_checkpoint_ts":"1"}']:
        v=native('resume',body=raw,expected=400);assert v['error_code']=='CDC:ErrAPIInvalidParam'
    assert status()['state']=='stopped'
    native('resume',body=b'null');caught();native('pause')
    native('resume',body={'ignored_native_field':'x'*70000});caught();native('pause')
    check('native null/zero DTO resumes normally and malformed/trailing/unsigned-invalid JSON leaves the feed stopped')
    table(3);table(4);forward=tso();table(5);table(6)
    native('resume',body=dict(overwrite_checkpoint_ts=forward,pd_addrs=['http://127.0.0.1:1'],ca_path='unused-native-field',unknown=True))
    caught();assert all(present(i) for i in [1,2,5,6]) and not present(3) and not present(4)
    assert status()['gid']==gid and status()['start_ts']==start
    check('forward checkpoint override skips earlier CREATE/DML without synthesizing missing tables or changing feed identity/start-ts')
    native('pause')
    result=command(root/'target/debug/ticdc-rs',point=earliest);assert result.returncode==0,(result.stderr,run)
    caught();assert all(present(i) for i in range(1,7))
    for i in range(1,7):assert sql(f'SELECT id,n FROM {db}.t{i}',True)==f'1\t{i}'
    check('Rust CLI rewinds a checkpoint, replays duplicate CREATE safely, restores skipped tables and preserves every row')
    native('pause')
    before=metadata('main');v=native('resume',body={'overwrite_checkpoint_ts':(1<<64)-1},expected=400);assert v['error_code']=='CDC:ErrAPIInvalidParam'
    assert metadata('main')==before and status()['state']=='stopped' and manifest()['feeds']['main'].get('resume') is None
    result=command(root/'target/debug/ticdc-rs',point=(1<<64)-1);assert result.returncode!=0 and 'ErrCliCheckpointTsIsInFuture' in result.stderr
    result=command(root/'target/debug/ticdc-rs',point='0');assert result.returncode!=0 and 'ErrCliInvalidCheckpointTs' in result.stderr
    check('API/CLI reject future and zero CLI checkpoint overrides before mutating progress')
    # A fresh real TiDB initializes GC asynchronously. Use its actual point.
    wait(lambda:sql("SELECT COUNT(*) FROM mysql.tidb WHERE variable_name='tikv_gc_safe_point' AND variable_value!=''")=='1','source GC initialization',attempts=1200)
    v=native('resume',body={'overwrite_checkpoint_ts':100},expected=400);assert v['error_code']=='CDC:ErrStartTsBeforeGC',v
    assert metadata('main')==before and status()['state']=='stopped'
    check('an expired checkpoint returns native ErrStartTsBeforeGC and retains the paused baseline')
    result=command(root/'target/debug/ticdc-rs');assert result.returncode==0,(result.stdout,result.stderr,run)
    caught();native('pause')
    result=command(root/'target/debug/ticdc-rs',point='now');assert result.returncode==0,(result.stdout,result.stderr,run)
    sql(f'INSERT INTO {db}.t1 VALUES(2,22)');caught();assert sql(f'SELECT n FROM {db}.t1 WHERE id=2',True)=='22'
    check('CLI resumes a paused changefeed with its current checkpoint and --overwrite-checkpoint-ts=now')
    native('pause')
    stop(server);server=launch();assert status()['state']=='stopped'
    native('resume');caught()
    assert manifest()['feeds']['main']['checkpoint_override']>earliest
    check('checkpoint overrides survive controller restart without changing the original create timestamp')
    # A genuine data-plane failure, without adding fault injection to production.
    sql(f'CREATE DATABASE {db}_failure')
    request('POST','/api/v2/changefeeds',dict(changefeed_id='failed',sink_uri=uri,replica_config=dict(filter=dict(rules=[db+'_failure.*']))))
    sql(f'CREATE TABLE {db}_failure.t(id INT PRIMARY KEY,n INT); INSERT INTO {db}_failure.t VALUES(1,1)');caught('failed')
    native('pause','failed');sql(f'RENAME TABLE {db}_failure.t TO {db}_failure.parked',True)
    native('resume','failed')
    wait(lambda:status('failed')['state']=='failed','real missing-target failure')
    assert status('failed').get('error')
    sql(f'RENAME TABLE {db}_failure.parked TO {db}_failure.t',True)
    result=command(root/'target/debug/ticdc-rs','failed','now');assert result.returncode==0,(result.stderr,run)
    sql(f'INSERT INTO {db}_failure.t VALUES(2,2)');caught('failed')
    assert status('failed').get('error') is None and sql(f'SELECT id,n FROM {db}_failure.t ORDER BY id',True)=='1\t1\n2\t2'
    check('a genuinely failed worker resumes at now after target repair and clears its persisted error')
    native('pause','failed');native('pause')
    stop(server)
    saved=(run/'state/changefeeds.json').read_text()
    edited=json.loads(saved)
    edited['feeds']['main']['native']['sink_uri']=base['UPSTREAM']
    edited['feeds']['main']['native']['downstream']=base['UPSTREAM']+'?ssl-mode=disabled'
    replace_manifest(edited)
    server=launch()
    no_meta=sql("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='tidb_cdc'")
    assert no_meta=='0'
    for body in [{},{'overwrite_checkpoint_ts':tso()}]:
        v=native('resume',body=body,expected=400)
        assert v['error_code']=='CDC:ErrSameUpstreamDownstream' and manifest()['feeds']['main']['state']=='stopped'
    assert sql("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='tidb_cdc'")==no_meta
    stop(server);replace_manifest(json.loads(saved));server=launch()
    check('persisted same-source SQL targets are rejected before metadata or user data is written to the upstream')
    if is_mysql:
        # SQL rollback after the intent is durable; maintenance completes it
        # after the target fault is repaired, using the same unique token.
        def saved_progress():
            selected=f"feed='{key('main')}' OR LEFT(feed,{len(key('main')+'/table/')})='{key('main')}/table/'"
            fields={'checkpoints':'HEX(feed),ts,SHA2(schema_json,256)','schema_history':'HEX(feed),ts,SHA2(schema_json,256)','snapshots':"HEX(feed),ts,IFNULL(HEX(last_key),'NULL'),CAST(done AS UNSIGNED),rows_copied"}
            return {name:sql(f'SELECT {cols} FROM tidb_cdc.{name} WHERE {selected} ORDER BY feed,ts',True) for name,cols in fields.items()}
        old_progress=saved_progress()
        old=metadata('main');old_marker=sql(f"SELECT CAST(token AS CHAR) FROM tidb_cdc.resume_markers WHERE feed='{key('main')}'",True)
        sql("CREATE TRIGGER tidb_cdc.resume_owned_fault BEFORE INSERT ON tidb_cdc.resume_markers FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='owned resume rollback'",True)
        target=tso();native('resume',body={'overwrite_checkpoint_ts':target},expected=500)
        plan=manifest()['feeds']['main']['resume'];assert plan['ts']==target
        assert metadata('main')==old and sql(f"SELECT CAST(token AS CHAR) FROM tidb_cdc.resume_markers WHERE feed='{key('main')}'",True)==old_marker
        assert saved_progress()==old_progress
        sql('DROP TRIGGER tidb_cdc.resume_owned_fault',True)
        wait(lambda:status()['state']=='normal','pending SQL reset retry');caught()
        assert sql(f"SELECT CAST(token AS CHAR) FROM tidb_cdc.resume_markers WHERE feed='{key('main')}'",True)==plan['token']
        check('SQL reset rolls back all progress atomically on failure and the durable intent completes after repair')
        native('pause')
        fault="CREATE TRIGGER tidb_cdc.resume_owned_fault BEFORE INSERT ON tidb_cdc.resume_markers FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='owned resume rollback'"
        sql(fault,True);target=tso()
        native('resume',body={'overwrite_checkpoint_ts':target},expected=500)
        assert manifest()['feeds']['main'].get('resume')
        sql('DROP TRIGGER tidb_cdc.resume_owned_fault',True)
        native('pause')
        assert manifest()['feeds']['main'].get('resume') is None and status()['state']=='stopped'
        paused=metadata('main');time.sleep(.3)
        assert metadata('main')==paused and status()['state']=='stopped'
        check('pause completes a pending reset without starting a worker and acknowledges a stable paused checkpoint')
        sql(fault,True);target=tso()
        native('resume',body={'overwrite_checkpoint_ts':target},expected=500)
        sql('DROP TRIGGER tidb_cdc.resume_owned_fault',True)
        api('POST','/main/resume',{})
        assert manifest()['feeds']['main'].get('resume') is None
        caught();native('pause')
        check('the extension resume route finishes an existing native reset before launching its worker')
        connection,lock=read_lock('tidb_cdc.resume_markers')
        target=tso()
        with concurrent.futures.ThreadPoolExecutor() as pool:
            pending=pool.submit(native,'resume','main',{'overwrite_checkpoint_ts':target},(500,503))
            wait(lambda:manifest()['feeds']['main'].get('resume') is not None,'durable checkpoint intent')
            plan=manifest()['feeds']['main']['resume'];assert plan['ts']==target
            (run/'state/changefeeds.tmp').mkdir()
            unlock(connection,lock)
            pending.result(timeout=45)
        assert server.wait(timeout=45)==1
        assert metadata('main')==str(target) and sql(f"SELECT CAST(token AS CHAR) FROM tidb_cdc.resume_markers WHERE feed='{key('main')}'",True)==plan['token']
        witness=key('main')+'/table/owned_resume_proof'
        sql(f"INSERT INTO tidb_cdc.schema_history VALUES('{witness}',{target},'{{}}')",True)
        (run/'state/changefeeds.tmp').rmdir();server=launch();caught()
        assert sql(f"SELECT COUNT(*) FROM tidb_cdc.schema_history WHERE feed='{witness}'",True)=='1'
        assert manifest()['feeds']['main'].get('resume') is None
        check('SQL-committed/manifest-unacknowledged reset survives controller failure and its token prevents a second reset')
    native('pause')
    removed_key=key('main')
    other_main_markers=sql(f"SELECT COUNT(*) FROM tidb_cdc.resume_markers WHERE feed LIKE '%:main' AND feed!='{removed_key}'",True)
    request('DELETE','/api/v2/changefeeds/main')
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.resume_markers WHERE feed='{key('failed')}'",True)=='1'
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.resume_markers WHERE feed='{removed_key}'",True)=='0' and present(1)
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.resume_markers WHERE feed LIKE '%:main' AND feed!='{removed_key}'",True)==other_main_markers
    check('removal clears only its own reset marker and metadata while retaining target user tables')
    if is_mysql:
        sql(fault,True);target=tso()
        native('resume','failed',{'overwrite_checkpoint_ts':target},500)
        assert manifest()['feeds']['failed'].get('resume')
        sql("CREATE TRIGGER tidb_cdc.resume_owned_remove_fault BEFORE DELETE ON tidb_cdc.checkpoints FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='owned removal rollback'",True)
        request('DELETE','/api/v2/changefeeds/failed',expected=500)
        assert manifest()['feeds']['failed']['state']=='removing'
        sql('DROP TRIGGER tidb_cdc.resume_owned_fault',True)
        native('resume','failed',{},400)
        api('POST','/failed/resume',{},expected=409)
        log=run/f'server-{len(servers)-1}.log'
        wait(lambda:'changefeed failed removal retry:' in log.read_text(),'removal retry while a reset intent remains')
        assert manifest()['feeds']['failed']['state']=='removing' and manifest()['feeds']['failed'].get('resume')
        sql('DROP TRIGGER tidb_cdc.resume_owned_remove_fault',True)
        wait(lambda:'failed' not in manifest()['feeds'],'pending removal completes after target repair')
        assert sql(f'SELECT id,n FROM {db}_failure.t ORDER BY id',True)=='1\t1\n2\t2'
        check('removing a pending reset remains removing across API and maintenance retries, then completes without reviving the feed')
    receipt['completed']=True
except BaseException as error:
    receipt['error']=repr(error)
    raise
finally:
    cleanup()
    receipt.update(binary_sha256=hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest(),
        backend=label,process_exit_codes=[p.poll() for p,_ in servers],owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
