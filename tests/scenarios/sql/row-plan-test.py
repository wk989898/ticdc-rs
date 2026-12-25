#!/usr/bin/env python3
"""Native unique-key plans across SQL, storage protocols and immutable redo."""
import os
from pathlib import Path
from shutil import which

minio_binary = os.environ.get('MINIO_BINARY')
bundle = os.environ.get('UPSTREAM_BIN_DIR')
if not minio_binary:
    minio_binary = Path(bundle) / 'minio' if bundle else which('minio')
if not minio_binary:
    raise SystemExit('Set MINIO_BINARY or UPSTREAM_BIN_DIR, or install minio on PATH.')
minio_binary = Path(minio_binary).resolve()
if not minio_binary.is_file() or not os.access(minio_binary, os.X_OK):
    raise SystemExit(f'Missing executable: {minio_binary}')

import shared_sql_target as target
target.start()
from control_test import *
from s3_test import Storage
import csv,hashlib,io,sqlite3

binary=Path(os.environ.get('ROW_PLAN_BINARY',root/'target/debug/ticdc-rs')).resolve()
base.update(TZ='UTC')
db='rp_'+re.sub('[^A-Za-z0-9]','_',run.name)
checks,commands,resources=[],[],[]
receipt=dict(completed=False,implementation='rust',backend=label,
    binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),checks=checks,commands=commands)
fixtures=json.loads((root/'tests/fixtures/delivery-filter-native.json').read_text())
cases=[v for v in fixtures if v['expression_case']<=7 and not v['raw_changes'] and not v['txn_ignored'] and 'error' not in v]
assert len(cases)==123

def check(message):checks.append(message);print('PASS:',label,'row plan',message,flush=True)
def barrier():return int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
def request(method,path,body=None):
    req=urllib.request.Request(f'http://127.0.0.1:{port}/api/v2/'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    try:r=urllib.request.urlopen(req,timeout=60)
    except urllib.error.HTTPError as error:r=error
    raw=r.read();value=json.loads(raw) if raw else {};assert r.code==200,(method,path,r.code,value,run);return value

def caught(feed):
    ts=barrier()
    def ready():
        state=request('GET','changefeeds/'+feed);assert state['state']!='failed',(state,run)
        return state.get('checkpoint_tso',state.get('checkpoint_ts',0))>=ts
    wait(ready,'row-plan '+feed+' frontier',attempts=1800)

def start_server():
    return launch(binary=binary, env=dict(base, TICDC_RS_SCENARIO_DIAGNOSTICS='1'), log_level='debug')


def create(feed,scope,rules,sink=None,raw=False):
    uri=sink or base['DOWNSTREAM']+'?worker-count=1&multi-stmt-enable=false'
    replica=dict(filter=dict(rules=[scope+'.*'],event_filters=rules))
    if sink:replica['sink']=dict(cloud_storage_config={'output_raw_change_event':raw})
    request('POST','changefeeds',dict(changefeed_id=feed,sink_uri=uri,start_ts=barrier(),replica_config=replica))

def hold(table):
    log=open(run/f'row-lock-{len(locks)}.log','w+')
    mode='BEGIN' if is_mysql else "SET tidb_txn_mode='pessimistic';BEGIN"
    proc=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',f'SELECT CONNECTION_ID();{mode};SELECT id FROM {table} WHERE id=1 FOR UPDATE;SELECT SLEEP(180)'],env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo' if is_mysql else ''),stdout=log,stderr=log)
    locks.append((proc,log))
    def ready():log.seek(0);return len(log.read().splitlines())>=2
    wait(ready,'owned guard row lock');log.seek(0);cid=int(log.readline());lock_connections.append(cid);return cid,proc

def release(cid,proc):
    sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {cid}',True);lock_connections.remove(cid);proc.wait(timeout=15)

def row_values(scope,table):return sql(f'SELECT id,u,v FROM {scope}.{table} ORDER BY id',True)

try:
    print('Row plan artifacts:',run,flush=True);server=start_server()
    schema=f'CREATE DATABASE {db};'+''.join(f'CREATE TABLE {db}.t{i:03}(id BIGINT PRIMARY KEY,u BIGINT UNIQUE,v INT DEFAULT 0);INSERT INTO {db}.t{i:03} VALUES(1,-129,0);' for i in range(len(cases)))
    extra=f'''CREATE TABLE {db}.pk_cluster(id BIGINT PRIMARY KEY,v BIGINT);INSERT INTO {db}.pk_cluster VALUES(1,0);
        CREATE TABLE {db}.pk_non(id BIGINT,v BIGINT,PRIMARY KEY(id) /*T![clustered_index] NONCLUSTERED */);INSERT INTO {db}.pk_non VALUES(1,0);
        CREATE TABLE {db}.pk_expr LIKE {db}.pk_non;INSERT INTO {db}.pk_expr VALUES(1,0);
        CREATE TABLE {db}.pk_ci(k VARCHAR(20) COLLATE utf8mb4_general_ci,v BIGINT,PRIMARY KEY(k) /*T![clustered_index] CLUSTERED */);INSERT INTO {db}.pk_ci VALUES('ABC',0);
        CREATE TABLE {db}.zz_guard(id BIGINT PRIMARY KEY,u BIGINT UNIQUE,v INT);INSERT INTO {db}.zz_guard VALUES(1,-129,0)'''
    source_extra=extra.replace('/*T![clustered_index] NONCLUSTERED */','NONCLUSTERED').replace('/*T![clustered_index] CLUSTERED */','CLUSTERED')
    sql(schema+source_extra);sql(schema+(extra if is_mysql else source_extra),True)
    assert 'NONCLUSTERED' in sql(f'SHOW CREATE TABLE {db}.pk_non')
    receipt['source_key_layouts']={name:sql(f'SHOW CREATE TABLE {db}.{name}') for name in ['pk_cluster','pk_non','pk_expr','pk_ci']}
    rules=[]
    for i,value in enumerate(cases):
        rule=dict(value['spec']['event_filters'][0]);rule['matcher']=[f'{db}.t{i:03}'];rules.append(rule)
    rules.extend([dict(matcher=[db+'.pk_cluster',db+'.pk_non'],ignore_event=['update']),dict(matcher=[db+'.pk_expr',db+'.pk_ci'],ignore_update_new_value_expr='TRUE')])
    create('main',db,rules);caught('main')
    cid,held=hold(db+'.zz_guard')
    updates=''.join(f'UPDATE {db}.t{i:03} SET u={128 if v["changed"] else -129},v=1;' for i,v in enumerate(cases))
    txn=json.loads(sql(f"SET tidb_enable_1pc=OFF;SET tidb_enable_async_commit=OFF;BEGIN;{updates}UPDATE {db}.pk_cluster SET id=2,v=1;UPDATE {db}.pk_non SET id=2,v=1;UPDATE {db}.pk_expr SET id=2,v=1;UPDATE {db}.pk_ci SET k='abc',v=1;UPDATE {db}.zz_guard SET u=128,v=1;COMMIT;SELECT @@tidb_last_txn_info"))
    process='processlist' if is_mysql else 'cluster_processlist'
    wait(lambda:sql(f"SELECT COUNT(*) FROM information_schema.{process} WHERE INSTR(INFO,'DELETE FROM `{db}`.`zz_guard`')>0 AND ID<>CONNECTION_ID()",True)!='0','guard DELETE blocks the source transaction')
    pattern = re.compile(
        rf"row delivery plan cached commit_ts={txn['commit_ts']} table=`{re.escape(db)}`\.`(t[0-9]+)` mask=(\d+)$"
    )
    with Path(servers[-1][1].name).open() as log:
        observed = {
            match[1]: int(match[2])
            for line in log
            if (match := pattern.search(line.rstrip()))
        }
    expected={f't{i:03}':v['plan'] for i,v in enumerate(cases)}
    assert observed==expected,(observed,expected,run)
    assert int(metadata('main'))<txn['commit_ts']
    assert all(row_values(db,f't{i:03}')=='1\t-129\t0' for i in range(len(cases)))
    receipt['cached_plans']=dict(commit_ts=txn['commit_ts'],expected=expected,observed=observed)
    check('123 native plans are cached before commit, including each partial mask, while all target rows and the checkpoint remain atomic')
    release(cid,held)
    caught('main')
    for i,value in enumerate(cases):
        expected='1\t-129\t0' if value['plan']==0 else '' if value['plan']==2 else f'1\t{128 if value["changed"] else -129}\t1'
        assert row_values(db,f't{i:03}')==expected,(i,value,row_values(db,f't{i:03}'),run)
    assert sql(f'SELECT * FROM {db}.pk_cluster',True)=='2\t1'
    assert sql(f'SELECT * FROM {db}.pk_non',True)=='1\t0',(sql(f'SELECT * FROM {db}.pk_non',True),run)
    assert sql(f'SELECT * FROM {db}.pk_expr',True)=='2\t1'
    assert sql(f'SELECT * FROM {db}.pk_ci',True)=='abc\t1'
    check('SQL matches 123 reference value/type decisions and distinguishes physical clustered changes, nonclustered raw UPDATEs and restored common keys')
    request('DELETE','changefeeds/main')

    endpoint=f'http://127.0.0.1:{19000+offset}'
    base.pop('AWS_SESSION_TOKEN',None)
    base.update(AWS_ACCESS_KEY_ID='row-plan-test',AWS_SECRET_ACCESS_KEY='row-plan-test-password',AWS_REGION='us-east-1')
    log=open(run/'minio.log','w');proc=subprocess.Popen([str(minio_binary),'server',str(run/'minio-data'),'--address',f'127.0.0.1:{19000+offset}','--console-address',f'127.0.0.1:{19001+offset}'],env=dict(base,MINIO_ROOT_USER=base['AWS_ACCESS_KEY_ID'],MINIO_ROOT_PASSWORD=base['AWS_SECRET_ACCESS_KEY']),stdout=log,stderr=log);resources.append((proc,log))
    def minio_ready():
        assert proc.poll() is None,run
        try:return urllib.request.urlopen(endpoint+'/minio/health/ready',timeout=1).status==200
        except OSError:return False
    wait(minio_ready,'owned MinIO');store=Storage(endpoint,'row-plan-tests',base['AWS_ACCESS_KEY_ID'],base['AWS_SECRET_ACCESS_KEY']);store.s3.create_bucket(Bucket=store.bucket)
    # The server needs the same local S3 credentials as the inspection client.
    stop(server);server=start_server()
    scope=db+'_mq'
    names=['both','noins','nodel','ignoreupdate','updateexpr','deleteinsert']
    sql(f'CREATE DATABASE {scope};'+''.join(f'CREATE TABLE {scope}.{name}(id BIGINT PRIMARY KEY,u BIGINT UNIQUE,v INT);INSERT INTO {scope}.{name} VALUES(1,-129,0),(2,128,0);' for name in names))
    mq_rules=[dict(matcher=[scope+'.noins'],ignore_insert_value_expr='u=128'),dict(matcher=[scope+'.nodel'],ignore_delete_value_expr='u=-129'),dict(matcher=[scope+'.ignoreupdate'],ignore_event=['update']),dict(matcher=[scope+'.updateexpr'],ignore_update_new_value_expr='TRUE'),dict(matcher=[scope+'.deleteinsert'],ignore_event=['insert','delete'])]
    uris={};receipt['storage_proofs']=[]
    for protocol in ['canal-json','csv']:
        for raw in [False,True]:
            feed=protocol.replace('-','')+str(int(raw));uri=store.uri('plans/'+run.name+'/'+feed)+f'&protocol={protocol}&file-size=1024&delivery-timeout-ms=2000'
            create(feed,scope,mq_rules,uri,raw);assert request('GET','changefeeds/'+feed)['config']['sink']['cloud_storage_config']['output_raw_change_event']==raw;caught(feed);uris[feed]=(uri,protocol,raw)
    sql('BEGIN;'+''.join(f'UPDATE {scope}.{name} SET u=999 WHERE id=1;UPDATE {scope}.{name} SET u=-129 WHERE id=2;UPDATE {scope}.{name} SET u=128 WHERE id=1;' for name in names)+'COMMIT')
    for feed,(uri,protocol,raw) in uris.items():
        caught(feed);events={name:[] for name in names};files=[]
        for index in sorted(p for p in store.objects(uri) if p.endswith('.index')):
            leaf=store.get(uri,index).decode().strip();match=re.fullmatch(r'CDC_([a-f0-9]{32})_(\d+)\.(json|csv)',leaf);assert match,(index,leaf)
            directory=index.rsplit('/meta/',1)[0]
            for number in range(1,int(match[2])+1):
                path=directory+f'/CDC_{match[1]}_{number:020d}.{match[3]}';data=store.get(uri,path);local=run/'storage'/feed/path;local.parent.mkdir(parents=True,exist_ok=True);local.write_bytes(data);files.append(dict(key=path,path=str(local),sha256=hashlib.sha256(data).hexdigest()))
                values=[json.loads(line) for line in data.split(b'\r\n') if line] if protocol=='canal-json' else list(csv.reader(io.StringIO(data.decode(),newline='')))
                for value in values:
                    if protocol=='canal-json':name=value['table'];op=value['type'][0];row=value['data'][0];ident,u=int(row['id']),int(row['u'])
                    else:op,name,_,ident,u,_=value;ident,u=int(ident),int(u)
                    events[name].append((op,ident,u))
        expected={name:[] for name in names}
        if raw:
            for name in ['both','noins','nodel','deleteinsert']:expected[name]=[('U',1,128),('U',2,-129)]
        else:
            for name in ['both','updateexpr']:expected[name]=[('D',1,-129),('D',2,128),('I',1,128),('I',2,-129)]
            expected['noins']=[('D',1,-129),('D',2,128),('I',2,-129)]
            expected['nodel']=[('D',2,128),('I',1,128),('I',2,-129)]
        assert events==expected,(feed,events,expected,run)
        receipt['storage_proofs'].append(dict(feed=feed,protocol=protocol,raw_changes=raw,events=events,files=files))
        check(protocol+f' raw={raw} preserves native per-part filters and DELETE-before-INSERT ordering for unique swaps')
        request('DELETE','changefeeds/'+feed)
    assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{scope}'",True)=='0'
    stop(server)
    # A source-independent redo archive retains the same accepted parts.
    scope=db+'_redo';names=['noins','nodel','updateexpr','ignoreupdate']
    sql(f'CREATE DATABASE {scope};'+''.join(f'CREATE TABLE {scope}.{name}(id BIGINT PRIMARY KEY,u BIGINT UNIQUE,v INT);INSERT INTO {scope}.{name} VALUES(1,-129,0);' for name in names))
    rules=[dict(matcher=[scope+'.noins'],ignore_insert_value_expr='u=128'),dict(matcher=[scope+'.nodel'],ignore_delete_value_expr='u=-129'),dict(matcher=[scope+'.updateexpr'],ignore_update_new_value_expr='TRUE'),dict(matcher=[scope+'.ignoreupdate'],ignore_event=['update'])]
    archive=run/'archive';env=dict(base,EVENT_FILTER_JSON=json.dumps(dict(event_filters=rules)),SNAPSHOT='1',SORTER_DIR=str(run/'sorter'))
    log=open(run/'capture.log','w');proc=subprocess.Popen([str(binary),'redo','capture','--storage',archive.as_uri(),'--no-apply','--filter',scope+'.*'],env=env,stdout=log,stderr=log);servers.append((proc,log))
    def captured():
        ts=barrier()
        def ready():
            assert proc.poll() is None,(proc.returncode,run)
            try:
                with sqlite3.connect(archive/'archive.sqlite') as c:v=json.loads(c.execute('SELECT json FROM state').fetchone()[0])
                return v['capture']['snapshot_done'] and v['resolved']>=ts
            except (sqlite3.Error,TypeError):return False
        wait(ready,'split redo capture',attempts=1800)
    captured();sql('BEGIN;'+''.join(f'UPDATE {scope}.{name} SET u=128,v=1;' for name in names)+'COMMIT');captured();stop(proc)
    inputs={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in archive.iterdir() if p.suffix in ['.log','.meta']};receipt['archive_inputs']=inputs
    sql(f'DROP DATABASE {scope}')
    for executable in [binary,binary]:

        args=[str(executable),'redo','apply','--storage',archive.as_uri(),'--sink-uri',base['DOWNSTREAM']]

        result=subprocess.run(args,env=dict(env,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1'),text=True,capture_output=True,timeout=180);path=run/f'apply-{len(commands)}.log';path.write_text(result.stdout+result.stderr);commands.append(dict(command=args,log=str(path),exit_code=result.returncode));assert result.returncode==0,(result.stderr[-2500:],run)
        assert row_values(scope,'noins')=='' and row_values(scope,'nodel')=='1\t128\t1' and row_values(scope,'updateexpr')=='1\t128\t1' and row_values(scope,'ignoreupdate')=='1\t-129\t0'
        assert all(hashlib.sha256((archive/p).read_bytes()).hexdigest()==h for p,h in inputs.items())
    check('Two offline replays read the same immutable per-part-filtered redo archive after source destruction')
    receipt['completed']=True
finally:
    cleanup()
    for proc,log in resources:
        if proc.poll() is None:
            proc.terminate()
            try:proc.wait(timeout=15)
            except subprocess.TimeoutExpired:proc.kill();proc.wait(timeout=10)
        log.close()
    receipt['binary_unchanged']=hashlib.sha256(binary.read_bytes()).hexdigest()==receipt['binary_sha256']
    receipt['owned_processes_stopped']=all(proc.poll() is not None for proc,_ in servers+locks+resources)
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)
