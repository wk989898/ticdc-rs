#!/usr/bin/env python3
"""Real VECTOR CDC, fixed-TSO snapshots, explicit SQL fallback and native redo."""
import shared_sql_target as target
target.start()
from control_test import *
import hashlib,sqlite3

binary=Path(os.environ.get('VECTOR_BINARY',root/'target/debug/ticdc-rs')).resolve()
base.update(TZ='UTC')
base['DOWNSTREAM']+='?has-vector-type=true'
db='vec_'+re.sub('[^A-Za-z0-9]','_',run.name);redo=db+'_redo'
samples=json.loads((root/'tests/fixtures/vector-native.json').read_text())
checks=[];commands=[];receipt=dict(completed=False,checks=checks,commands=commands,implementation='rust',target_backend=label,binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest())
old_checksum=sql('SELECT @@global.tidb_enable_row_level_checksum');old_format=sql('SELECT @@global.tidb_row_format_version')

def check(text):checks.append(text);print('PASS:',label,'vectors',text,flush=True)
def literal(text):return "'"+text+"'"
def barrier():return int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
def request(method,path,body=None):
    req=urllib.request.Request(f'http://127.0.0.1:{port}/api/v2/'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    try:r=urllib.request.urlopen(req,timeout=60)
    except urllib.error.HTTPError as error:r=error
    raw=r.read();value=json.loads(raw) if raw else {};assert r.code==200,(method,path,r.code,value,run);return value

def caught(feed='main'):
    ts=barrier()
    def ready():
        v=info(feed)
        assert v['state']!='failed',(v,run)
        return v.get('snapshot_done',True) and v.get('checkpoint_tso',v.get('checkpoint_ts',0))>=ts
    wait(ready,'VECTOR frontier',attempts=1800)

def launch_server():
    return launch(binary=binary)


def create_objects(name):
    sql(f'''CREATE DATABASE {name};CREATE TABLE {name}.v(id INT PRIMARY KEY CLUSTERED,v VECTOR(3) NOT NULL COMMENT 'hnsw(distance=cosine)',w VECTOR,note VARCHAR(40) DEFAULT 'quote''s\\tail');
      CREATE TABLE {name}.common_key(id VARBINARY(20),part INT,v VECTOR(3),PRIMARY KEY(id,part) NONCLUSTERED)''')
    for start in range(0,len(samples),32):
        sql(f'INSERT INTO {name}.v(id,v,w,note) VALUES'+','.join(f"({i+1},'[0.1,-0,1.5]',{literal(sample['text'])},'row{i+1}')" for i,sample in enumerate(samples[start:start+32],start)))
    sql(f"INSERT INTO {name}.common_key VALUES(X'00ff',1,'[1,2,3]'),(X'00ff',2,NULL)")

def rows(name,downstream=False):
    text=(lambda col:col) if downstream and is_mysql else (lambda col:f'VEC_AS_TEXT({col})')
    return dict(v=sql(f'SELECT id,{text("v")},{text("w")},HEX(note) FROM {name}.v ORDER BY id',downstream),common_key=sql(f'SELECT HEX(id),part,{text("v")} FROM {name}.common_key ORDER BY id,part',downstream))
def same(name):
    left,right=rows(name),rows(name,True);assert left==right,(left,right,run);return right

def types(name):return sql(f"SELECT COLUMN_NAME,DATA_TYPE,COLUMN_TYPE,IS_NULLABLE FROM information_schema.columns WHERE TABLE_SCHEMA='{name}' AND TABLE_NAME='v' ORDER BY ORDINAL_POSITION",True)
def mutate(name):
    sql('SET GLOBAL tidb_row_format_version=1')
    sql(f"INSERT INTO {name}.v VALUES(200,'[1,2,3]','[-0,1e-45]', 'legacy');UPDATE {name}.common_key SET v='[-1,-2,-3]' WHERE part=1")
    sql('SET GLOBAL tidb_row_format_version=2')
    sql(f"UPDATE {name}.v SET v='[-3,-2,-1]',w=NULL WHERE id=3;DELETE FROM {name}.v WHERE id=4;INSERT INTO {name}.v VALUES(201,'[3,2,1]','[]','modern');DELETE FROM {name}.common_key WHERE part=2")

try:
    print('VECTOR artifacts:',run,flush=True)
    sql('SET GLOBAL tidb_enable_row_level_checksum=ON')
    create_objects(db)
    if is_mysql:
        server=launch(directory=run/'no-flag-state',binary=binary,env=dict(base,DOWNSTREAM=base['DOWNSTREAM'].split('?')[0]),cluster_id=cdc_cluster+'-no-flag')
        api('POST',body=dict(changefeed_id='no-flag',table=db+'.v'),expected=201)
        wait(lambda:info('no-flag')['state']=='failed','unconfigured MySQL VECTOR rejection')
        rejected=info('no-flag');assert rejected['rows_copied']==0 and 'VECTOR' in rejected['error'].upper(),rejected
        receipt['unconfigured_mysql']=rejected;api('DELETE','/no-flag');stop(server)
        check('a MySQL sink without has-vector-type rejects unsupported VECTOR DDL before copying rows instead of silently changing its schema')
    server=launch_server()
    api('POST',body=dict(changefeed_id='main',filter=dict(rules=[db+'.*']),snapshot_batch_size=1,replica_config=dict(integrity=dict(integrity_check_level='correctness',corruption_handle_level='error'))),expected=201)
    wait(lambda:0<info('main')['rows_copied']<len(samples),'partial VECTOR snapshot',attempts=1200)
    partial=info('main');stop(server,crash=True)
    sql(f"UPDATE {db}.v SET w='[9,8,7]' WHERE id=1")
    server=launch_server();caught();receipt['partial_snapshot']=dict(before=partial,after=info('main'))
    assert partial['checkpoint_tso']<=info('main')['checkpoint_tso'] and info('main')['rows_copied']==len(samples)+2
    check('a killed partial VECTOR snapshot resumes its original TSO, then applies offline source changes without replacing the float32 representation')
    same(db);receipt['target_column_types']=types(db)
    if is_mysql:assert 'v\tlongtext\tlongtext\tYES' in types(db) and 'w\tlongtext\tlongtext\tYES' in types(db),types(db)
    else:assert 'v\tvector\tvector(3)\tNO' in types(db),types(db)
    check('explicit has-vector-type preserves native VECTOR on TiDB and follows native LONGTEXT/options projection on MySQL')
    if not is_mysql:
        sql(f'CREATE TABLE {db}.dimension_guard(id INT PRIMARY KEY,v VECTOR(3))');caught();api('POST','/main/pause')
        checkpoint=info('main')['checkpoint_tso'];sql(f'ALTER TABLE {db}.dimension_guard MODIFY COLUMN v VECTOR(2)',True)
        sql(f"INSERT INTO {db}.dimension_guard VALUES(1,'[1,2,3]')");api('POST','/main/resume')
        wait(lambda:info('main')['state']=='failed','VECTOR dimension drift rejection')
        rejected=info('main');assert 'VECTOR dimension mismatch' in rejected['error'] and rejected['checkpoint_tso']==checkpoint,rejected
        assert sql(f'SELECT COUNT(*) FROM {db}.dimension_guard',True)=='0'
        receipt['dimension_drift']=rejected;sql(f'ALTER TABLE {db}.dimension_guard MODIFY COLUMN v VECTOR(3)',True);api('POST','/main/resume');caught()
        assert sql(f'SELECT VEC_AS_TEXT(v) FROM {db}.dimension_guard',True)=='[1,2,3]'
        sql(f'DROP TABLE {db}.dimension_guard');caught()
        check('worker reopen rejects target VECTOR dimension drift without advancing the checkpoint, then repair and resume deliver the retained source row')
    mutate(db);caught();same(db)
    check('rowcodec v1/v2 INSERT/UPDATE/DELETE, NULL and empty vectors, and common-handle preimages retain exact values'+('; correctness mode verifies real source checksums'))
    sql(f"ALTER TABLE {db}.v ADD COLUMN extra VECTOR(2) COMMENT 'vector' AFTER v;UPDATE {db}.v SET extra='[-0,0.01]' WHERE id=3;ALTER TABLE {db}.v CHANGE COLUMN extra embedding VECTOR(2) COMMENT 'hnsw';UPDATE {db}.v SET embedding='[7,8]' WHERE id=200")
    caught();same(db)
    expr='embedding' if is_mysql else 'VEC_AS_TEXT(embedding)'
    assert sql(f'SELECT id,{expr} FROM {db}.v WHERE id IN (3,200) ORDER BY id',True)=='3\t[-0,0.01]\n200\t[7,8]'
    check('ADD and CHANGE VECTOR preserve dimensions on TiDB and positions on both targets while projecting MySQL column options')
    api('DELETE','/main');stop(server)
    server=launch_server();sql(f'CREATE TABLE {db}.duplicates(id INT,v VECTOR(3));INSERT INTO {db}.duplicates VALUES(1,\'[1,2,3]\'),(1,\'[1,2,3]\'),(2,NULL)')
    api('POST',body=dict(changefeed_id='duplicates',table=db+'.duplicates',replica_config=dict(force_replicate=True)),expected=201);caught('duplicates')
    sql(f"UPDATE {db}.duplicates SET v='[3,2,1]' WHERE id=1 LIMIT 1;DELETE FROM {db}.duplicates WHERE id=1 LIMIT 1")
    caught('duplicates');expression='v' if is_mysql else 'VEC_AS_TEXT(v)'
    assert sql(f'SELECT id,{expression} FROM {db}.duplicates ORDER BY id,2',True)==sql(f'SELECT id,VEC_AS_TEXT(v) FROM {db}.duplicates ORDER BY id,2')
    check('force-replicate keeps the exact VECTOR duplicate multiset through keyless update and deletion')
    api('DELETE','/duplicates');stop(server)
    create_objects(redo);archive=run/'archive';env=dict(base,SNAPSHOT='1',SORTER_DIR=str(run/'sorter'))
    log=open(run/'capture.log','w');proc=subprocess.Popen([str(binary),'redo','capture','--storage',archive.as_uri(),'--no-apply','--filter',redo+'.*'],env=env,stdout=log,stderr=log);servers.append((proc,log))
    def captured():
        ts=barrier()
        def ready():
            assert proc.poll() is None,(proc.returncode,run)
            try:
                with sqlite3.connect(archive/'archive.sqlite') as c:value=json.loads(c.execute('SELECT json FROM state').fetchone()[0])
                return value['capture']['snapshot_done'] and value['resolved']>=ts
            except (sqlite3.Error,TypeError):return False
        wait(ready,'VECTOR redo capture',attempts=1800)
    captured();mutate(redo);captured();stop(proc);expected=rows(redo);receipt['redo_expected']=expected
    inputs={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in archive.iterdir() if p.suffix in ['.log','.meta']};receipt['archive_inputs']=inputs
    sql(f'DROP DATABASE {redo}')
    def apply(executable):
        args=[str(executable),'redo','apply','--storage',archive.as_uri(),'--sink-uri',base['DOWNSTREAM']]

        offline=dict(env,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')
        result=subprocess.run(args,env=offline,text=True,capture_output=True,timeout=180);path=run/f'apply-{len(commands)}.log';path.write_text(result.stdout+result.stderr)
        commands.append(dict(command=args,exit_code=result.returncode,log=str(path)));assert result.returncode==0,(path,result.stderr[-5000:],run)
        assert rows(redo,True)==expected,(rows(redo,True),expected,run)
    apply(binary);apply(binary)
    check('source-independent Rust redo restores historical and live VECTOR strings and a second replay remains idempotent')
    receipt['completed']=True
except BaseException as error:
    receipt['error']=repr(error);raise
finally:
    cleanup()
    sql('SET GLOBAL tidb_enable_row_level_checksum='+('ON' if old_checksum in ['1','ON'] else 'OFF'))
    sql('SET GLOBAL tidb_row_format_version='+old_format)
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==receipt['binary_sha256'],owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)
