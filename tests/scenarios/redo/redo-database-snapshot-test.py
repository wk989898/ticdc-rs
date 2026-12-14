#!/usr/bin/env python3
"""Database/table metadata at one TSO, interrupted snapshots and legacy archives."""
from control_test import *
import hashlib
import sqlite3

binary=Path(os.environ.get('REDO_SNAPSHOT_BINARY',root/'target/debug/ticdc-rs')).resolve()
digest=hashlib.sha256(binary.read_bytes()).hexdigest()
prefix='dbsnap_'+re.sub('[^A-Za-z0-9]','_',run.name)
base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
base.pop('START_TS',None);base.pop('TARGET_TS',None)
base.update(SNAPSHOT='1',SORTER_DIR=str(run/'sorter'))
offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')
checks=[];commands=[];receipt=dict(completed=False,binary_sha256=digest,checks=checks)

def q(name):return '`'+name.replace('`','``')+'`'
def barrier():return int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
def meta(path):
    with sqlite3.connect(path/'archive.sqlite') as db:
        row=db.execute('SELECT json FROM state').fetchone()
        return json.loads(row[0]) if row else None

def capture(path,rules,env=base,executable=binary):
    log=open(run/f'capture-{len(servers)}.log','w')
    args=[str(executable),'redo','capture','--storage',path.as_uri(),'--no-apply']
    for rule in rules:args+=['--filter',rule]
    proc=subprocess.Popen(args,env=env,stdout=log,stderr=log);servers.append((proc,log));return proc

def caught(proc,path,ts=None,finished=False):
    ts=barrier() if ts is None else ts
    def ready():
        code=proc.poll();assert code is None or finished and code==0,(code,run)
        try:
            value=meta(path)
            return value and value['capture']['snapshot_done'] and value['resolved']>=ts
        except sqlite3.Error:return False
    wait(ready,'database metadata snapshot frontier',attempts=1800)
    if finished:assert proc.wait(timeout=30)==0
    else:stop(proc)
    return meta(path)

def apply(path):
    result=subprocess.run([str(binary),'redo','apply','--format=json','--storage',path.as_uri()],env=offline,text=True,capture_output=True,timeout=150)
    commands.append(dict(kind='rust',storage=str(path),exit_code=result.returncode))
    (run/f'apply-{len(commands)}.log').write_text(result.stdout+result.stderr)
    assert result.returncode==0,(result.stderr[-4000:],run)

def attributes(name,target=False):
    return sql("SELECT REPLACE(DEFAULT_CHARACTER_SET_NAME,'utf8mb3','utf8'),REPLACE(DEFAULT_COLLATION_NAME,'utf8mb3','utf8') FROM information_schema.SCHEMATA WHERE SCHEMA_NAME='"+name+"'",target)


def check(text):checks.append(text);print(f'PASS: {label} redo database snapshot {text}',flush=True)

try:
    print(f'Redo database snapshot artifacts: {run}',flush=True)
    current=prefix+'_c';empty=current+'_空`库';data=current+'_data';views=current+'_views';skip=current+'_skip'
    sql(f'''CREATE DATABASE {q(empty)} CHARACTER SET gbk COLLATE gbk_chinese_ci;
      CREATE DATABASE {q(data)} CHARACTER SET utf8 COLLATE utf8_unicode_ci;
      CREATE TABLE {q(data)}.t(id INT PRIMARY KEY,n INT); INSERT INTO {q(data)}.t VALUES(1,11);
      CREATE DATABASE {q(views)} CHARACTER SET latin1 COLLATE latin1_bin; CREATE VIEW {q(views)}.v AS SELECT 1 AS id;
      CREATE DATABASE {q(skip)} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin''')
    path=run/'current';rules=[current+'*.*','!'+skip+'.*']
    proc=capture(path,rules);value=caught(proc,path);apply(path)
    def verify_current():
        assert attributes(empty,True)=='gbk\tgbk_chinese_ci',(attributes(empty,True),run)
        assert attributes(data,True)=='utf8\tutf8_unicode_ci'
        assert attributes(views,True)=='latin1\tlatin1_bin'
        assert not attributes(skip,True)
        assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{views}' AND table_type='VIEW'",True)=='1'
        assert sql(f'SELECT id FROM {q(views)}.v',True)=='1'
        assert sql(f'SELECT id,n FROM {q(data)}.t',True)=='1\t11'
    verify_current()
    names=[v['db_name']['O'] for v in value['capture']['baseline_databases']]
    assert names==sorted([empty,data,views]),names
    (run/'current-meta.json').write_text(json.dumps(value,indent=2)+'\n')
    check('the current TSO snapshots pre-existing empty and view-only databases, exact defaults and quoted Unicode names while excluding unmatched schemas')

    historical=prefix+'_h';hdata=historical+'_data';hempty=historical+'_empty';hskip=historical+'_skip'
    sql(f'''CREATE DATABASE {q(hdata)} CHARACTER SET utf8 COLLATE utf8_unicode_ci;
      CREATE TABLE {q(hdata)}.t(id INT PRIMARY KEY,s VARCHAR(32),b BLOB);
      CREATE DATABASE {q(hempty)} CHARACTER SET latin1 COLLATE latin1_bin;
      CREATE DATABASE {q(hskip)}''')
    sql(f'INSERT INTO {q(hdata)}.t VALUES'+','.join(f"({i},'before{i}',REPEAT('p',4096))" for i in range(1,129)))
    start=barrier();until=barrier();assert start<until
    sql(f'''ALTER DATABASE {q(hdata)} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
      DROP DATABASE {q(hempty)}; ALTER TABLE {q(hdata)}.t ADD COLUMN later INT DEFAULT 9;
      UPDATE {q(hdata)}.t SET s='after',b=X'00' ''')
    path=run/'historical';rules=[historical+'*.*','!'+hskip+'.*'];env=dict(base,START_TS=str(start),TARGET_TS=str(until),SNAPSHOT_BATCH_SIZE='1')
    proc=capture(path,rules,env)
    deadline=time.monotonic()+60
    while True:
        assert proc.poll() is None,(proc.returncode,run)
        try:value=meta(path)
        except sqlite3.Error:value=None
        if value and 0<value['capture']['copied']<128 and not value['capture']['snapshot_done']:break
        assert time.monotonic()<deadline,run
        time.sleep(.002)
    stop(proc,crash=True);partial=meta(path)
    assert partial['capture']['baseline']==start
    assert [v['db_name']['O'] for v in partial['capture']['baseline_databases']]==sorted([hdata,hempty])
    (run/'historical-partial-meta.json').write_text(json.dumps(partial,indent=2)+'\n')
    sql(f'ALTER DATABASE {q(hdata)} CHARACTER SET latin1 COLLATE latin1_bin')
    proc=capture(path,rules,env);value=caught(proc,path,until,finished=True)
    assert value['id']==partial['id'] and value['capture']['baseline']==start and value['resolved']==until
    assert value['capture']['baseline_databases']==partial['capture']['baseline_databases']
    apply(path)
    def verify_historical():
        assert attributes(hdata,True)=='utf8\tutf8_unicode_ci'
        assert attributes(hempty,True)=='latin1\tlatin1_bin'
        assert not attributes(hskip,True)
        query=f"SELECT COUNT(*),SUM(id),SUM(s=CONCAT('before',id)),SUM(b=REPEAT('p',4096)) FROM {q(hdata)}.t"
        assert sql(query,True)=='128\t8256\t128\t128',(sql(query,True),run)
        assert sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{hdata}' AND table_name='t'",True)=='3'
    verify_historical();assert attributes(hdata)=='latin1\tlatin1_bin' and not attributes(hempty)
    (run/'historical-meta.json').write_text(json.dumps(value,indent=2)+'\n')
    check('a killed partial historical snapshot resumes the same baseline and database definitions after source ALTER/DROP, preserving the old table schema and all 128 old rows exactly at target_ts')

    def services():
        with urllib.request.urlopen(base['PD']+'/pd/api/v1/gc/safepoint',timeout=10) as response:
            return {p['service_id'] for p in json.load(response)['service_gc_safe_points'] if p['service_id'].startswith('ticdc-rs:')}
    before_gc=services();broken=run/'not-a-directory';broken.write_text('reject archive initialization')
    result=subprocess.run([str(binary),'redo','capture','--storage',broken.as_uri(),'--filter',current+'*.*','--no-apply'],env=base,text=True,capture_output=True,timeout=60)
    (run/'failed-initialization.log').write_text(result.stdout+result.stderr)
    assert result.returncode!=0 and ('File exists' in result.stderr or 'Not a directory' in result.stderr),(result.stderr,run)
    after_gc=services();assert before_gc==after_gc,(before_gc,after_gc,run)
    receipt['initialization_gc_cleanup']=dict(before=sorted(before_gc),after=sorted(after_gc),exit_code=result.returncode)
    check('archive initialization failure releases the metadata snapshot GC protection without changing existing archive safepoints')
    receipt.update(completed=True,commands=commands,current_metadata=str(run/'current-meta.json'),historical_metadata=str(run/'historical-meta.json'),
                   historical_start_ts=start,historical_target_ts=until,partial_rows=partial['capture']['copied'],
                   binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==digest,
                   owned_processes_stopped=all(proc.poll() is not None for proc,_ in servers))
finally:
    cleanup();(run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
