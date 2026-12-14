#!/usr/bin/env python3
"""Database DDL in real TiKV redo, offline recovery and the native Go applier."""
from control_test import *
import hashlib
import sqlite3

binary=Path(os.environ.get('REDO_DATABASE_BINARY',root/'target/debug/ticdc-rs')).resolve()
digest=hashlib.sha256(binary.read_bytes()).hexdigest()
prefix='redo_db_'+re.sub('[^A-Za-z0-9]','_',run.name)
empty=prefix+'_empty';defaults=prefix+'_defaults';data=prefix+'_data';excluded=prefix+'_skip'
archive=run/'archive';uri=archive.as_uri();checks=[];commands=[]
receipt=dict(completed=False,binary_sha256=digest,checks=checks)
base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
base.update(SNAPSHOT='1',SORTER_DIR=str(run/'sorter'))
offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')
rules=[prefix+'*.*','!'+excluded+'.*']

def meta():
    with sqlite3.connect(archive/'archive.sqlite') as db:
        row=db.execute('SELECT json FROM state').fetchone()
        return json.loads(row[0]) if row else None

def capture():
    log=open(run/f'capture-{len(servers)}.log','w')
    args=[str(binary),'redo','capture','--storage',uri,'--no-apply']
    for rule in rules:args+=['--filter',rule]
    proc=subprocess.Popen(args,env=base,stdout=log,stderr=log);servers.append((proc,log))
    return proc

def caught(proc):
    ts=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        assert proc.poll() is None,(proc.returncode,run)
        try:
            value=meta()
            return value and value['capture']['snapshot_done'] and value['resolved']>=ts
        except sqlite3.Error:return False
    wait(ready,'database DDL redo frontier',attempts=1800)
    return ts

def apply():
    result=subprocess.run([str(binary),'redo','apply','--format=json','--storage',uri],env=offline,text=True,capture_output=True,timeout=120)
    commands.append(dict(action='rust-apply',exit_code=result.returncode))
    (run/f'apply-{len(commands)}.log').write_text(result.stdout+result.stderr)
    assert result.returncode==0,(result.stderr[-4000:],run)

def attributes(name,target=False):
    return sql("SELECT REPLACE(DEFAULT_CHARACTER_SET_NAME,'utf8mb3','utf8'),REPLACE(DEFAULT_COLLATION_NAME,'utf8mb3','utf8') FROM information_schema.SCHEMATA WHERE SCHEMA_NAME='"+name+"'",target)

def verify():
    assert attributes(defaults)==attributes(defaults,True)=='utf8mb4\tutf8mb4_unicode_ci'
    assert attributes(data)==attributes(data,True)=='latin1\tlatin1_bin'
    assert not attributes(empty,True) and not attributes(excluded,True)
    query=f'SELECT id,HEX(CONVERT(s USING utf8mb4)) FROM {data}.t ORDER BY id'
    source,target=sql(query),sql(query,True)
    assert source==target=='2\t636166C3A9',(source,target,run)

def check(text):
    checks.append(text);print(f'PASS: {label} redo database {text}',flush=True)

try:
    print(f'Redo database artifacts: {run}',flush=True)
    proc=capture();caught(proc)
    sql(f'''CREATE DATABASE {empty};
      CREATE DATABASE {defaults} CHARACTER SET utf8 COLLATE utf8_unicode_ci;
      CREATE DATABASE {data}; CREATE TABLE {data}.t(id INT PRIMARY KEY,n INT); INSERT INTO {data}.t VALUES(1,10);
      CREATE DATABASE {excluded}; CREATE TABLE {excluded}.ignored(id INT PRIMARY KEY)''')
    caught(proc);stop(proc);apply()
    assert attributes(empty,True)
    assert attributes(defaults)==attributes(defaults,True)=='utf8\tutf8_unicode_ci'
    assert sql(f'SELECT id,n FROM {data}.t',True)=='1\t10'
    assert not attributes(excluded,True)
    check('captures CREATE of empty databases with source defaults, delivers following table rows and excludes unmatched schemas')

    sql(f'USE {defaults}; ALTER DATABASE CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci; DROP DATABASE {empty}; DROP DATABASE {data}')
    proc=capture();caught(proc);stop(proc)
    # The target may already reflect a DROP whose DDL intent did not finish.
    sql(f'DROP DATABASE {empty}',True)
    apply()
    assert attributes(defaults)==attributes(defaults,True)=='utf8mb4\tutf8mb4_unicode_ci'
    assert not attributes(empty,True) and not attributes(data,True)
    check('captures offline ALTER DATABASE without an explicit name and DROP of already-absent and populated databases at the shared CDC frontier')

    sql(f"CREATE DATABASE {data} CHARACTER SET latin1 COLLATE latin1_bin; CREATE TABLE {data}.t(id INT PRIMARY KEY,s VARCHAR(20)); INSERT INTO {data}.t VALUES(2,'café')")
    proc=capture();caught(proc);stop(proc);apply();verify()
    check('recreated database defaults and the new table identity replay with exact converted text without source endpoints')

    receipt.update(completed=True,commands=commands,attributes=dict(defaults=attributes(defaults,True),data=attributes(data,True)),
                   binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==digest,
                   owned_processes_stopped=all(proc.poll() is not None for proc,_ in servers))
finally:
    cleanup()
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
