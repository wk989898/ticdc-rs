#!/usr/bin/env python3
"""Mixed LZ4/plain redo history, quota accounting, crash recovery and upstream replay."""
from control_test import *
from s3_test import Storage
import hashlib
import shutil
import sqlite3

remote='S3_TEST_ENDPOINT' in base
objects=Storage(base['S3_TEST_ENDPOINT'],base['S3_TEST_BUCKET'],base['AWS_ACCESS_KEY_ID'],base['AWS_SECRET_ACCESS_KEY']) if remote else None
uri=objects.uri('compression/'+run.name) if remote else (run/'archive').as_uri()
base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
base.update(SNAPSHOT='1',SNAPSHOT_BATCH_SIZE='1',REDO_CACHE_DIR=str(run/'cache'),SORTER_DIR=str(run/'sorter'))
offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')
db='compression_'+re.sub('[^A-Za-z0-9]','_',run.name)
checks=[]

def check(text):
    checks.append(text);print(f'PASS: {label} redo compression {"S3" if remote else "file"} {text}',flush=True)

def command(*args,env=offline):
    result=subprocess.run([str(root/'target/debug/ticdc-rs'),*args],env=env,text=True,capture_output=True,timeout=180)
    assert result.returncode==0,(args[:2],result.returncode,result.stderr,run)
    return result.stdout

def meta():
    try:return json.loads(command('redo','meta','--storage',uri,'--format=json'))
    except AssertionError:return None

def capture(mode='lz4'):
    output=open(run/f'capture-{len(servers)}.log','w')
    proc=subprocess.Popen([str(root/'target/debug/ticdc-rs'),'redo','capture','--storage',uri,
        '--filter',db+'.*','--no-apply','--compression',mode,'--disk-quota-bytes',str(1<<20)],env=base,stdout=output,stderr=output)
    servers.append((proc,output));return proc

def captured(proc):
    barrier=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        assert proc.poll() is None,(proc.returncode,run)
        m=meta();return m and m['capture']['snapshot_done'] and m['resolved']>=barrier
    wait(ready,'compressed capture frontier',attempts=1800)

def same():
    query=f'SELECT id,n,SHA2(b,256),HEX(s),extra FROM {db}.a ORDER BY id'
    assert sql(query)==sql(query,True),(query,run)


try:
    print(f'Redo compression artifacts: {run}',flush=True)
    sql(f'''CREATE DATABASE {db}; CREATE TABLE {db}.a(id INT PRIMARY KEY,n DECIMAL(20,8),b MEDIUMBLOB,s VARCHAR(40));
      INSERT INTO {db}.a VALUES '''+','.join(f"({i},123.12345678,REPEAT('p',65536),'中文')" for i in range(1,97)))
    proc=capture()
    def partial():
        assert proc.poll() is None,(proc.returncode,run)
        m=meta();return m and m['capture']['copied']>0 and not m['capture']['snapshot_done']
    wait(partial,'partial compressed snapshot',attempts=1200)
    initial=meta()['capture']['baseline'];stop(proc,crash=True)
    proc=capture();captured(proc);stop(proc)
    m=meta();assert m['capture']['baseline']==initial and m['capture']['compression']=='lz4'
    if remote:
        files=[s for s in objects.catalog(uri).values()]
        physical=sum(s['size'] for s in files)
        assert all(objects.get(uri,s['name']).startswith(b'\x04\x22\x4d\x18') for s in files)
    else:
        with sqlite3.connect(run/'archive/archive.sqlite') as connection:
            physical=connection.execute('SELECT SUM(size) FROM segments').fetchone()[0]
            logical=connection.execute('SELECT SUM(size) FROM events').fetchone()[0]
        assert logical>6<<20
        assert all(p.read_bytes().startswith(b'\x04\x22\x4d\x18') for p in (run/'archive').glob('*.log'))
    assert physical<1<<20,physical
    check('a killed partial snapshot resumes the original TSO and archives over 6 MiB of row values inside a 1 MiB physical-log quota')
    proc=capture('none')
    sql(f"ALTER TABLE {db}.a ADD COLUMN extra INT DEFAULT 7; UPDATE {db}.a SET n=-0.00000001 WHERE id=1; INSERT INTO {db}.a(id,n,b,s) VALUES(97,2,X'00ff','plain')")
    captured(proc);stop(proc)
    proc=capture();sql(f"UPDATE {db}.a SET s='compressed',extra=8 WHERE id=2; DELETE FROM {db}.a WHERE id=3")
    captured(proc);stop(proc)
    if remote:
        files=list(objects.catalog(uri).values());magic={objects.get(uri,s['name'])[:4] for s in files}
        shutil.rmtree(run/'cache')
    else:magic={p.read_bytes()[:4] for p in (run/'archive').glob('*.log')}
    assert b'\x04\x22\x4d\x18' in magic and len(magic)>1,magic
    check('switching compression after restart preserves mixed LZ4/plain DML and DDL history; S3 replay can rebuild from an empty cache')
    suffix=re.sub('[^A-Za-z0-9]','',run.name[-8:]);encoded_user='lz4enc'+suffix;plain_user='lz4plain'+suffix
    sql(f"CREATE USER '{encoded_user}'@'%' IDENTIFIED BY '123456'; GRANT ALL PRIVILEGES ON *.* TO '{encoded_user}'@'%'; CREATE USER '{plain_user}'@'%' IDENTIFIED BY 'MTIzNDU2'; GRANT ALL PRIVILEGES ON *.* TO '{plain_user}'@'%'",True)
    target=urllib.parse.urlsplit(base['DOWNSTREAM'])
    encoded_sink=urllib.parse.urlunsplit(target._replace(netloc=f'{encoded_user}:MTIzNDU2@{target.hostname}:{target.port}'))
    plain_sink=urllib.parse.urlunsplit(target._replace(netloc=f'{plain_user}:MTIzNDU2@{target.hostname}:{target.port}'))
    command('redo','apply','--storage',uri,'--sink-uri',encoded_sink,'--enable-profiling=false');same()
    check('Rust offline replay restores mixed files and exact SQL values after authentication falls back from 1045 to the decoded password')
    command('redo','apply','--storage',uri,'--sink-uri',plain_sink,'--enable-profiling=false');same()
    check('a valid literal password that looks like base64 is tried first and remains valid')
    locations=[run/'archive/readers'] if not remote else list((run/'cache').glob('*/readers'))
    assert all(not any(p.is_dir() for p in location.iterdir()) for location in locations if location.exists())
    check('reader-owned decompressed files are removed after replay')
finally:
    cleanup()
    (run/'verification.json').write_text(json.dumps(dict(completed=len(checks)==5,checks=checks),indent=2)+'\n')
