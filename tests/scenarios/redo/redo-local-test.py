#!/usr/bin/env python3
"""File/local/nfs aliases and recovery of a genuinely killed SQLite writer."""
from control_test import *
import hashlib
import sqlite3

binary=root/'target/debug/ticdc-rs'
digest=hashlib.sha256(binary.read_bytes()).hexdigest()
archive=run/'archive space+中文'
path=urllib.parse.urlsplit(archive.as_uri()).path
uris={scheme:scheme+'://'+path for scheme in ['file','local','nfs']}
uri='nfs://user:pass@ignored.invalid:1234'+path+'?unused=%zz#ignored'
db='local_'+re.sub('[^A-Za-z0-9]','_',run.name)
checks=[];receipt=dict(completed=False,checks=checks,binary_sha256=digest)
base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
base.update(SNAPSHOT='1',SNAPSHOT_BATCH_SIZE='7',SORTER_DIR=str(run/'sorter'))
offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')

def check(text):
    checks.append(text);print(f'PASS: {label} local redo {text}',flush=True)

def command(*args,env=offline,ok=True,binary=binary):
    p=subprocess.run([str(binary),'redo',*args],env=env,text=True,capture_output=True,timeout=180)
    (run/f'command-{time.time_ns()}.log').write_text(p.stdout+p.stderr)
    assert (p.returncode==0)==ok,(args[:2],p.returncode,p.stderr,run)
    return p

def meta(scheme='file'):
    return json.loads(command('meta','--format=json','--storage',uris[scheme]).stdout)

def capture(storage=uri):
    log=open(run/f'capture-{len(servers)}.log','w')
    p=subprocess.Popen([str(binary),'redo','capture','--storage',storage,'--filter',db+'.*','--no-apply'],env=base,stdout=log,stderr=log)
    servers.append((p,log));return p

def caught(p):
    point=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        assert p.poll() is None,(p.returncode,run)
        try:
            m=meta();return m['capture']['snapshot_done'] and m['resolved']>=point
        except AssertionError:return False
    wait(ready,'local alias frontier',attempts=1800)

def equal():
    query=f'SELECT id,n,HEX(b),s,extra FROM {db}.a ORDER BY id'
    assert sql(query)==sql(query,True),(query,sql(query),sql(query,True),run)

try:
    print('Local redo artifacts:',run,flush=True)
    sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.a(id INT PRIMARY KEY CLUSTERED,n DECIMAL(20,8),b BLOB,s VARCHAR(40)); INSERT INTO {db}.a VALUES'+','.join(f"({i},{i}.12345678,X'00ff','中文{i}')" for i in range(1,25)))
    p=capture();caught(p)
    assert len({meta(s)['id'] for s in uris})==1
    duplicate=command('capture','--storage',uris['local'],'--filter',db+'.*','--no-apply',env=base,ok=False)
    assert 'another redo capture owns this archive' in duplicate.stderr
    check('escaped paths and ignored URI authority/query share one archive and exclusive capture lock through file/local/nfs aliases')
    sql(f'ALTER TABLE {db}.a ADD COLUMN extra INT DEFAULT 7; UPDATE {db}.a SET n=n+1 WHERE id=1')
    caught(p);stop(p)
    before=meta()
    with sqlite3.connect(archive/'archive.sqlite') as c:assert c.execute('PRAGMA journal_mode').fetchone()[0]=='delete'
    code='''import sqlite3,sys,time
c=sqlite3.connect(sys.argv[1]);c.execute('CREATE TABLE crash_probe(id INTEGER PRIMARY KEY,b BLOB)')
c.execute('INSERT INTO crash_probe VALUES(1,zeroblob(4194304))');c.commit()
c.execute('PRAGMA cache_size=32');c.execute('BEGIN IMMEDIATE')
c.execute('UPDATE crash_probe SET b=randomblob(4194304)')
print('READY',flush=True);time.sleep(300)
'''
    log=open(run/'journal-worker.log','w')
    worker=subprocess.Popen(['python3','-u','-c',code,str(archive/'archive.sqlite')],stdout=log,stderr=log)
    servers.append((worker,log))
    wait(lambda:'READY' in (run/'journal-worker.log').read_text(),'SQLite has spilled uncommitted pages')
    journal=archive/'archive.sqlite-journal'
    assert journal.stat().st_size>0 and any(journal.read_bytes()[:8])
    receipt['hot_journal_bytes']=journal.stat().st_size
    worker.kill();assert worker.wait(timeout=10)==-signal.SIGKILL
    recovered=meta('local')
    assert recovered['resolved']==before['resolved'] and recovered['checkpoint']==before['checkpoint']
    assert not journal.exists()
    with sqlite3.connect((archive/'archive.sqlite').as_uri()+'?mode=ro',uri=True) as c:
        assert c.execute('SELECT b=zeroblob(4194304) FROM crash_probe').fetchone()[0]==1
    check('read-only metadata access recovers a killed writer hot rollback journal before reading, preserving committed watermarks and original pages')
    sql(f"UPDATE {db}.a SET s='after recovery',extra=9 WHERE id=2")
    p=capture(uris['local']);caught(p);stop(p)
    with sqlite3.connect(archive/'archive.sqlite') as c:assert c.execute('PRAGMA journal_mode').fetchone()[0]=='delete'
    assert not (archive/'archive.sqlite-wal').exists()
    check('a writer restarted through another alias preserves rollback mode and captures later changes in the same generation')
    sql(f'DROP DATABASE IF EXISTS {db}',True)
    command('apply','--storage',uris['file'],'--sink-uri',base['DOWNSTREAM'],'--enable-profiling=false')
    equal();check('Rust offline replay through the file alias restores exact rows without source SQL or PD endpoints')
    receipt['completed']=True
finally:
    cleanup()
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==digest,
                   owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
