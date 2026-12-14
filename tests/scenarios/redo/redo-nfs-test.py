#!/usr/bin/env python3
"""Real NFSv4 mounts: cross-client locks, rollback recovery and redo replay."""
from control_test import *
import hashlib
import socket

image=base.get('REDO_NFS_IMAGE','ticdc-rs-nfs-tests:local')
binary=root/'target/debug/ticdc-rs'
binary_hash=hashlib.sha256(binary.read_bytes()).hexdigest()
prefix='ticdc-rs-nfs-'+re.sub('[^a-z0-9-]','-',run.name)
nfs_port=3049+offset
containers=[];children=[];checks=[]
db='nfs_'+re.sub('[^A-Za-z0-9]','_',run.name)
receipt=dict(completed=False,checks=checks,binary_sha256=binary_hash)
base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
base.update(SNAPSHOT='1',SNAPSHOT_BATCH_SIZE='7',SORTER_DIR='/tmp/sorter')
offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')

def docker(*args,ok=True,timeout=90):
    p=subprocess.run(['docker',*map(str,args)],text=True,capture_output=True,timeout=timeout)
    if ok is not None:assert (p.returncode==0)==ok,(args[:3],p.returncode,p.stdout[-1000:],p.stderr[-2000:],run)
    return p

def check(text):
    checks.append(text);print(f'PASS: {label} real NFS redo {text}',flush=True)

def start(name,*args):
    value=docker('run','-d','--init','--name',name,*args,image,*(['sleep','infinity'] if name!=prefix+'-server' else ['sh','-c','mkdir -p /run/ganesha /run/rpcbind /var/lib/nfs/ganesha; rpcbind -w; exec ganesha.nfsd -F -L /dev/stdout -f /etc/ganesha/ganesha.conf']))
    containers.append(name);return name

def command(client,*args,env=offline,ok=True):
    options=[v for key,value in env.items() if key in ['UPSTREAM','DOWNSTREAM','PD','STATUS','SNAPSHOT','SNAPSHOT_BATCH_SIZE','SORTER_DIR'] for v in ['-e',key+'='+value]]
    p=docker('exec',*options,client,'/opt/cdc','redo',*args,ok=ok,timeout=180)
    (run/f'command-{time.time_ns()}.log').write_text(p.stdout+p.stderr)
    return p

def meta(client,scheme='file'):
    return json.loads(command(client,'meta','--format=json','--storage',scheme+':///archive/feed').stdout)

def capture(client):
    log=open(run/f'capture-{len(children)}.log','w')
    options=[v for key,value in base.items() if key in ['UPSTREAM','DOWNSTREAM','PD','STATUS','SNAPSHOT','SNAPSHOT_BATCH_SIZE','SORTER_DIR'] for v in ['-e',key+'='+value]]
    p=subprocess.Popen(['docker','exec',*options,client,'sh','-c','echo $$ > /run/capture.pid; exec /opt/cdc "$@"','sh','redo','capture','--storage','nfs:///archive/feed','--filter',db+'.*','--no-apply'],stdout=log,stderr=log)
    children.append((p,client,'/run/capture.pid',log));return p

def stop_remote(p,client,path='/run/capture.pid',sig=signal.SIGTERM):
    docker('exec',client,'python3','-c',f"import os;from pathlib import Path;os.kill(int(Path({path!r}).read_text()),{int(sig)})")
    code=p.wait(timeout=45)
    assert code in ([137,-9] if sig==signal.SIGKILL else [0]),(code,run)

def caught(p,client):
    point=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        assert p.poll() is None,(p.returncode,run)
        try:
            m=meta(client);return m['capture']['snapshot_done'] and m['resolved']>=point
        except AssertionError:return False
    wait(ready,'NFS reader observes published capture frontier',attempts=1800)

def equal():
    query=f'SELECT id,n,HEX(b),s,extra FROM {db}.a ORDER BY id'
    assert sql(query)==sql(query,True),(query,sql(query),sql(query,True),run)

try:
    print('Real NFS redo artifacts:',run,flush=True)
    with socket.socket() as s:
        assert s.connect_ex(('127.0.0.1',nfs_port))!=0,('test NFS port occupied',nfs_port)
    export=run/'export';export.mkdir()
    config=run/'ganesha.conf'
    config.write_text('''NFS_Core_Param { fsid_device = true; Protocols = 4; NFS_Port = 2049; Enable_NLM = false; Enable_RQUOTA = false; }
NFSv4 { Grace_Period = 1; Lease_Lifetime = 5; Delegations = false; }
EXPORT { Export_Id = 1; Path = /exports; Pseudo = /redo; Access_Type = RW; Squash = No_Root_Squash; SecType = sys; Protocols = 4; Transports = TCP; FSAL { Name = VFS; } }
''')
    server=start(prefix+'-server','--cpus=1','--memory=512m','--cap-add=DAC_READ_SEARCH','--security-opt=seccomp=unconfined',
        '-p',f'127.0.0.1:{nfs_port}:2049','--mount',f'type=bind,src={export},dst=/exports',
        '--mount',f'type=bind,src={config},dst=/etc/ganesha/ganesha.conf,readonly')
    def listening():
        assert docker('inspect','-f','{{.State.Running}}',server).stdout.strip()=='true',run
        with socket.socket() as s:return s.connect_ex(('127.0.0.1',nfs_port))==0
    wait(listening,'NFS server ready')
    a,b=prefix+'-a',prefix+'-b'
    for client in [a,b]:
        mounts=['--mount',f'type=bind,src={binary},dst=/opt/cdc,readonly']
        start(client,'--cpus=2','--memory=2g','--network=host','--cap-add=SYS_ADMIN','--security-opt=apparmor=unconfined',*mounts)
        docker('exec',client,'mkdir','/archive')
        docker('exec',client,'mount','-t','nfs','-o',f'vers=4.1,proto=tcp,port={nfs_port},nosharecache,lookupcache=none,actimeo=0','127.0.0.1:/redo','/archive')
        mount=docker('exec',client,'findmnt','-n','-T','/archive','-o','FSTYPE,SOURCE,OPTIONS').stdout.strip()
        assert 'nfs4' in mount and 'vers=4.1' in mount,mount
        receipt.setdefault('mounts',{})[client]=mount
    receipt['image_id']=docker('image','inspect',image,'--format','{{.Id}}').stdout.strip()
    sql(f"CREATE DATABASE {db}; CREATE TABLE {db}.a(id INT PRIMARY KEY CLUSTERED,n DECIMAL(20,8),b BLOB,s VARCHAR(40)); INSERT INTO {db}.a VALUES"+','.join(f"({i},{i}.12345678,X'00ff','中文{i}')" for i in range(1,25)))
    p=capture(a);caught(p,b)
    modes=docker('exec',b,'python3','-c',"import sqlite3; c=sqlite3.connect('/archive/feed/archive.sqlite');print(c.execute('PRAGMA journal_mode').fetchone()[0])").stdout.strip()
    assert modes=='delete',modes
    command(b,'capture','--storage','local:///archive/feed','--filter',db+'.*','--no-apply',env=base,ok=False)
    assert 'another redo capture owns this archive' in sorted(run.glob('command-*.log'),key=lambda p:p.stat().st_mtime)[-1].read_text()
    check('two independent NFSv4.1 mounts observe one archive and enforce the same exclusive capture lock with rollback journaling')
    sql(f'ALTER TABLE {db}.a ADD COLUMN extra INT DEFAULT 7; UPDATE {db}.a SET n=n+1 WHERE id=1')
    caught(p,b);stop_remote(p,a)
    before=meta(b)
    script=run/'journal-fault.py'
    script.write_text('''import sqlite3,time
c=sqlite3.connect('/archive/feed/archive.sqlite')
c.execute('CREATE TABLE crash_probe(id INTEGER PRIMARY KEY,b BLOB)')
c.execute('INSERT INTO crash_probe VALUES(1,zeroblob(4194304))');c.commit()
c.execute('PRAGMA cache_size=32');c.execute('BEGIN IMMEDIATE')
c.execute('UPDATE crash_probe SET b=randomblob(4194304)')
print('READY',flush=True);time.sleep(300)
''')
    docker('cp',script,a+':/run/journal-fault.py')
    log=open(run/'journal-worker.log','w')
    worker=subprocess.Popen(['docker','exec',a,'sh','-c','echo $$ > /run/journal.pid; exec python3 /run/journal-fault.py'],stdout=log,stderr=log)
    children.append((worker,a,'/run/journal.pid',log))
    wait(lambda:'READY' in (run/'journal-worker.log').read_text(),'NFS SQLite writer has spilled pages')
    journal=export/'feed/archive.sqlite-journal'
    assert journal.is_file() and journal.stat().st_size>0 and any(journal.read_bytes()[:8])
    stop_remote(worker,a,'/run/journal.pid',signal.SIGKILL)
    recovered=meta(b,'local')
    assert recovered['resolved']==before['resolved'] and recovered['checkpoint']==before['checkpoint']
    assert not journal.exists()
    value=docker('exec',b,'python3','-c',"import sqlite3;c=sqlite3.connect('/archive/feed/archive.sqlite');print(c.execute('SELECT b=zeroblob(4194304) FROM crash_probe').fetchone()[0])").stdout.strip()
    assert value=='1',value
    check('a different NFS mount recovers a killed SQLite writer hot journal before read-only redo metadata access, preserving committed state')
    sql(f"UPDATE {db}.a SET s='after recovery',extra=9 WHERE id=2")
    p=capture(a);caught(p,b);stop_remote(p,a)
    sql(f'DROP DATABASE IF EXISTS {db}',True)
    command(b,'apply','--storage','local:///archive/feed','--sink-uri',base['DOWNSTREAM'],'--enable-profiling=false')
    equal();check('Rust cold replay through the local alias restores the NFS snapshot and later DDL/DML without source endpoints')
    receipt['completed']=True
finally:
    for p,client,path,log in reversed(children):
        if p.poll() is None:
            try:stop_remote(p,client,path)
            except Exception:
                docker('rm','-f',client,ok=None);p.wait(timeout=30)
        log.close()
    for client in reversed(containers):
        if client!=prefix+'-server':docker('exec',client,'umount','-l','/archive',ok=None)
        output=docker('logs',client,ok=None)
        (run/(client+'.log')).write_text(output.stdout+output.stderr)
        docker('rm','-f',client,ok=None)
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==binary_hash,
                   owned_processes_stopped=all(p.poll() is not None for p,_,_,_ in children),
                   owned_containers_removed=not any(name in docker('ps','-a','--format','{{.Names}}').stdout.splitlines() for name in containers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
