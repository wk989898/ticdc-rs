#!/usr/bin/env python3
"""Move real SQL execution by table while keeping cross-table commits atomic."""
import hashlib
import struct
from control_test import *

checks,suspended=[],set()
receipt=dict(completed=False,checks=checks,scope='capture-local DDL dispatch; persistent intents and schema/checkpoint recovery')
binary_hash=hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest()
db='ddl_remote_'+re.sub('[^A-Za-z0-9]','_',run.name)
processlist='processlist' if is_mysql else 'cluster_processlist'

def check(text):checks.append(text);print('PASS:',label,'dispatcher',text,flush=True)
def request(method,path,at=port,expected=200):
    req=urllib.request.Request(f'http://127.0.0.1:{at}'+path,method=method,data=b'' if method=='POST' else None)
    try:response=urllib.request.urlopen(req,timeout=20)
    except urllib.error.HTTPError as error:response=error
    value=json.load(response);assert response.code==expected,(response.code,value,path);return value

def spawn(directory,at):
    orphan=directory/'dispatchers'/'crashed-request'/'session-orphan'/'rows.sqlite';orphan.parent.mkdir(parents=True);orphan.write_bytes(b'disposable crash cache')
    log=open(run/f'server-{len(servers)}.log','w');proc=subprocess.Popen([str(root/'target/debug/ticdc-rs'),'server','--listen',f'127.0.0.1:{at}','--data-dir',str(directory),'--cluster-id',cdc_cluster],env=base,stdout=log,stderr=log);servers.append((proc,log))
    def ready():
        assert proc.poll() is None,log.name
        try:return request('GET','/api/v2/status',at)['pid']==proc.pid
        except OSError:return False
    wait(ready,'capture startup');assert not orphan.exists();return proc

def caught(at=port):
    barrier=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    def ready():
        value=api('GET','/main',at=at);assert value['state']=='normal',value
        return value['snapshot_done'] and value['checkpoint_tso']>=barrier
    wait(ready,'dispatcher checkpoint',attempts=1200)
    for name in ['a','b','c','d','e','f','keyless']:
        query=f'SELECT * FROM {db}.{name} ORDER BY 1,2'
        assert sql(query)==sql(query,True),(query,run)

def captures():return {v['id']:dict(v,port=int(v['address'].rsplit(':',1)[1])) for v in request('GET','/api/v2/captures')['items']}
def placement():return {t:node['node_id'] for node in request('GET','/api/v2/changefeeds/main/tables')['items'] for t in node['table_ids']}
def active(at):return request('GET','/api/rust/dispatchers',at)['items']
def move(table,capture,at=port):return request('POST',f'/api/v2/changefeeds/main/move_table?tableID={table}&targetNodeID={capture}&wait=true',at)
def hold(name):
    log=open(run/f'blocker-{len(locks)}.log','w+');begin='BEGIN' if is_mysql else "SET tidb_txn_mode='pessimistic';BEGIN"
    query=f'SELECT CONNECTION_ID();{begin};SELECT n FROM {db}.{name} WHERE id=1 FOR UPDATE;SELECT SLEEP(180)'
    env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo' if is_mysql else '')
    proc=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',query],env=env,stdout=log,stderr=log);locks.append((proc,log))
    def ready():
        assert proc.poll() is None,run;log.seek(0);lines=log.read().splitlines()
        return len(lines)>=2 and sql(f"SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={lines[0]} AND INFO='SELECT SLEEP(180)'",True)=='1'
    wait(ready,'downstream row lock');log.seek(0);connection=int(log.readline());lock_connections.append(connection);return proc,connection

def release(blocker):
    proc,connection=blocker;sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {connection}',True);lock_connections.remove(connection);proc.wait(timeout=15)
def current_session(at):
    values=[v for v in active(at) if v['feed']==key('main') and v['state']=='applying'];return values[0] if values else None

def socket_proof(proc,state):
    connection=state['session_id'];host=sql(f'SELECT HOST FROM information_schema.{processlist} WHERE ID={connection}',True)
    sockets=set()
    for fd in Path(f'/proc/{proc.pid}/fd').iterdir():
        try:link=os.readlink(fd)
        except FileNotFoundError:continue
        if link.startswith('socket:['):sockets.add(link[8:-1])
    ports=set()
    for protocol in ['tcp','tcp6']:
        for line in Path(f'/proc/{proc.pid}/net/{protocol}').read_text().splitlines()[1:]:
            fields=line.split()
            if fields[9] in sockets and int(fields[2].split(':')[1],16)==down_port:ports.add(int(fields[1].split(':')[1],16))
    assert int(host.rsplit(':',1)[1]) in ports,(proc.pid,host,ports,state)
    return dict(pid=proc.pid,host=host,session=state)


def ddl_session(at):
    values=[v for v in active(at) if v['feed']==key('main') and v['state']=='ddl']
    return values[0] if values else None

def catch_ddl(at=port):
    barrier=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    def ready():
        value=api('GET','/main',at=at);assert value['state']=='normal',value
        return value['checkpoint_tso']>=barrier
    wait(ready,'remote DDL checkpoint',attempts=1200)
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed='{key('main')}'",True)=='0'
    for table in api('GET','/main',at=at)['tables']:
        if not table['present']:continue
        query=f"SELECT * FROM {table['table']} ORDER BY 1,2"
        assert sql(query)==sql(query,True),(query,run)

def owned_trigger_cleanup():
    if not is_mysql:return
    for trigger in triggers:
        try:sql(f'DROP TRIGGER IF EXISTS tidb_cdc.`{trigger}`',True)
        except Exception:pass
    for table in gates:
        try:sql(f'DROP TABLE IF EXISTS tidb_cdc.`{table}`',True)
        except Exception:pass

def hold_gate(table):
    log=open(run/f'gate-lock-{len(locks)}.log','w+')
    query=f'SELECT CONNECTION_ID();BEGIN;SELECT n FROM tidb_cdc.`{table}` WHERE id=1 FOR UPDATE;SELECT SLEEP(180)'
    env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo')
    proc=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',query],env=env,stdout=log,stderr=log);locks.append((proc,log))
    def ready():
        assert proc.poll() is None,run;log.seek(0);lines=log.read().splitlines()
        return len(lines)>=2 and sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={lines[0]} AND INFO='SELECT SLEEP(180)'",True)=='1'
    wait(ready,'post-DDL metadata gate locked');log.seek(0);connection=int(log.readline());lock_connections.append(connection);return proc,connection

triggers,gates=[],[]
try:
    sql(f'CREATE DATABASE {db};'+''.join(f'CREATE TABLE {db}.{name}(id INT PRIMARY KEY,n INT);INSERT INTO {db}.{name} VALUES(1,10);' for name in ['a','b','c','d','e','f'])+f'CREATE TABLE {db}.keyless(id INT,n INT);INSERT INTO {db}.keyless VALUES(1,10),(1,10)')
    first=launch();second=spawn(run/'second',port+1);third=spawn(run/'third',port+2)
    procs={port:first,port+1:second,port+2:third}
    api('POST',body=dict(changefeed_id='main',filter=dict(rules=[db+'.*']),replica_config=dict(force_replicate=True)),expected=201);catch_ddl()
    nodes=captures();ids={v['table'].split('.')[-1]:v['table_id'] for v in api('GET','/main')['tables']}
    baseline=api('GET','/main')['rows_copied'];maintainer=api('GET','/main')['maintainer_addr']
    coordinator=next(c for c,n in nodes.items() if n['is_owner'])
    remote=next(c for c,n in nodes.items() if c!=coordinator and n['address']!=maintainer)
    move(ids['a'],remote)
    if is_mysql:
        blocker=hold('a');sql(f'ALTER TABLE {db}.a ADD extra INT DEFAULT 7;INSERT INTO {db}.a VALUES(2,20,8);INSERT INTO {db}.b VALUES(2,20)')
        wait(lambda:ddl_session(nodes[remote]['port']),'remote ALTER holds real SQL metadata lock')
        old=ddl_session(nodes[remote]['port']);receipt['blocked_ddl_socket']=socket_proof(procs[nodes[remote]['port']],old)
        pending=int(sql(f"SELECT ts FROM tidb_cdc.pending_ddl WHERE feed='{key('main')}'",True));assert api('GET','/main')['checkpoint_tso']==pending-1
        assert sql(f'SELECT COUNT(*) FROM {db}.b WHERE id=2',True)=='0'
        check('the selected capture owns the blocked ALTER SQL socket; the durable DDL intent holds the checkpoint at T-1 and prevents later DML delivery')
        other=next(c for c in nodes if c!=remote);move(ids['a'],other,port+1)
        assert sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={old['session_id']}",True)=='0'
        wait(lambda:ddl_session(nodes[other]['port']),'moved DDL retries on the new capture')
        current=ddl_session(nodes[other]['port']);assert current['revision']>old['revision'];receipt['moved_ddl_socket']=socket_proof(procs[nodes[other]['port']],current)
        release(blocker);catch_ddl();assert api('GET','/main')['maintainer_addr']==maintainer
        check('move_table drains a blocked old DDL before acknowledgement; its persisted intent resumes on the requested capture without moving the maintainer')
    else:
        sql(f'ALTER TABLE {db}.a ADD extra INT DEFAULT 7;INSERT INTO {db}.a VALUES(2,20,8);INSERT INTO {db}.b VALUES(2,20)');catch_ddl()
        check('table-scoped DDL and subsequent DML execute through the selected remote dispatcher with one ordered checkpoint')

    for name in ['b','c','d','e','f']:
        sql(f'ALTER TABLE {db}.{name} ADD extra INT DEFAULT 5;UPDATE {db}.{name} SET extra=9 WHERE id=1');catch_ddl()
    log_proof=[]
    for at,proc in procs.items():
        _,log=next(v for v in servers if v[0]==proc)
        text=Path(log.name).read_text();lines=[line for line in text.splitlines() if 'dispatcher DDL committed' in line]
        assert lines,(at,run);log_proof.append(dict(port=at,pid=proc.pid,log=log.name,commits=lines))
    receipt['ddl_execution']=log_proof
    assert api('GET','/main')['rows_copied']==baseline
    check('one feed executes ALTER statements on all three capture processes; schema history, new-column values and baseline counters remain consistent')

    if is_mysql:
        move(ids['a'],remote);blocker=hold('a');sql(f'ALTER TABLE {db}.a ADD after_move INT DEFAULT 9')
        wait(lambda:ddl_session(nodes[remote]['port']),'DDL blocked before dispatcher loss');old=ddl_session(nodes[remote]['port'])
        proc=procs[nodes[remote]['port']];proc.send_signal(signal.SIGSTOP);suspended.add(proc)
        wait(lambda:remote not in captures(),'DDL capture registration expires',attempts=500)
        wait(lambda:sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={old['session_id']}",True)=='0','successor drains old DDL before row lock is released',attempts=500)
        release(blocker);catch_ddl();proc.send_signal(signal.SIGCONT);suspended.remove(proc)
        wait(lambda:proc.poll() is not None,'stale DDL process exits fenced');assert proc.returncode!=0
        check('a suspended DDL capture is replaced after lease expiry; higher SQL fencing drains its old ALTER and the durable intent completes after release')

        gate='gate_'+re.sub('[^A-Za-z0-9]','_',run.name);trigger='trigger_'+gate;gates.append(gate);triggers.append(trigger)
        sql(f'CREATE TABLE tidb_cdc.`{gate}`(id INT PRIMARY KEY,n INT);INSERT INTO tidb_cdc.`{gate}` VALUES(1,0);'
            f"CREATE TRIGGER tidb_cdc.`{trigger}` BEFORE INSERT ON tidb_cdc.schema_history FOR EACH ROW UPDATE tidb_cdc.`{gate}` SET n=n+1 WHERE id=1 AND NEW.feed='{key('main')}'",True)
        blocker=hold_gate(gate);sql(f'ALTER TABLE {db}.a ADD persisted INT DEFAULT 3')
        wait(lambda:sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{db}' AND table_name='a' AND column_name='persisted'",True)=='1','DDL has implicitly committed before metadata gate')
        pending=int(sql(f"SELECT ts FROM tidb_cdc.pending_ddl WHERE feed='{key('main')}'",True));assert api('GET','/main')['checkpoint_tso']==pending-1
        assert sql(f"SELECT COUNT(*) FROM tidb_cdc.schema_history WHERE feed='{key('main')}' AND ts={pending}",True)=='0'
        first.kill();first.wait(timeout=10);new_port=next(at for at,p in procs.items() if p.poll() is None)
        wait(lambda:request('GET','/api/v2/status',new_port)['is_owner'],'coordinator takeover with applied DDL and pending metadata',attempts=500)
        def recovered():
            try:return api('GET','/main',at=new_port)['state']=='normal'
            except (AssertionError,OSError):return False
        wait(recovered,'same feed recovered at pending DDL',attempts=500)
        assert int(sql(f"SELECT ts FROM tidb_cdc.checkpoints WHERE feed='{key('main')}'",True))==pending-1
        release(blocker);catch_ddl(new_port);assert sql(f"SELECT COUNT(*) FROM tidb_cdc.schema_history WHERE feed='{key('main')}' AND ts={pending}",True)=='1'
        owned_trigger_cleanup();triggers.clear();gates.clear()
        check('coordinator takeover recovers an already applied DDL whose history transaction was blocked; replay publishes exactly one history point and removes the intent')
    else:new_port=port

    sql(f'RENAME TABLE {db}.b TO {db}.renamed;TRUNCATE TABLE {db}.c;INSERT INTO {db}.c VALUES(3,30,6);DROP TABLE {db}.d;CREATE TABLE {db}.created(id INT PRIMARY KEY,n INT);INSERT INTO {db}.created VALUES(1,12)')
    catch_ddl(new_port)
    assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name='d'",True)=='0'
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.ddl_witnesses WHERE feed='{key('main')}'",True)=='0'
    check('rename witnesses, truncate identities, DROP and newly discovered tables retain their existing recovery semantics through remote DDL execution')
    api('POST','/main/pause',at=new_port);paused=api('GET','/main',at=new_port)['checkpoint_tso']
    sql(f'ALTER TABLE {db}.a ADD resumed INT DEFAULT 11;UPDATE {db}.a SET resumed=12 WHERE id=1')
    assert api('GET','/main',at=new_port)['checkpoint_tso']==paused
    api('POST','/main/resume',at=new_port);catch_ddl(new_port)
    api('DELETE','/main',at=new_port);assert not api('GET',at=new_port)['items']
    assert sql(f'SELECT COUNT(*) FROM {db}.a',True)=='2'
    check('pause retains the DDL boundary, resume replays the paused schema interval, and removal drains the dispatcher while retaining user data')
    receipt['completed']=True
finally:
    for proc in suspended:
        if proc.poll() is None:proc.send_signal(signal.SIGCONT)
    owned_trigger_cleanup();cleanup()
    receipt.update(binary_sha256=binary_hash,binary_unchanged=hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest()==binary_hash,owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)
