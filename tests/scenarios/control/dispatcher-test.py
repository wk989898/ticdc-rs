#!/usr/bin/env python3
"""Move real SQL execution by table while keeping cross-table commits atomic."""
import hashlib
import struct
from control_test import *

checks,suspended=[],set()
receipt=dict(completed=False,checks=checks,scope='distributed SQL transaction dispatchers; table routing with atomic catalog checkpoints')
binary_hash=hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest()
db='disp_'+re.sub('[^A-Za-z0-9]','_',run.name)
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

try:
    sql(f'CREATE DATABASE {db};'+''.join(f'CREATE TABLE {db}.{name}(id INT PRIMARY KEY,n INT);INSERT INTO {db}.{name} VALUES(1,10);' for name in ['a','b','c','d','e','f'])+f'CREATE TABLE {db}.keyless(id INT,n INT);INSERT INTO {db}.keyless VALUES(1,10),(1,10)')
    first=launch();api('POST',body=dict(changefeed_id='main',filter=dict(rules=[db+'.*']),replica_config=dict(force_replicate=True)),expected=201);caught()
    snapshot=api('GET','/main')['rows_copied']
    second=spawn(run/'second',port+1);third=spawn(run/'third',port+2)
    procs={port:first,port+1:second,port+2:third}
    def assigned():
        return any(any(t['feed']==key('main') and t['state']=='running' for t in request('GET','/api/rust/maintainers',at)['items']) for at in procs)
    wait(assigned,'catalog upgraded to durable maintainer assignment',attempts=400)
    nodes=captures();routes=placement();assert len(set(routes.values()))==3,routes
    info=api('GET','/main');ids={v['table'].split('.')[-1]:v['table_id'] for v in info['tables']}
    proofs=[]
    for capture,node in nodes.items():
        name=next(name for name,table in ids.items() if name!='keyless' and routes[table]==capture)
        blocker=hold(name);sql(f'UPDATE {db}.{name} SET n=n+1 WHERE id=1')
        state=[]
        def executing():
            value=current_session(node['port'])
            if value:state[:]=[value]
            return bool(value)
        wait(executing,'real SQL dispatcher executes on advertised table node');proofs.append(socket_proof(procs[node['port']],state[0]));release(blocker);caught()
    # Repeated requests reuse one feed namespace; every completed request
    # removes its session data, including the malformed requests below.
    receipt['sql_socket_ownership']=proofs
    check('one feed routes real single-table SQL transactions to all three captures; each data socket belongs to its advertised process')

    # A valid current assignment reaches the real body parser. The forged
    # future frontier must never reach SQL when the stream is incomplete.
    slot_key=f'/tidb/ticdc-rs/{cdc_cluster}/maintainers/'+hashlib.sha256((key('main')+'/dispatcher').encode()).hexdigest()
    records=etcd_request('range',dict(key=encoded(slot_key))).get('kvs',[])
    if not records:
        roles=sql(f"SELECT CAST(feed AS CHAR) FROM tidb_cdc.worker_sessions WHERE LEFT(feed,{len(key('main')+'/dispatcher/parallel/')})='{key('main')}/dispatcher/parallel/' ORDER BY feed",True).splitlines()
        for role in roles:
            slot_key=f'/tidb/ticdc-rs/{cdc_cluster}/maintainers/'+hashlib.sha256(role.encode()).hexdigest()
            records=etcd_request('range',dict(key=encoded(slot_key))).get('kvs',[])
            if records:break
    assert len(records)==1,records
    record=records[0];work=json.loads(base64.b64decode(record['value']))
    catalog=json.loads(sql(f"SELECT schema_json FROM tidb_cdc.checkpoints WHERE feed='{key('main')}'",True))
    with urllib.request.urlopen(base['STATUS']+'/schema/mysql/tidb_ddl_job') as response:jobs=json.load(response)
    jobs.update(db_name='mysql',table_name='tidb_ddl_job')
    cp=api('GET','/main')['checkpoint_tso'];future=cp+(1<<40)
    operation=work.get('operation',dict(kind='rows'))
    body_cp,body_ts=cp,future
    if operation['kind']=='parallel':
        body_cp,body_ts=operation['commits'][0]-1,operation['commits'][-1]
    header=json.dumps(dict(feed=key('main'),revision=int(record['mod_revision']),checkpoint=body_cp,ts=body_ts,catalog=catalog,jobs=jobs,operation=operation)).encode()
    framed=struct.pack('>I',len(header))+header;node_port=int(work['target']['address'].rsplit(':',1)[1])
    for suffix,expected in [(struct.pack('>I',32)+b'partial','truncated dispatcher stream'),(b'\x00\x00\x00\x00trailing','trailing dispatcher')]:
        connection=http.client.HTTPConnection('127.0.0.1',node_port,timeout=10)
        connection.request('POST','/api/rust/dispatchers/apply',body=framed+suffix)
        response=connection.getresponse();value=json.loads(response.read());connection.close()
        assert response.status==503 and expected in value['error'],value
        assert api('GET','/main')['checkpoint_tso']<future
    caught();check('valid assignments with truncated row payloads or trailing terminal bytes are rejected before SQL and cannot publish their forged frontier')

    maintainer=api('GET','/main')['maintainer_addr'];coordinator=next(c for c,n in nodes.items() if n['is_owner'])
    remote=next(c for c,n in nodes.items() if c!=coordinator and n['address']!=maintainer)
    move(ids['a'],remote,port+1);assert placement()[ids['a']]==remote
    assert api('GET','/main')['maintainer_addr']==maintainer
    blocker=hold('a');sql(f'UPDATE {db}.a SET n=n+7 WHERE id=1')
    state=[]
    def moved_running():
        value=current_session(nodes[remote]['port'])
        if value:state[:]=[value]
        return bool(value)
    wait(moved_running,'moved table executes at requested capture');receipt['moved_socket']=socket_proof(procs[nodes[remote]['port']],state[0]);release(blocker);caught()
    check('native move_table persists the requested table placement and moves actual SQL execution while the feed maintainer stays in place')

    # Move while the previous route has a real uncommitted server transaction.
    blocker=hold('a');sql(f'UPDATE {db}.a SET n=n+11 WHERE id=1');wait(lambda:current_session(nodes[remote]['port']),'SQL in flight during table move');old=current_session(nodes[remote]['port'])
    other=next(c for c in nodes if c!=remote);move(ids['a'],other)
    assert sql(f"SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={old['session_id']}",True)=='0'
    assert placement()[ids['a']]==other
    release(blocker);caught()
    request('POST',f'/api/v2/changefeeds/main/move_table?tableID={ids["a"]}&targetNodeID={remote}&wait=false')
    barrier_key=f'/tidb/ticdc-rs/{cdc_cluster}/maintainers/'+hashlib.sha256((key('main')+'/dispatcher/barrier').encode()).hexdigest()
    def drained_async():
        values=etcd_request('range',dict(key=encoded(barrier_key))).get('kvs',[])
        return bool(values) and base64.b64decode(values[0]['value'])==b'false'
    wait(drained_async,'durable asynchronous move finishes through controller maintenance',attempts=400)
    assert placement()[ids['a']]==remote
    sql(f'UPDATE {db}.a SET n=n+1 WHERE id=1');caught()
    check('a move drains blocked old SQL before acknowledgement; wait=false leaves a durable barrier that maintenance completes before later writes')

    blocker=hold('a');before=api('GET','/main')['checkpoint_tso']
    sql(f'BEGIN;UPDATE {db}.a SET n=n+1 WHERE id=1;UPDATE {db}.b SET n=n+1 WHERE id=1;INSERT INTO {db}.keyless VALUES(2,20),(2,20);COMMIT')
    # Primary is the smallest table ID in this transaction, so a owns the group.
    wait(lambda:current_session(nodes[remote]['port']),'cross-table transaction is in the remote SQL applier')
    assert sql(f'SELECT COUNT(*) FROM {db}.keyless WHERE id=2',True)=='0'
    assert sql(f'SELECT n FROM {db}.b WHERE id=1')!=sql(f'SELECT n FROM {db}.b WHERE id=1',True)
    release(blocker);caught();assert sql(f'SELECT COUNT(*) FROM {db}.keyless WHERE id=2',True)=='2'
    check('a blocked remote transaction exposes neither its other table writes nor its duplicate keyless inserts before one atomic commit and checkpoint')

    blocker=hold('a');sql(f'UPDATE {db}.a SET n=n+3 WHERE id=1');wait(lambda:current_session(nodes[remote]['port']),'old dispatcher SQL blocked')
    old=current_session(nodes[remote]['port']);proc=procs[nodes[remote]['port']];proc.send_signal(signal.SIGSTOP);suspended.add(proc)
    wait(lambda:remote not in captures(),'dispatcher capture lease expires',attempts=500)
    wait(lambda:sql(f"SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={old['session_id']}",True)=='0','replacement drains old SQL before its row blocker is released',attempts=500)
    release(blocker);caught();proc.send_signal(signal.SIGCONT);suspended.remove(proc);wait(lambda:proc.poll() is not None,'old dispatcher exits fenced');assert proc.returncode!=0
    check('a suspended SQL dispatcher is replaced after lease expiry; a higher slot epoch drains its blocked server transaction before releasing the row lock')

    target=placement()[ids['a']];at=captures()[target]['port'];blocker=hold('a');sql(f'UPDATE {db}.a SET n=n+4 WHERE id=1');wait(lambda:current_session(at),'SQL in flight before pause');old=current_session(at)
    api('POST','/main/pause');paused=api('GET','/main')['checkpoint_tso'];assert api('GET','/main')['state']=='stopped'
    assert sql(f"SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={old['session_id']}",True)=='0'
    release(blocker);api('POST','/main/resume');caught();assert api('GET','/main')['rows_copied']==snapshot
    check('pause drains an in-flight remote SQL transaction before acknowledgement; resume replays from the retained checkpoint without another snapshot')

    sql(f'ALTER TABLE {db}.a ADD extra INT DEFAULT 5;UPDATE {db}.a SET extra=9 WHERE id=1;TRUNCATE TABLE {db}.b;INSERT INTO {db}.b VALUES(3,30)');caught()
    current=api('GET','/main');assert next(t['table_id'] for t in current['tables'] if t['table']==db+'.b')!=ids['b']
    assert ids['b'] not in placement()
    check('ADD COLUMN and TRUNCATE retain the maintainer DDL barrier; dispatchers validate the committed catalog and use the replacement physical table ID')

    first.kill();first.wait(timeout=10);new_port=next(at for at,p in procs.items() if p.poll() is None)
    wait(lambda:request('GET','/api/v2/status',new_port)['is_owner'],'coordinator takeover',attempts=500);caught(new_port)
    sql(f'UPDATE {db}.a SET n=n+1 WHERE id=1');caught(new_port)
    api('DELETE','/main',at=new_port);assert not api('GET',at=new_port)['items'];assert sql(f'SELECT COUNT(*) FROM {db}.a',True)=='1'
    check('coordinator takeover restores dispatching above old SQL slot epochs; removal drains it and retains user rows')
    restarted=spawn(run/'state',port)
    assert request('GET','/api/v2/status',port)['is_owner'] is False
    assert active(port)==[]
    cache_inventory={}
    for directory in [run/'state',run/'second',run/'third']:
        files=list((directory/'dispatchers').glob('**/*'))
        assert not any(p.name.startswith('session-') for p in files),files
        # One reusable namespace per writer plus the ordered DDL slot.
        assert sum(p.is_file() for p in files)<=(16 if is_mysql else 64)+1,(directory,files)
        cache_inventory[str(directory)]=[str(p.relative_to(directory)) for p in files]
    receipt['cache_inventory']=cache_inventory
    check('completed requests reuse one bounded sorter namespace; a restarted capture removes crash caches before accepting dispatcher work')
    receipt['completed']=True
finally:
    for proc in suspended:
        if proc.poll() is None:proc.send_signal(signal.SIGCONT)
    cleanup()
    receipt.update(binary_sha256=binary_hash,binary_unchanged=hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest()==binary_hash,owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)
