#!/usr/bin/env python3
"""Distributed TiKV subscriptions with one existing catalog commit boundary.

Source work is remote. DDL, sink execution and public checkpoints remain on the
coordinator; this does not certify remote sink dispatchers or move_table.
"""
import hashlib
from control_test import *
import control_test as c

checks,suspended=[],set()
receipt=dict(completed=False,checks=checks,scope='distributed TiKV event service; coordinator catalog SQL sink')
binary=Path(os.environ.get('EVENT_SERVICE_BINARY',root/'target/debug/ticdc-rs')).resolve()
binary_hash=hashlib.sha256(binary.read_bytes()).hexdigest()
db='events_'+re.sub('[^A-Za-z0-9]','_',run.name)


def check(text):
    checks.append(text);print('PASS:',label,'event service',text,flush=True)


def launch(*args,**kwargs):
    return c.launch(*args,binary=binary,**kwargs)


def request(method,path,at,body=None):
    req=urllib.request.Request(f'http://127.0.0.1:{at}'+path,method=method,
        data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    try:response=urllib.request.urlopen(req,timeout=15)
    except urllib.error.HTTPError as error:response=error
    return response.code,json.load(response)


def status(at):
    try:return request('GET','/api/v2/status',at)[1]
    except OSError:return {}


def spawn(directory,at,env=base):
    log=open(run/f'server-{len(servers)}.log','w')
    proc=subprocess.Popen([str(binary),'server','--listen',f'127.0.0.1:{at}',
        '--data-dir',str(directory),'--cluster-id',cdc_cluster],env=env,stdout=log,stderr=log)
    servers.append((proc,log))
    def ready():
        assert proc.poll() is None,log.name
        return status(at).get('pid')==proc.pid
    wait(ready,'capture status');return proc


def sessions(at):
    code,value=request('GET','/api/rust/source/subscriptions',at)
    assert code==200,value
    return value


def caught(at,columns='id,n'):
    point=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        value=api('GET','/main',at=at)
        assert value['state']=='normal',value
        return value['snapshot_done'] and value['checkpoint_tso']>=point
    wait(ready,'distributed catalog checkpoint',attempts=1200)
    for table in ['a','b','c','d','e','f']:
        query=f'SELECT {columns} FROM {db}.{table} ORDER BY id'
        assert sql(query)==sql(query,True),(table,sql(query),sql(query,True),run)
    query=f'SELECT n,COUNT(*) FROM {db}.keyless GROUP BY n ORDER BY n'
    assert sql(query)==sql(query,True),(sql(query),sql(query,True),run)


def transaction(value):
    sql('BEGIN;'+''.join(f'INSERT INTO {db}.{name}(id,n) VALUES({value},{value})'+';' for name in ['a','b','c','d','e','f'])+
        f'INSERT INTO {db}.keyless VALUES({value}),({value});COMMIT;')


previous_distribution={}

def distributed(addresses):
    values=[sessions(at) for at in addresses]
    groups=[v for v in values if any(s['feed'].endswith(':main') for s in v['items'])]
    if len(groups)!=len(addresses):return False
    table_sets=[set(t for s in v['items'] for t in s['table_ids']) for v in values]
    disjoint=all(not (left&right) for i,left in enumerate(table_sets) for right in table_sets[i+1:])
    identity=tuple((v['capture_id'],tuple(sorted(s['id'] for s in v['items'])))for v in values)
    key=tuple(addresses)
    if not disjoint:
        previous_distribution.pop(key,None)
        if len(receipt.setdefault('transient_distribution_overlap',[]))<64:
            receipt['transient_distribution_overlap'].append(dict(at=time.time(),subscriptions=values))
        return False
    # Replacement streams can initialize before old HTTP bodies finish closing.
    # Require the complete disjoint set to remain unchanged over multiple polls.
    previous=previous_distribution.get(key)
    if previous is None or previous[0]!=identity:
        previous_distribution[key]=(identity,time.monotonic())
        return False
    if time.monotonic()-previous[1]<.5:return False
    if receipt.get('initial_distribution'):
        expected={t for value in receipt['initial_distribution']for stream in value['items']for t in stream['table_ids']}
        if set().union(*table_sets)!=expected:return False
    assert disjoint,values
    receipt.setdefault('stable_distribution_proofs',{})[','.join(map(str,addresses))]=dict(seconds=time.monotonic()-previous[1],subscriptions=values)
    return values


try:
    sql(f'CREATE DATABASE {db};'+''.join(f'CREATE TABLE {db}.{name}(id INT PRIMARY KEY,n INT);INSERT INTO {db}.{name} VALUES(1,10);' for name in ['a','b','c','d','e','f'])+
        f'CREATE TABLE {db}.keyless(n INT);INSERT INTO {db}.keyless VALUES(10),(10)')
    first=launch()
    api('POST',body=dict(changefeed_id='main',filter=dict(rules=[db+'.*']),replica_config=dict(force_replicate=True)),expected=201)
    caught(port)
    before=api('GET','/main')['rows_copied']
    assert sessions(port)['total']==0
    second=spawn(run/'second',port+1)
    third=spawn(run/'third',port+2)
    distribution=[]
    def ready_distribution():
        value=distributed([port,port+1,port+2])
        if value:distribution[:]=value
        return bool(value)
    wait(ready_distribution,'join redistributes live table subscriptions',attempts=400)
    receipt['initial_distribution']=distribution[:]
    assert not status(port+1)['is_owner'] and not status(port+2)['is_owner']
    check('joining captures replaces a live local source pipeline with disjoint table subscriptions on all three real processes')

    transaction(2)
    caught(port+1)
    def received():return all(any(s['rows']>0 for s in sessions(at)['items']) for at in [port,port+1,port+2])
    wait(received,'source rows actually received on every capture')
    assert api('GET','/main')['rows_copied']==before
    receipt['active_distribution']=[sessions(at) for at in [port,port+1,port+2]]
    check('every remote process receives real TiKV row events; one cross-table transaction and duplicate keyless rows commit exactly without repeating snapshots')

    # A source worker is paused while its capture registration is still live.
    # Other streams must not advance the catalog past its missing half.
    second.send_signal(signal.SIGSTOP);suspended.add(second)
    transaction(3)
    barrier=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    time.sleep(2)
    assert api('GET','/main')['checkpoint_tso']<barrier
    for name in ['a','b','c','d','e','f']:
        assert sql(f'SELECT COUNT(*) FROM {db}.{name} WHERE id=3',True)=='0'
    check('a suspended source capture holds the global resolved frontier; healthy streams cannot commit a partial cross-table transaction')
    caught(port+2)
    wait(lambda:bool(distributed([port,port+2])),'expired source capture subscriptions migrate')
    second.send_signal(signal.SIGCONT);suspended.remove(second)
    assert second.wait(timeout=20)==1
    assert api('GET','/main')['rows_copied']==before
    check('source-capture lease expiry migrates its work from the durable sink checkpoint; waking the old process is fenced without duplicating keyless inserts')

    api('POST','/main/pause',at=port+2)
    paused=api('GET','/main')['checkpoint_tso']
    wait(lambda:all(sessions(at)['total']==0 for at in [port,port+2]),'pause closes remote subscriptions')
    transaction(4)
    assert api('GET','/main')['checkpoint_tso']==paused
    api('POST','/main/resume',at=port+2)
    caught(port+2)
    check('pause drains both remote subscriptions and preserves its checkpoint; resume rereads the paused interval once')

    # DDL restarts subscriptions with the new physical/schema catalog while
    # preserving pending rows, old values and their single commit boundary.
    sql(f'ALTER TABLE {db}.a ADD extra INT DEFAULT 7;UPDATE {db}.a SET extra=9 WHERE id=2;'
        f'RENAME TABLE {db}.f TO {db}.renamed;INSERT INTO {db}.renamed VALUES(5,50);RENAME TABLE {db}.renamed TO {db}.f')
    caught(port+2)
    assert sql(f'SELECT id,n,extra FROM {db}.a ORDER BY id')==sql(f'SELECT id,n,extra FROM {db}.a ORDER BY id',True)
    check('ADD COLUMN, old-schema DML and RENAME preserve distributed data across the catalog barrier')

    # Source RPCs belong to the active coordinator epoch and target capture.
    live=sessions(port+2)
    epoch=next(s['epoch'] for s in live['items'] if s['feed'].endswith(':main'))
    owner_id=next(s['coordinator'] for s in live['items'] if s['feed'].endswith(':main'))
    template=dict(source=int(status(port+2)['source_cluster_id']),coordinator=owner_id,epoch=epoch,
        capture=live['capture_id'],feed=key('main'),checkpoint=paused,old_values=True,tables=[],
        sorter=dict(memory_quota_bytes=1<<20,disk_quota_bytes=1<<24))
    for field,value in [('epoch',epoch+1),('capture','foreign-capture'),('source',template['source']+1)]:
        code,result=request('POST','/api/rust/source/stream',port+2,{**template,field:value})
        assert code==503,(code,result)
    assert sessions(port+2)['total']==live['total']
    check('stale coordinator epochs, foreign capture IDs and source-cluster mismatches are rejected before allocating a source subscription')

    old_cache=run/'state/event-service'
    stale_sessions={p.name for p in old_cache.iterdir()}
    assert stale_sessions,old_cache
    stop(first,crash=True)
    def promoted():
        assert third.poll() is None,run
        return status(port+2).get('is_owner') is True
    wait(promoted,'automatic coordinator promotion',attempts=400)
    transaction(6)
    caught(port+2)
    wait(lambda:sessions(port+2)['total']==0,'last capture returns to local source pipeline')
    fourth=spawn(run/'state',port+3)
    assert not any((old_cache/name).exists() for name in stale_sessions)
    wait(lambda:bool(distributed([port+2,port+3])),'new capture redistributes recovered source pipeline')
    transaction(7)
    caught(port+3)
    assert api('GET','/main',at=port+3)['rows_copied']==before
    check('coordinator failover restores local delivery; restarting its old directory clears crash caches and redistributes the same feed without a new snapshot')
    api('DELETE','/main',at=port+3)
    wait(lambda:all(sessions(at)['total']==0 for at in [port+2,port+3]),'removal closes all source RPCs')
    stop(third);stop(fourth)
    check('removal closes every capture-local source session and retains the replicated user rows')

    # A remote sorter quota error must retain its Fatal type over the wire;
    # a generic truncated-stream retry would otherwise hide the real failure.
    for index in range(3):sql(f'CREATE TABLE {db}.blob{index}(id INT PRIMARY KEY,payload MEDIUMBLOB)')
    fifth=launch(directory=run/'quota-owner',at=port+4)
    tiny=spawn(run/'quota-worker',port+5,dict(base,SORTER_DISK_QUOTA_BYTES=str(1<<20)))
    api('POST',body=dict(changefeed_id='quota',filter=dict(rules=[db+'.blob*'])),at=port+4,expected=201)
    wait(lambda:api('GET','/quota',at=port+4)['snapshot_done'],'empty quota snapshot')
    wait(lambda:any(s['feed'].endswith(':quota') for s in sessions(port+5)['items']),'small remote sorter subscription')
    sql('BEGIN;'+''.join(f"INSERT INTO {db}.blob{i} VALUES(1,REPEAT('x',1200000));" for i in range(3))+'COMMIT;')
    transaction_tso=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    wait(lambda:api('GET','/quota',at=port+4)['state']=='failed','remote quota failure reaches coordinator',attempts=600)
    failed=api('GET','/quota',at=port+4)
    assert 'quota' in failed['error'].lower(),failed
    assert failed['checkpoint_tso']<transaction_tso
    for index in range(3):assert sql(f'SELECT COUNT(*) FROM {db}.blob{index}',True)=='0'
    receipt['remote_quota_error']=failed
    check('a real remote sorter quota failure reaches the coordinator as Fatal without committing any part of the cross-table transaction')
    stop(tiny)
    api('POST','/quota/resume',at=port+4)
    barrier=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    wait(lambda:api('GET','/quota',at=port+4)['checkpoint_tso']>=barrier,'quota recovery from retained checkpoint',attempts=1200)
    for index in range(3):assert sql(f'SELECT id,LENGTH(payload) FROM {db}.blob{index}',True)=='1\t1200000'
    api('DELETE','/quota',at=port+4);stop(fifth)
    check('after the constrained source node leaves, resume replays the retained interval and delivers all three large rows exactly')
    receipt['completed']=True
except BaseException as error:
    receipt['error']=repr(error)
    raise
finally:
    for proc in suspended:
        if proc.poll() is None:proc.send_signal(signal.SIGCONT)
    cleanup()
    receipt.update(binary=dict(path=str(binary),sha256=binary_hash),binary_sha256=binary_hash,binary_unchanged=binary_hash==hashlib.sha256(binary.read_bytes()).hexdigest(),
        controller_exit_codes=[p.poll() for p,_ in servers],owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
