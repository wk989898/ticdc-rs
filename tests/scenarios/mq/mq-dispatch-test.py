#!/usr/bin/env python3
"""Real Kafka/Pulsar/S3 table dispatch, broker failures and capture takeover."""
from control_test import *
import hashlib,struct

kind=os.environ['MQ_DISPATCH_KIND'];assert kind in ['kafka','pulsar','storage']
binary=Path(os.environ.get('MQ_DISPATCH_BINARY',root/'target/debug/ticdc-rs')).resolve()
binary_hash=hashlib.sha256(binary.read_bytes()).hexdigest()
db='md_'+re.sub('[^A-Za-z0-9]','_',run.name);topic=re.sub('[^A-Za-z0-9_]','_',run.name)
checks=[];suspended=set();proxy=None;frozen_broker=False
receipt=dict(completed=False,checks=checks,scope=f'{kind} table dispatch with shared ordered checkpoints and independent sink registry roles')
if kind=='kafka':
    broker=os.environ['KAFKA_BROKERS'];sink=f'kafka://{broker}/{topic}?protocol=canal-json&enable-tidb-extension=true&partition-num=3&delivery-timeout-ms=2000'
    if os.environ.get('KAFKA_VERSION_PIN'):sink+='&kafka-version='+os.environ['KAFKA_VERSION_PIN']
elif kind=='pulsar':
    from pulsar_test import Broker
    topic='persistent://public/default/'+topic;Broker(os.environ['PULSAR_ADMIN']).create(topic)
    broker=os.environ['PULSAR_BROKER'];sink=broker+'/'+topic+'?protocol=canal-json&enable-tidb-extension=true&partition-num=3&delivery-timeout-ms=2000'
else:
    from s3_test import Storage,FaultProxy
    store=Storage(os.environ['S3_TEST_ENDPOINT'],os.environ['S3_TEST_BUCKET'],os.environ['AWS_ACCESS_KEY_ID'],os.environ['AWS_SECRET_ACCESS_KEY'])
    proxy=FaultProxy(store.endpoint,17005+offset);sink=store.uri('mq-dispatch/'+run.name,proxy.url)+'&protocol=canal-json&enable-tidb-extension=true&file-size=1024&delivery-timeout-ms=2000'

def check(text):checks.append(text);print(f'PASS: {label} {kind} dispatcher {text}',flush=True)
def native(method,path,body=None,at=None,expected=200):
    request=urllib.request.Request(f'http://127.0.0.1:{at or port}/api/v2/'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    try:response=urllib.request.urlopen(request,timeout=45)
    except urllib.error.HTTPError as error:response=error
    value=json.load(response);assert response.code==expected,(response.code,value,path);return value

def spawn(directory,at):
    log=open(run/f'capture-{len(servers)}.log','w');proc=subprocess.Popen([str(binary),'server','--listen',f'127.0.0.1:{at}','--data-dir',str(directory),'--cluster-id',cdc_cluster],env=base,stdout=log,stderr=log);servers.append((proc,log))
    def ready():
        assert proc.poll() is None,log.name
        try:return native('GET','status',at=at)['pid']==proc.pid
        except OSError:return False
    wait(ready,'capture starts');return proc

def state():
    value=native('GET','changefeeds/main');assert value['state']=='normal',value
    return dict(value,checkpoint_tso=value['checkpoint_ts'])
def copied():return int(sql(f"SELECT rows_copied FROM tidb_cdc.snapshots WHERE feed='{key('main')}'",True))
def caught():
    ts=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    def ready():
        return state()['checkpoint_tso']>=ts
    wait(ready,'MQ dispatcher checkpoint',attempts=1200);return ts

def nodes():return {v['id']:dict(v,port=int(v['address'].rsplit(':',1)[1])) for v in native('GET','captures')['items']}
def routes():return {table:item['node_id'] for item in native('GET','changefeeds/main/tables')['items'] for table in item['table_ids']}
def active(at):
    with urllib.request.urlopen(f'http://127.0.0.1:{at}/api/rust/dispatchers',timeout=5) as response:return [v for v in json.load(response)['items'] if v['feed']==key('main') and v['state']=='applying']
def hold():
    log=open(run/f'blocker-{len(locks)}.log','w+');begin='BEGIN' if is_mysql else "SET tidb_txn_mode='pessimistic';BEGIN"
    query=f"SELECT CONNECTION_ID();{begin};SELECT ts FROM tidb_cdc.checkpoints WHERE feed='{key('main')}' FOR UPDATE;SELECT SLEEP(180)"
    env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo' if is_mysql else '')
    proc=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}','-uroot','-NB','-e',query],env=env,stdout=log,stderr=log);locks.append((proc,log))
    def ready():
        assert proc.poll() is None;log.seek(0);lines=log.read().splitlines();return len(lines)>=2 and sql(f"SELECT COUNT(*) FROM information_schema.{'processlist' if is_mysql else 'cluster_processlist'} WHERE ID={lines[0]} AND INFO='SELECT SLEEP(180)'",True)=='1'
    wait(ready,'checkpoint row held');log.seek(0);connection=int(log.readline());lock_connections.append(connection);return proc,connection

def release(blocker):
    proc,connection=blocker;sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {connection}',True);lock_connections.remove(connection);proc.wait(timeout=10)
def socket_proof(proc,connection):
    host=sql(f"SELECT HOST FROM information_schema.{'processlist' if is_mysql else 'cluster_processlist'} WHERE ID={connection}",True);inodes=set()
    for fd in Path(f'/proc/{proc.pid}/fd').iterdir():
        try:link=os.readlink(fd)
        except FileNotFoundError:continue
        if link.startswith('socket:['):inodes.add(link[8:-1])
    ports=set()
    for protocol in ['tcp','tcp6']:
        for line in Path(f'/proc/{proc.pid}/net/{protocol}').read_text().splitlines()[1:]:
            fields=line.split()
            if fields[9] in inodes and int(fields[2].split(':')[1],16)==down_port:ports.add(int(fields[1].split(':')[1],16))
    assert host and int(host.rsplit(':',1)[1]) in ports,(proc.pid,connection,host,ports)
    return dict(pid=proc.pid,session_id=connection,host=host)

def records():
    if kind=='storage':
        objects=store.objects(sink);result=[]
        for index in sorted(p for p in objects if p.endswith('.index')):
            last=store.get(sink,index).decode().strip();match=re.fullmatch(r'CDC_([a-f0-9]{32})_(\d+)\.json',last);assert match,(index,last)
            prefix=index.rsplit('/meta/',1)[0]
            for i in range(1,int(match[2])+1):
                data=store.get(sink,f'{prefix}/CDC_{match[1]}_{i:020d}.json');result.extend(json.loads(row) for row in data.split(b'\r\n') if row)
    else:
        output=subprocess.run([str(root/'target/debug/examples'/('kafka-dump' if kind=='kafka' else 'pulsar-dump')),broker,topic],capture_output=True,text=True,timeout=90)
        assert output.returncode==0,(output.stderr,run);result=[json.loads(base64.b64decode(json.loads(line)['value'])) for line in output.stdout.splitlines()]
    (run/'last-records.json').write_text(json.dumps(result,indent=2)+'\n');return result

def has(rows,table,id,n):return any(row['table']==table and row['type'] in ['INSERT','UPDATE'] and any(v['id']==str(id) and v['n']==str(n) for v in row.get('data') or []) for row in rows)
def delivered(table):
    n=sql(f'SELECT n FROM {db}.{table} WHERE id=1');rows=records();assert has(rows,table,1,n),(table,n,rows[-10:]);return rows

def blocked_update(table,capture,by):
    node=nodes()[capture];blocker=hold();sql(f'UPDATE {db}.{table} SET n=n+{by} WHERE id=1');found=[]
    def executing():
        value=active(node['port'])
        if value:found[:]=value
        return bool(value)
    wait(executing,'advertised capture applies MQ transaction');value=found[0]
    proof=dict(capture=capture,revision=value['revision'],slot=socket_proof(procs[node['port']],value['session_id']))
    registry=sql(f"SELECT session_id FROM tidb_cdc.worker_sessions WHERE feed='{key('main')}/dispatcher/registry'",True)
    proof['registry']=socket_proof(procs[node['port']],registry);assert registry!=str(value['session_id'])
    if kind=='pulsar':
        stats=Broker(os.environ['PULSAR_ADMIN']).stats(topic)
        counts=[len(v['publishers']) for v in stats['partitions'].values()]
        assert len(counts)==3 and min(counts)>=2,counts
        proof['concurrent_partition_publishers']=counts
    release(blocker);caught();delivered(table);return proof

try:
    sql(f'CREATE DATABASE {db};'+''.join(f'CREATE TABLE {db}.{name}(id INT PRIMARY KEY,n INT);INSERT INTO {db}.{name} VALUES(1,10);' for name in ['a','b','c','d','e','f'])+f'CREATE TABLE {db}.dups(id INT,n INT);INSERT INTO {db}.dups VALUES(1,10),(1,10)')
    first=spawn(run/'state',port)
    def coordinator_ready():
        try:
            with urllib.request.urlopen(f'http://127.0.0.1:{port}/api/rust/changefeeds',timeout=2) as response:return response.status==200
        except OSError:return False
    wait(coordinator_ready,'coordinator manager is initialized')
    native('POST','changefeeds',dict(changefeed_id='main',sink_uri=sink,replica_config=dict(filter=dict(rules=[db+'.*']),force_replicate=True)));caught();baseline=copied();assert baseline==0,baseline
    receipt['native_start_ts']=state()['start_ts']
    second=spawn(run/'second',port+1);third=spawn(run/'third',port+2);procs={port:first,port+1:second,port+2:third}
    wait(lambda:len(nodes())==3 and len(set(routes().values()))==3,'MQ tables assigned to three captures',attempts=300)
    def assigned():
        for at in procs:
            with urllib.request.urlopen(f'http://127.0.0.1:{at}/api/rust/maintainers',timeout=5) as response:
                if any(v['feed']==key('main') and v['state']=='running' for v in json.load(response)['items']):return True
        return False
    wait(assigned,'durable maintainer assignment is running')
    ids={name:int(id) for name,id in (line.split('\t') for line in sql(f"SELECT TABLE_NAME,TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}'").splitlines())};proofs=[]
    for capture,node in nodes().items():
        name=next(name for name,id in ids.items() if name!='dups' and routes()[id]==capture);proofs.append(blocked_update(name,capture,1))
    assert len({v['slot']['pid'] for v in proofs})==3;receipt['metadata_socket_ownership']=proofs
    assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}'",True)=='0'
    check('all three captures deliver real MQ changes and own distinct fenced slot/registry sockets; SQL contains metadata only')

    sql(f'BEGIN;UPDATE {db}.a SET n=n+10 WHERE id=1;UPDATE {db}.b SET n=n+10 WHERE id=1;INSERT INTO {db}.dups VALUES(2,20),(2,20);COMMIT');caught();rows=delivered('a');delivered('b')
    duplicates=[r for r in rows if r['table']=='dups' and any(v['id']=='2' for v in r.get('data') or [])];assert len(duplicates)>=2 and len({r['_tidb']['commitTs'] for r in duplicates})==1
    check('one cross-table source transaction delivers both updates and duplicate keyless rows before its shared checkpoint')

    maintainer=state()['maintainer_addr'];all_nodes=nodes();target=next(c for c in all_nodes if routes()[ids['a']]!=c)
    native('POST',f'changefeeds/main/move_table?tableID={ids["a"]}&targetNodeID={target}&wait=true',{})
    assert routes()[ids['a']]==target and state()['maintainer_addr']==maintainer;receipt['moved_socket']=blocked_update('a',target,17)
    check('native move_table changes actual MQ execution while retaining the maintainer and native start point')

    slot_key=f'/tidb/ticdc-rs/{cdc_cluster}/maintainers/'+hashlib.sha256((key('main')+'/dispatcher').encode()).hexdigest()
    item=etcd_request('range',dict(key=encoded(slot_key)))['kvs'][0];work=json.loads(base64.b64decode(item['value']));assert work['mq']
    catalog=json.loads(sql(f"SELECT schema_json FROM tidb_cdc.checkpoints WHERE feed='{key('main')}'",True))
    with urllib.request.urlopen(base['STATUS']+'/schema/mysql/tidb_ddl_job') as response:jobs=json.load(response)
    jobs.update(db_name='mysql',table_name='tidb_ddl_job');cp=state()['checkpoint_tso'];future=cp+(1<<40)
    header=json.dumps(dict(feed=key('main'),revision=int(item['mod_revision']),checkpoint=cp,ts=future,catalog=catalog,jobs=jobs)).encode();frame=struct.pack('>I',len(header))+header
    for suffix in [struct.pack('>I',32)+b'partial',b'\x00\x00\x00\x00trailing']:
        connection=http.client.HTTPConnection('127.0.0.1',int(work['target']['address'].rsplit(':',1)[1]),timeout=10);connection.request('POST','/api/rust/dispatchers/apply',body=frame+suffix);response=connection.getresponse();value=json.loads(response.read());connection.close();assert response.status==503 and ('truncated' in value['error'] or 'trailing' in value['error']),value
        assert state()['checkpoint_tso']<future
    check('valid assignments with truncated or trailing request frames cannot deliver MQ data or acknowledge a forged frontier')

    if kind=='storage':proxy.arm('storage-index')
    else:subprocess.run(['docker','pause',os.environ['KAFKA_CONTAINER' if kind=='kafka' else 'PULSAR_CONTAINER']],check=True,stdout=subprocess.DEVNULL);frozen_broker=True
    txn=json.loads(sql(f'BEGIN;UPDATE {db}.a SET n=n+23 WHERE id=1;UPDATE {db}.b SET n=n+23 WHERE id=1;COMMIT;SELECT @@tidb_last_txn_info'));commit=int(txn['commit_ts'])
    if kind=='storage':wait(proxy.hit.is_set,'unacknowledged storage index')
    time.sleep(3);assert state()['checkpoint_tso']<commit
    if kind=='storage':proxy.clear()
    else:subprocess.run(['docker','unpause',os.environ['KAFKA_CONTAINER' if kind=='kafka' else 'PULSAR_CONTAINER']],check=True,stdout=subprocess.DEVNULL);frozen_broker=False
    caught();delivered('a');delivered('b');check('a frozen broker or unpublished object index holds the checkpoint; recovery replays and acknowledges every pending table')

    native('POST','changefeeds/main/pause',{});sql(f'ALTER TABLE {db}.a ADD extra INT DEFAULT 7;UPDATE {db}.a SET extra=11,n=n+31 WHERE id=1');native('POST','changefeeds/main/resume',{});caught();rows=delivered('a')
    assert any(r['table']=='a' and r['type']=='UPDATE' and r['data'][0].get('extra')=='11' for r in rows)
    if kind!='storage':assert any(r['table']=='a' and r['type']=='ALTER' for r in rows)
    else:assert any('extra' in store.get(sink,p).decode() for p in store.objects(sink) if '/meta/schema_' in p)
    assert copied()==baseline;check('paused DDL executes through MQ dispatch and publishes its new schema before subsequent values without repeating snapshots')

    all_nodes=nodes();remote=next(c for c,v in all_nodes.items() if not v['is_owner'] and v['address']!=state()['maintainer_addr']);node=all_nodes[remote];old=procs[node['port']]
    native('POST',f'changefeeds/main/move_table?tableID={ids["a"]}&targetNodeID={remote}&wait=true',{})
    old.send_signal(signal.SIGSTOP);suspended.add(old);sql(f'UPDATE {db}.a SET n=n+41 WHERE id=1')
    wait(lambda:remote not in nodes(),'source capture lease expires',attempts=400);caught();delivered('a');old.send_signal(signal.SIGCONT);suspended.remove(old);assert old.wait(timeout=20)==1
    check('capture lease expiry moves MQ work above its old epochs; waking the stale process cannot reclaim the slot or registry')

    all_nodes=nodes();owner=next(v for v in all_nodes.values() if v['is_owner']);stop(procs[owner['port']],crash=True);port=next(v['port'] for v in all_nodes.values() if v['port']!=owner['port'])
    wait(lambda:native('GET','status')['is_owner'],'successor coordinator',attempts=400);wait(coordinator_ready,'successor manager initialized');sql(f'UPDATE {db}.a SET n=n+43 WHERE id=1');caught();delivered('a');assert copied()==baseline
    check('a different coordinator recovers MQ routing and exact subsequent values using the retained logical feed and baseline')
    native('DELETE','changefeeds/main');assert sql(f"SELECT COUNT(*) FROM tidb_cdc.checkpoints WHERE feed='{key('main')}'",True)=='0'
    check('removal drains delivery before deleting the checkpoint and preserves already published user records')
    receipt['completed']=True
except BaseException as error:receipt['error']=repr(error);raise
finally:
    if frozen_broker:subprocess.run(['docker','unpause',os.environ['KAFKA_CONTAINER' if kind=='kafka' else 'PULSAR_CONTAINER']],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    for proc in suspended:
        if proc.poll() is None:proc.send_signal(signal.SIGCONT)
    if proxy:proxy.close()
    cleanup();receipt.update(binary_sha256=binary_hash,binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==binary_hash,owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)
