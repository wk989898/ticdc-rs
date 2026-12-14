#!/usr/bin/env python3
"""Real PD deletions delayed until after owner takeover or feed ID reuse.

The test proxy forwards the captured old RPC without reauthorizing it, even
after its original caller timed out. The production GC namespace must fence it.
"""
import hashlib
import sys
from control_test import *

checks,suspended=[],set()
executor=concurrent.futures.ThreadPoolExecutor(max_workers=2)
receipt=dict(completed=False,checks=checks)
binary=Path(os.environ.get('GC_TEST_BINARY',str(root/'target/debug/ticdc-rs')))
proxy_script=root/'tests/scenarios/support/etcd-visibility-relay.py'
proxy_binary=os.environ.get('GC_TEST_PROXY_BINARY')
proxy_command=[proxy_binary] if proxy_binary else [sys.executable,str(proxy_script)]
binary_hash=hashlib.sha256(binary.read_bytes()).hexdigest()
real_pd=base['PD'];proxy_port=18000+offset
base['PD']=f'http://127.0.0.1:{proxy_port}'
proxy=None;proxy_log=None
db='gc_'+re.sub('[^A-Za-z0-9]','_',run.name)

def check(text):
    checks.append(text);print('PASS:',label,'GC fencing',text,flush=True)

def admin(path,body=None):
    req=urllib.request.Request(base['PD']+'/test/'+path,
        data=None if body is None else json.dumps(body).encode(),
        headers={'Content-Type':'application/json'})
    with urllib.request.urlopen(req,timeout=15) as response:return json.load(response)

def services():
    with urllib.request.urlopen(real_pd+'/pd/api/v1/gc/safepoint',timeout=5) as response:
        return {p['service_id']:p for p in json.load(response)['service_gc_safe_points']}

def current(feed):
    prefix='ticdc-rs:'+key(feed)
    values=[v for k,v in services().items() if k==prefix or k.startswith(prefix+':owner:')]
    assert values,(prefix,services(),run)
    return max(values,key=lambda v: tuple(int(n,16) for n in v['service_id'].rsplit(':owner:',1)[1].split(':')[1:]) if ':owner:' in v['service_id'] else (0,0))

def ownership():
    prefix=f'/tidb/cdc/{cdc_cluster}/__cdc_meta__/owner'
    return etcd_request('range',dict(key=encoded(prefix),range_end=encoded(prefix[:-1]+chr(ord(prefix[-1])+1)))).get('kvs',[])

def spawn(directory,at):
    log=open(run/f'server-{len(servers)}.log','w')
    p=subprocess.Popen([str(binary),'server','--listen',f'127.0.0.1:{at}','--data-dir',str(directory),'--cluster-id',cdc_cluster],env=base,stdout=log,stderr=log)
    servers.append((p,log));return p

def ready(p,at):
    def health():
        assert p.poll() is None,(p.returncode,run)
        try:
            with urllib.request.urlopen(f'http://127.0.0.1:{at}/api/v2/health',timeout=2) as response:return json.load(response)=={}
        except (OSError,TimeoutError):return False
    wait(health,'controller health')

def caught(feed,table,at):
    point=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def progress():
        value=api('GET','/'+feed,at=at)
        assert value['state']=='normal',value
        return value['snapshot_done'] and value['checkpoint_tso']>=point
    wait(progress,'GC-protected delivery')
    query=f'SELECT id,n FROM {table} ORDER BY id'
    assert sql(query)==sql(query,True),run

def deleting(feed,at):
    try:
        return api('DELETE','/'+feed,at=at)
    except (OSError,AssertionError) as error:return dict(error=repr(error))

try:
    with __import__('socket').socket() as s:assert s.connect_ex(('127.0.0.1',proxy_port))!=0
    proxy_log=open(run/'proxy.log','w')
    proxy=subprocess.Popen([*proxy_command,'--listen',f'127.0.0.1:{proxy_port}','--upstream',real_pd],stdout=proxy_log,stderr=proxy_log)
    def proxy_ready():
        assert proxy.poll() is None,run
        try:return admin('status')['armed'] is False
        except OSError:return False
    wait(proxy_ready,'PD fault proxy readiness')
    first=spawn(run/'state',port);ready(first,port)
    table=db+'.t';same=db+'.same'
    sql(f'CREATE DATABASE {db}; CREATE TABLE {table}(id INT PRIMARY KEY,n INT); INSERT INTO {table} VALUES(1,10); '
        f'CREATE TABLE {same}(id INT PRIMARY KEY,n INT); INSERT INTO {same} VALUES(1,20)')
    api('POST',body=dict(changefeed_id='main',table=table),expected=201)
    caught('main',table,port)
    before=current('main');receipt['old_service']=before
    admin('arm',dict(match='ticdc-rs:'+key('main')))
    pending=executor.submit(deleting,'main',port)
    wait(lambda:len(admin('status')['pending'])==1,'accepted old GC deletion')
    captured=admin('status')['pending'][0]['service_id']
    assert captured==before['service_id'] and captured in services()
    first.send_signal(signal.SIGSTOP);suspended.add(first)
    wait(lambda:not ownership(),'old owner lease expires',attempts=250)
    second_dir=run/'second';second=spawn(second_dir,port+1);ready(second,port+1)
    wait(lambda:'main' not in json.loads((second_dir/'changefeeds.json').read_text())['feeds'],'successor completes removal')
    api('POST',body=dict(changefeed_id='main',table=table,snapshot=False),at=port+1,expected=201)
    caught('main',table,port+1)
    newer=current('main');receipt['successor_service']=newer
    check('the old deletion is accepted but unapplied while another owner removes and recreates the feed')
    forwarded=admin('flush',{})
    assert len(forwarded)==1 and forwarded[0]['forwarded'] and not forwarded[0].get('error'),forwarded
    assert newer['service_id'] in services(),('old GC deletion removed successor protection',captured,newer,services(),run)
    assert captured!=newer['service_id']
    old_scope=captured.rsplit(':owner:',1)[1].split(':')
    new_scope=newer['service_id'].rsplit(':owner:',1)[1].split(':')
    assert old_scope[0]==new_scope[0] and int(old_scope[1],16)<int(new_scope[1],16)
    first.send_signal(signal.SIGCONT);suspended.remove(first);assert first.wait(timeout=15)==1
    pending.result(timeout=15)
    sql(f'INSERT INTO {table} VALUES(2,11)');caught('main',table,port+1)
    check('forwarding the real old-owner TTL=0 RPC cannot remove the successor protection and delivery continues')

    api('POST',body=dict(changefeed_id='same',table=same),at=port+1,expected=201)
    caught('same',same,port+1)
    owner_before=ownership()[0]['value']
    old=current('same')
    admin('arm',dict(match='ticdc-rs:'+key('same')))
    pending=executor.submit(deleting,'same',port+1)
    wait(lambda:len(admin('status')['pending'])==1,'same-owner accepted deletion')
    # The original gRPC request times out. Maintenance retries the durable
    # removal while the proxy still retains that accepted request.
    pending.result(timeout=20)
    wait(lambda:'same' not in json.loads((second_dir/'changefeeds.json').read_text())['feeds'],'removal retry completes',attempts=300)
    assert ownership()[0]['value']==owner_before and second.poll() is None
    api('POST',body=dict(changefeed_id='same',table=same,snapshot=False),at=port+1,expected=201)
    caught('same',same,port+1)
    new=current('same');receipt['same_owner_old_service']=old;receipt['same_owner_new_service']=new
    forwarded=admin('flush',{})
    assert forwarded[0]['forwarded'] and new['service_id'] in services(),('old same-owner deletion removed reused feed protection',old,new,services(),run)
    assert old['service_id']!=new['service_id']
    old_scope=old['service_id'].rsplit(':owner:',1)[1].split(':')
    new_scope=new['service_id'].rsplit(':owner:',1)[1].split(':')
    assert old_scope[:2]==new_scope[:2] and int(old_scope[2],16)<int(new_scope[2],16)
    check('manifest revision also separates reused feed IDs within one owner after a canceled/timed-out request')
    sql(f'INSERT INTO {same} VALUES(2,21)');caught('same',same,port+1)
    api('DELETE','/same',at=port+1);api('DELETE','/main',at=port+1)
    prefixes=['ticdc-rs:'+key(f) for f in ['same','main']]
    assert not any(any(k==p or k.startswith(p+':owner:') for p in prefixes) for k in services()),services()
    stop(second)
    check('normal removal retires the feed protection without deleting user data')
    receipt['completed']=True
except BaseException as error:
    receipt['error']=repr(error);raise
finally:
    for p in suspended:
        if p.poll() is None:p.send_signal(signal.SIGCONT)
    if proxy is not None and proxy.poll() is None:
        try:admin('flush',{})
        except Exception:pass
    cleanup();executor.shutdown(wait=True)
    if proxy is not None and proxy.poll() is None:
        proxy.terminate();proxy.wait(timeout=10)
    if proxy_log:proxy_log.close()
    receipt.update(binary_sha256=binary_hash,binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==binary_hash,
        proxy_sha256=hashlib.sha256(Path(proxy_binary or proxy_script).read_bytes()).hexdigest(),
        controller_exit_codes=[p.poll() for p,_ in servers],owned_processes_stopped=all(p.poll() is not None for p,_ in servers) and (proxy is None or proxy.poll() is not None))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)
