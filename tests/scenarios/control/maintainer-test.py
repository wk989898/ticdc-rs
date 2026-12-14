#!/usr/bin/env python3
"""Place real catalog SQL engines across captures, then fence and recover them."""
import hashlib
from control_test import *

checks,suspended=[],set()
receipt=dict(completed=False,checks=checks,scope='distributed complete feed maintainers; one SQL target instance')
redo=os.environ.get('MAINTAINER_TEST_REDO')=='1'
if redo:
    from s3_test import Storage
    store=Storage(os.environ['S3_TEST_ENDPOINT'],os.environ['S3_TEST_BUCKET'],os.environ['AWS_ACCESS_KEY_ID'],os.environ['AWS_SECRET_ACCESS_KEY'])
    receipt['scope']='distributed S3 redo capture/applier maintainers; one SQL target instance'
binary_hash=hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest()
db='maint_'+re.sub('[^A-Za-z0-9]','_',run.name)
processlist='processlist' if is_mysql else 'cluster_processlist'


def check(text):checks.append(text);print('PASS:',label,'maintainer',text,flush=True)


def request(path,at):
    with urllib.request.urlopen(f'http://127.0.0.1:{at}'+path,timeout=10) as response:return json.load(response)


def spawn(directory,at):
    log=open(run/f'server-{len(servers)}.log','w')
    proc=subprocess.Popen([str(root/'target/debug/ticdc-rs'),'server','--listen',f'127.0.0.1:{at}',
        '--data-dir',str(directory),'--cluster-id',cdc_cluster],env=base,stdout=log,stderr=log)
    servers.append((proc,log))
    def ready():
        assert proc.poll() is None,log.name
        try:return request('/api/v2/status',at)['pid']==proc.pid
        except OSError:return False
    wait(ready,'capture startup');return proc


def tasks(at):return request('/api/rust/maintainers',at)['items']


def socket_ports(pid):
    sockets=set()
    for fd in Path(f'/proc/{pid}/fd').iterdir():
        try:link=os.readlink(fd)
        except FileNotFoundError:continue
        if link.startswith('socket:['):sockets.add(link[8:-1])
    ports=set()
    for protocol in ['tcp','tcp6']:
        for line in Path(f'/proc/{pid}/net/{protocol}').read_text().splitlines()[1:]:
            fields=line.split()
            if fields[9] in sockets and int(fields[2].split(':')[1],16)==down_port:
                ports.add(int(fields[1].split(':')[1],16))
    return ports


def session(feed):
    owner=key(feed)
    if redo:
        _,record=shared_record()
        generation=json.loads(base64.b64decode(record['value']))['feeds'][feed]['generation']
        owner+='/redo/'+generation
    row=sql(f"SELECT epoch,session_id FROM tidb_cdc.worker_sessions WHERE feed='{owner}'",True).split('\t')
    return dict(epoch=int(row[0]),id=int(row[1]))


def caught(at,count=6,extra=False):
    barrier=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    def ready():
        for index in range(count):
            value=api('GET',f'/f{index}',at=at)
            assert value['state']=='normal',value
            if not value['snapshot_done'] or value['checkpoint_tso']<barrier:return False
        return True
    wait(ready,'all maintainer checkpoints',attempts=1200)
    for index in range(count):
        for suffix in ['a','b']:
            columns='id,n,extra' if extra and index==0 and suffix=='a' else 'id,n'
            query=f'SELECT {columns} FROM {db}.t{index}_{suffix} ORDER BY id'
            assert sql(query)==sql(query,True),(query,run)


def distributed(addresses):
    values=[api('GET',f'/f{i}',at=port) for i in range(6)]
    counts=[sum(v['maintainer_addr']==f'127.0.0.1:{at}' for v in values) for at in addresses]
    return values if sum(counts)==6 and max(counts)-min(counts)<=1 and min(counts)>0 else None


try:
    sql(f'CREATE DATABASE {db};'+''.join(f'CREATE TABLE {db}.t{i}_{suffix}(id INT PRIMARY KEY,n INT);INSERT INTO {db}.t{i}_{suffix} VALUES(1,10);' for i in range(6) for suffix in ['a','b']))
    first=launch()
    for i in range(6):
        body=dict(changefeed_id=f'f{i}',filter=dict(rules=[db+f'.t{i}_*']))
        if redo:body['replica_config']=dict(consistent=dict(level='eventual',storage=store.uri('maintainers/'+run.name)))
        api('POST',body=body,expected=201)
    caught(port)
    copied={f'f{i}':api('GET',f'/f{i}')['rows_copied'] for i in range(6)}
    identity=json.loads((run/'state/changefeeds.json').read_text())['controller_id']
    second=spawn(run/'second',port+1);third=spawn(run/'third',port+2)
    distribution=[]
    def balanced():
        value=distributed([port,port+1,port+2])
        if value:distribution[:]=value
        return bool(value)
    wait(balanced,'six complete feed engines balance over three captures',attempts=1200)
    caught(port+2)
    receipt['distribution']=distribution[:]
    check('joining captures places six complete feed engines across three processes while preserving all original snapshot baselines')

    blocker=None
    if redo:
        # Redo appliers close idle SQL connections. Hold real target rows and
        # send DML so every recorded data session stays live during inspection.
        log=open(run/'socket-proof-lock.log','w+')
        begin='BEGIN' if is_mysql else "SET tidb_txn_mode='pessimistic';BEGIN"
        query='SELECT CONNECTION_ID();'+begin+';'+''.join(f'SELECT n FROM {db}.t{i}_a WHERE id=1 FOR UPDATE;' for i in range(6))+'SELECT SLEEP(180)'
        env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo' if is_mysql else '')
        blocker=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}',
            '-uroot','-NB','-e',query],env=env,stdout=log,stderr=log)
        locks.append((blocker,log))
        def locked():
            assert blocker.poll() is None,run
            log.seek(0);lines=log.read().splitlines()
            return len(lines)>=7 and sql(f"SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={lines[0]} AND INFO='SELECT SLEEP(180)'",True)=='1'
        wait(locked,'target rows held for socket ownership proof')
        log.seek(0);lock_id=int(log.readline());lock_connections.append(lock_id)
        sql('BEGIN;'+''.join(f'UPDATE {db}.t{i}_a SET n=n+1 WHERE id=1;' for i in range(6))+'COMMIT;')

    socket_proofs=[]
    for at,proc in [(port,first),(port+1,second),(port+2,third)]:
        assigned={t['feed'].rsplit(':',1)[1]:t for t in tasks(at) if t['state']=='running'}
        active=[v for v in distribution if v['maintainer_addr']==f'127.0.0.1:{at}']
        assert active,(at,run)
        for task in active:
            feed=task['id']
            def live_session():
                value=session(feed)
                return bool(sql(f"SELECT HOST FROM information_schema.{processlist} WHERE ID={value['id']}",True))
            wait(live_session,'live SQL data session for '+feed)
            state=session(feed)
            if feed in assigned:
                assert state['epoch']==assigned[feed]['revision'],(feed,state,task)
            else:assert at==port,(at,task)
            host=sql(f"SELECT HOST FROM information_schema.{processlist} WHERE ID={state['id']}",True)
            ports=socket_ports(proc.pid)
            assert int(host.rsplit(':',1)[1]) in ports,(proc.pid,host,ports,task)
            assert api('GET','/'+feed,at=port)['maintainer_addr']==f'127.0.0.1:{at}'
            socket_proofs.append(dict(capture_port=at,pid=proc.pid,feed=feed,session=state,host=host))
    receipt['sql_socket_ownership']=socket_proofs
    if blocker is not None:
        sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {lock_id}',True)
        lock_connections.remove(lock_id);blocker.wait(timeout=15)
        caught(port+2)
    check('each advertised maintainer owns the real target SQL data socket at its assignment revision, including both non-coordinator processes')

    sql('BEGIN;'+''.join(f'INSERT INTO {db}.t{i}_{s} VALUES(2,20);' for i in range(6) for s in ['a','b'])+'COMMIT;'+f'ALTER TABLE {db}.t0_a ADD extra INT DEFAULT 7;UPDATE {db}.t0_a SET extra=9 WHERE id=2')
    caught(port+1,extra=True)
    assert all(api('GET','/'+feed)['rows_copied']==count for feed,count in copied.items())
    check('remote maintainers execute subsequent multi-table DML and ADD COLUMN without redoing snapshots')

    # New feeds created after all captures join must run their bulk snapshots
    # on the assigned process, rather than only moving a finished snapshot.
    for index in range(3):
        sql(f'CREATE TABLE {db}.new{index}(id INT PRIMARY KEY,n INT);INSERT INTO {db}.new{index} VALUES'+','.join(f'({n},{n})' for n in range(512)))
    for index in range(3):
        body=dict(changefeed_id=f'new{index}',table=f'{db}.new{index}',snapshot_batch_size=8 if redo else 1)
        if redo:body['replica_config']=dict(consistent=dict(level='eventual',storage=store.uri('maintainers/'+run.name)))
        api('POST',body=body,expected=201)
    def remote_snapshot():
        for index in range(3):
            value=api('GET',f'/new{index}')
            if value['maintainer_addr']!=f'127.0.0.1:{port}' and 0<value['rows_copied']<512 and not value['snapshot_done']:
                receipt['remote_partial_snapshot']=value
                return True
        return False
    wait(remote_snapshot,'partial bulk snapshot on a non-coordinator capture')
    barrier=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    wait(lambda:all(api('GET',f'/new{i}')['snapshot_done'] and api('GET',f'/new{i}')['checkpoint_tso']>=barrier for i in range(3)),
        'remote bulk snapshots finish',attempts=1800)
    for index in range(3):
        query=f'SELECT id,n FROM {db}.new{index} ORDER BY id'
        assert sql(query)==sql(query,True),(index,run)
        api('DELETE',f'/new{index}')
    check('new assignments execute observable partial bulk snapshots on non-coordinator captures and deliver all 1536 baseline rows exactly')

    remote=next(t for t in tasks(port+1) if t['state']=='running')
    feed=remote['feed'].rsplit(':',1)[1];old=session(feed)
    second.send_signal(signal.SIGSTOP);suspended.add(second)
    sql('BEGIN;'+''.join(f'INSERT INTO {db}.t{i}_{s}(id,n) VALUES(3,30);' for i in range(6) for s in ['a','b'])+'COMMIT;')
    def migrated():
        current=session(feed)
        host=sql(f"SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={old['id']}",True)
        return current['epoch']>old['epoch'] and host=='0'
    wait(migrated,'assignment takeover kills suspended maintainer SQL connection',attempts=1200)
    caught(port+2,extra=True)
    replacement=session(feed)
    second.send_signal(signal.SIGCONT);suspended.remove(second)
    assert second.wait(timeout=20)==1
    assert session(feed)['epoch']>=replacement['epoch']
    check('a suspended maintainer is replaced with a higher assignment epoch and its old SQL session is drained; waking it cannot reclaim that feed')

    api('POST','/'+feed+'/pause',at=port+2)
    paused=api('GET','/'+feed,at=port+2)['checkpoint_tso']
    sql(f'INSERT INTO {db}.t{feed[1:]}_b VALUES(4,40)')
    time.sleep(.5)
    assert api('GET','/'+feed)['checkpoint_tso']==paused
    api('POST','/'+feed+'/resume',at=port+2)
    caught(port+2,extra=True)
    check('pause and resume through another capture drain the actual maintainer and retain its acknowledged checkpoint')

    stop(first,crash=True)
    def promoted():
        assert third.poll() is None,run
        try:return request('/api/v2/status',port+2)['is_owner']
        except OSError:return False
    wait(promoted,'coordinator takeover',attempts=600)
    caught(port+2,extra=True)
    assert json.loads((run/'third/changefeeds.json').read_text())['controller_id']==identity
    sql('BEGIN;'+''.join(f'INSERT INTO {db}.t{i}_{s}(id,n) VALUES(5,50);' for i in range(6) for s in ['a','b'])+'COMMIT;')
    caught(port+2,extra=True)
    check('coordinator takeover rebuilds assignments above prior SQL epochs and restores all feed identities, data and DDL')

    prior_revision=next(t['revision'] for t in tasks(port+2) if t['feed'].endswith(':f0') and t['state']=='running')
    for i in range(6):api('DELETE',f'/f{i}',at=port+2)
    wait(lambda:not any(t['state']=='running' for t in tasks(port+2)),'all remote engines removed')
    check('removal drains every engine and preserves user data')
    body=dict(changefeed_id='f0',filter=dict(rules=[db+'.t0_*']),snapshot=False)
    if redo:body['replica_config']=dict(consistent=dict(level='eventual',storage=store.uri('maintainers/'+run.name)))
    api('POST',body=body,at=port+2,expected=201)
    sql(f'INSERT INTO {db}.t0_b VALUES(6,60)')
    caught(port+2,count=1,extra=True)
    assert session('f0')['epoch']>prior_revision
    old=urllib.request.Request(f'http://127.0.0.1:{port+2}/api/rust/maintainers/stop',method='POST',
        data=json.dumps(dict(feed=key('f0'),revision=prior_revision)).encode(),headers={'Content-Type':'application/json'})
    try:
        urllib.request.urlopen(old,timeout=10)
        raise AssertionError('stale maintainer request was accepted')
    except urllib.error.HTTPError as error:assert error.code==503
    sql(f'INSERT INTO {db}.t0_b VALUES(7,70)')
    caught(port+2,count=1,extra=True)
    api('DELETE','/f0',at=port+2);stop(third)
    check('a reused feed ID gets a higher assignment epoch; an old stop request cannot stop the replacement engine')
    receipt['completed']=True
except BaseException as error:
    receipt['error']=repr(error);raise
finally:
    for proc in suspended:
        if proc.poll() is None:proc.send_signal(signal.SIGCONT)
    cleanup()
    receipt.update(binary_sha256=binary_hash,binary_unchanged=binary_hash==hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest(),
        controller_exit_codes=[p.poll() for p,_ in servers],owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
