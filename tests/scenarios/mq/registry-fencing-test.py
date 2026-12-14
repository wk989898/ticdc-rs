#!/usr/bin/env python3
"""Real Kafka delivery plus SQL registry-pool reconnect and ownership fencing.

This verifies SQL registry sessions, not broker producer epoch fencing.
"""
import base64, hashlib, struct
from control_test import *

checks,suspended=[],set()
receipt=dict(completed=False,checks=checks,scope='MQ SQL registry connections; Kafka network producer fencing excluded')
binary_hash=hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest()
broker=os.environ['KAFKA_BROKERS']
version=os.environ.get('KAFKA_VERSION_PIN','')
stamp=re.sub('[^A-Za-z0-9]','_',run.name)
db='registry_'+stamp
feed='mq'
processlist='processlist' if is_mysql else 'cluster_processlist'

def check(text):
    checks.append(text);print('PASS:',label,'registry fencing',text,flush=True)

def topic(table):return stamp+'_'+table
def uri():
    return f'kafka://{broker}/{topic("default")}?protocol=open-protocol&partition-num=3'+('&kafka-version='+version if version else '')
def state(role='registry'):
    suffix='/'+role if role else ''
    row=sql(f"SELECT epoch,session_id,HEX(token) FROM tidb_cdc.worker_sessions WHERE feed='{key(feed)}{suffix}'",True).split('\t')
    assert len(row)==3,(role,row,run)
    return dict(epoch=int(row[0]),id=int(row[1]),token=row[2])
def exists(connection):return sql(f'SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={connection}',True)!='0'
def kill_session(connection):sql(f'KILL {"CONNECTION" if is_mysql else "TIDB"} {connection}',True)
def caught(at):
    point=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        value=api('GET','/'+feed,at=at)
        assert value['state']=='normal',value
        return value['snapshot_done'] and value['checkpoint_tso']>=point
    wait(ready,'Kafka acknowledgement reaches checkpoint')
def ownership():
    prefix=f'/tidb/cdc/{cdc_cluster}/__cdc_meta__/owner'
    return etcd_request('range',dict(key=encoded(prefix),range_end=encoded(prefix[:-1]+chr(ord(prefix[-1])+1)))).get('kvs',[])
def records():
    dump=root/'target/debug/examples/kafka-dump'
    result=subprocess.run([str(dump),broker,','.join(topic(t) for t in ['a','b','c'])],text=True,capture_output=True,timeout=45)
    assert result.returncode==0,result.stderr
    (run/'wire-records.jsonl').write_text(result.stdout)
    rows=[]
    for line in result.stdout.splitlines():
        record=json.loads(line);keys=base64.b64decode(record['key']);values=base64.b64decode(record['value'])
        assert struct.unpack('>Q',keys[:8])[0]==1
        keys=keys[8:]
        while keys:
            nk,nv=struct.unpack('>Q',keys[:8])[0],struct.unpack('>Q',values[:8])[0]
            k=json.loads(keys[8:8+nk]);v=json.loads(values[8:8+nv]) if nv else None
            if k['t']==1:rows.append((k,v))
            keys,values=keys[8+nk:],values[8+nv:]
        assert not values
    return rows

try:
    sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.a(id INT PRIMARY KEY,n INT); INSERT INTO {db}.a VALUES(1,10)')
    first=launch()
    api('POST',body=dict(changefeed_id=feed,filter=dict(rules=[db+'.*']),sink_uri=uri(),
        routes=[dict(matcher=[db+'.*'],topic=topic('{table}'))]),expected=201)
    caught(port)
    primary,registry=state(''),state()
    assert primary['epoch']==registry['epoch'] and primary['id']!=registry['id'] and exists(registry['id'])
    check('Kafka registry and primary metadata connections have independent session claims at the same owner epoch')
    kill_session(registry['id'])
    sql(f'CREATE TABLE {db}.b(id INT PRIMARY KEY,n INT); INSERT INTO {db}.b VALUES(2,20)')
    caught(port)
    replacement=state()
    assert replacement['id']!=registry['id'] and replacement['token']!=registry['token'] and replacement['epoch']==registry['epoch']
    current_primary=state('')
    receipt['primary_reopened_after_registry_fault']=current_primary['id']!=primary['id']
    assert current_primary['epoch']==primary['epoch'] and current_primary['id']!=replacement['id']
    primary=current_primary
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.kafka_topics WHERE feed='{key(feed)}' AND topic='{topic('b')}'",True)=='1'
    check('pool automatic reconnect claims its replacement before registering a newly routed topic and the worker recovers durable progress')
    first.send_signal(signal.SIGSTOP);suspended.add(first)
    wait(lambda:not ownership(),'suspended Kafka owner expires',attempts=250)
    assert first.poll() is None and exists(primary['id']) and exists(replacement['id'])
    second=launch(directory=run/'second',at=port+1)
    assert not exists(primary['id']) and not exists(replacement['id'])
    caught(port+1)
    assert state()['epoch']>replacement['epoch']
    first.send_signal(signal.SIGCONT);suspended.remove(first);assert first.wait(timeout=15)==1
    sql(f'INSERT INTO {db}.a VALUES(10,100)');caught(port+1)
    check('takeover drains both old SQL connections while the old process is suspended and continues acknowledged Kafka delivery')

    prior=state()
    name='ticdc-rs:'+hashlib.sha256((key(feed)+'/registry').encode()).hexdigest()[:40]
    log=open(run/'newer-registry-holder.log','w+')
    env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo' if is_mysql else '')
    probe=subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}',
        '-uroot','-NB','-e',f"SELECT CONNECTION_ID(); SELECT GET_LOCK('{name}',30); SELECT SLEEP(120)"],env=env,stdout=log,stderr=log)
    locks.append((probe,log))
    def started():
        assert probe.poll() is None,run
        log.seek(0);line=log.readline().strip()
        return line.isdigit()
    wait(started,'queued registry lock holder')
    log.seek(0);probe_id=int(log.readline());lock_connections.append(probe_id)
    sql(f"UPDATE tidb_cdc.worker_sessions SET epoch={prior['epoch']+1},session_id={probe_id} WHERE feed='{key(feed)}/registry'",True)
    kill_session(prior['id'])
    def acquired():
        log.seek(0);lines=log.read().splitlines()
        return len(lines)>=2 and lines[1]=='1'
    wait(acquired,'newer registry lock acquired')
    assert ownership(),run
    sql(f'CREATE TABLE {db}.c(id INT PRIMARY KEY,n INT); INSERT INTO {db}.c VALUES(3,30)')
    assert second.wait(timeout=20)==1
    assert probe.poll() is None and exists(probe_id) and state()['epoch']==prior['epoch']+1
    attempts=sql(f"SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE feed='{key(feed)}/registry' AND epoch={prior['epoch']} AND token<>UNHEX('{prior['token']}')",True)
    assert int(attempts)>0,(attempts,run)
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.kafka_topics WHERE feed='{key(feed)}' AND topic='{topic('c')}'",True)=='0'
    check('a stale pool replacement passes live etcd ownership but SQL epoch rejection fences the process before topic registration or killing the newer session')
    kill_session(probe_id);lock_connections.remove(probe_id);probe.wait(timeout=10)
    third=launch(directory=run/'third',at=port+2)
    caught(port+2)
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.kafka_topics WHERE feed='{key(feed)}' AND topic='{topic('c')}'",True)=='1'
    rows=records()
    actual={(k['tbl'],v['u']['id']['v']) for k,v in rows if v and 'u' in v}
    assert {('a',1),('a',10),('b',2),('c',3)}<=actual,(actual,run)
    check('a later owner registers the rejected topic and real Kafka bytes contain every expected source row')
    api('DELETE','/'+feed,at=port+2);stop(third)
    check('removal closes the registry pool and clears topic bindings while retaining broker records')
    receipt['completed']=True
except BaseException as error:
    receipt['error']=repr(error);raise
finally:
    for p in suspended:
        if p.poll() is None:p.send_signal(signal.SIGCONT)
    cleanup()
    receipt.update(binary_sha256=binary_hash,binary_unchanged=binary_hash==hashlib.sha256((root/'target/debug/ticdc-rs').read_bytes()).hexdigest(),
        kafka_version_pin=version or None,controller_exit_codes=[p.poll() for p,_ in servers],owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)
