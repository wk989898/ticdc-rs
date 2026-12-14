#!/usr/bin/env python3
"""Real Source CDC, durable blackhole progress, and no SQL delivery service."""
from pathlib import Path
import base64,hashlib,json,os,re,socket,subprocess,time,urllib.error,urllib.request,uuid
import control_test as c

binary=Path(os.environ['BLACKHOLE_TEST_BINARY']).resolve()
tests=Path(os.environ['BLACKHOLE_TESTS_BINARY']).resolve()
c.base['DOWNSTREAM']='mysql://root@127.0.0.1:9'
checks=[];proofs=[];completed=False

def sha(p):
    with Path(p).open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def ref(p):return dict(path=str(p),sha256=sha(p))
digest=sha(binary)

def passed(description):
    checks.append(description);print('PASS: blackhole '+description,flush=True)

def request(method,path,body=None,at=None,expected=200):
    data=None if body is None else json.dumps(body).encode()
    q=urllib.request.Request(f'http://127.0.0.1:{at or c.port}'+path,data=data,method=method,headers={'Content-Type':'application/json'})
    try:r=urllib.request.urlopen(q,timeout=40)
    except urllib.error.HTTPError as e:r=e
    value=json.load(r);assert r.code==expected,(path,r.code,value)
    return value

def native(method,path='',body=None,at=None,expected=200):
    return request(method,'/api/v2/changefeeds'+path+('?' if '?' not in path else '&')+'keyspace=default',body,at,expected)

def info(feed='discard',at=None):
    return request('GET','/api/rust/changefeeds/'+feed,at=at)

def cursor(feed='discard',at=None):
    # Read the actual independent etcd key, not a status/statistics projection.
    identity=c.key(feed)+'/blackhole'
    key=f'/tidb/ticdc-rs/{c.cdc_cluster}/checkpoints/'+hashlib.sha256(identity.encode()).hexdigest()
    kvs=c.etcd_request('range',dict(key=c.encoded(key))).get('kvs',[])
    if not kvs:return None
    assert len(kvs)==1 and int(kvs[0].get('lease',0))==0
    value=json.loads(base64.b64decode(kvs[0]['value']))
    assert value['feed']==c.key(feed) and value['cluster_id']==json.loads((c.run/'state/changefeeds.json').read_text())['binding']['cluster_id']
    return value

def wait_rows(rows,feed='discard',at=None):
    def ready():
        value=info(feed,at)
        assert value['state']!='failed',value
        record=cursor(feed)
        return record is not None and record['rows']==rows and max(record['baseline'],record['last_synced'])<=value['checkpoint_ts']<=record['checkpoint']
    c.wait(ready,f'{feed} exactly {rows} consumed rows',attempts=1200)
    return cursor(feed)

def save(stage,feed='discard',at=None,**extra):
    record=cursor(feed);value=info(feed,at)
    proofs.append(dict(stage=stage,feed=feed,record=record,info=value,**extra))
    return record

def closed_target():
    with socket.socket() as s:assert s.connect_ex(('127.0.0.1',9))!=0,'test requires an unreachable SQL delivery target'

try:
    closed_target();assert c.base['DOWNSTREAM']=='mysql://root@127.0.0.1:9'
    result=subprocess.run([str(tests),'--exact','blackhole::tests::checkpoint_cas_and_assignment_fencing_on_real_etcd','--ignored','--nocapture'],env=dict(c.base,BLACKHOLE_TEST_PD=c.base['PD']),text=True,capture_output=True,timeout=120)
    (c.run/'etcd-cursor-test.log').write_text(result.stdout+result.stderr)
    assert result.returncode==0 and '1 passed; 0 failed' in result.stdout,result.stdout+result.stderr
    passed('real etcd rejects stale checkpoint CAS and retired assignments; a successor reloads durable progress and cleans it')
    result=subprocess.run([str(tests),'--exact','presence::resignation_tests::resignation_preserves_capture_and_fences_old_coordinator_on_real_etcd','--ignored','--nocapture'],env=dict(c.base,BLACKHOLE_TEST_PD=c.base['PD']),text=True,capture_output=True,timeout=120)
    (c.run/'etcd-resignation-test.log').write_text(result.stdout+result.stderr)
    assert result.returncode==0 and '1 passed; 0 failed' in result.stdout,result.stdout+result.stderr
    passed('real etcd resignation preserves capture registration and heartbeat while stale coordinator checks and durable writes fail across two elections')
    db='bh_'+uuid.uuid4().hex[:12]
    assert c.sql("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='tidb_cdc'")=='0'
    c.sql(f'CREATE DATABASE `{db}`;CREATE TABLE `{db}`.t(id INT PRIMARY KEY,n INT UNIQUE,v VARCHAR(40));CREATE TABLE `{db}`.w(n INT,marker INT);INSERT INTO `{db}`.t VALUES(1000,1000,"preloaded");INSERT INTO `{db}`.w VALUES(1,1),(1,1)')
    source_ids=dict(line.split('\t') for line in c.sql(f"SELECT table_name,tidb_table_id FROM information_schema.tables WHERE table_schema='{db}' ORDER BY table_name").splitlines())
    first=c.launch(binary=binary,env=c.base)
    replica=dict(force_replicate=True,memory_quota=8<<20,filter=dict(rules=[db+'.*']))
    created=native('POST',body=dict(changefeed_id='discard',sink_uri='blackhole://?aa=bb',replica_config=replica))
    initial=wait_rows(0);assert initial['baseline']==created['start_ts']
    save('incremental_baseline',source_ids=source_ids)
    passed('native creation starts real Source subscriptions and ignores preloaded rows without a SQL target')
    c.sql(f'BEGIN;INSERT INTO `{db}`.t VALUES(1,1,"one"),(2,2,"two");INSERT INTO `{db}`.w VALUES'+','.join('(7,7)' for _ in range(10))+';COMMIT')
    first_data=wait_rows(12);assert first_data['last_synced']>initial['baseline']
    save('first_complete_transaction')
    passed('a cross-table Source transaction decodes two keyed rows and ten identical weak rows before its durable acknowledgement')
    c.sql(f'ALTER TABLE `{db}`.t ADD COLUMN extra_col INT DEFAULT 9')
    c.wait(lambda:cursor()['ddls']==1,'ALTER DDL acknowledged',attempts=1200)
    c.sql(f'INSERT INTO `{db}`.t VALUES(3,3,"three",10);UPDATE `{db}`.t SET v="changed" WHERE id=1;INSERT INTO `{db}`.w VALUES(7,7),(7,7)')
    wait_rows(16);save('column_ddl_then_dml')
    passed('a real DDL barrier updates decoding before later DML, including old and new row images')
    native('POST','/discard/pause',{})
    paused=cursor();c.sql(f'RENAME TABLE `{db}`.t TO `{db}`.t2;ALTER TABLE `{db}`.t2 MODIFY v VARCHAR(80);TRUNCATE TABLE `{db}`.w;INSERT INTO `{db}`.w VALUES(8,8),(8,8),(8,8);CREATE TABLE `{db}`.s(id INT PRIMARY KEY,n INT);INSERT INTO `{db}`.s VALUES(10,10),(20,20)')
    assert cursor()==paused and info()['state']=='stopped'
    save('paused',source_ids_after=dict(line.split('\t') for line in c.sql(f"SELECT table_name,tidb_table_id FROM information_schema.tables WHERE table_schema='{db}' ORDER BY table_name").splitlines()))
    native('POST','/discard/resume',dict(overwrite_checkpoint_ts=0))
    resumed=wait_rows(21);assert resumed['ddls']==5
    save('resumed_physical_id_change')
    passed('pause freezes durable progress; resume rebuilds renamed, altered, truncated and newly created Source table subscriptions')
    c.stop(first)
    c.sql(f'INSERT INTO `{db}`.t2 VALUES(4,4,"restart",9);INSERT INTO `{db}`.w VALUES(9,9),(9,9),(9,9)')
    first=c.launch(binary=binary,env=c.base)
    restarted=wait_rows(25);assert restarted['ddls']==5
    save('restarted',previous_checkpoint=resumed['checkpoint'])
    passed('server restart restores Source schema and progress from etcd and consumes only the unacknowledged suffix')
    second_port=c.port+1
    second_log=(c.run/'second-server.log').open('x')
    second=subprocess.Popen([str(binary),'server','--listen',f'127.0.0.1:{second_port}','--data-dir',str(c.run/'second-state'),'--cluster-id',c.cdc_cluster,'--log-level','debug'],env=c.base,stdout=second_log,stderr=second_log)
    c.servers.append((second,second_log))
    def joined():
        assert second.poll() is None
        try:return request('GET','/api/v2/status',at=second_port)['pid']==second.pid
        except (urllib.error.URLError,TimeoutError):return False
    c.wait(joined,'second capture joins',attempts=1200)
    native('POST',body=dict(changefeed_id='remote-discard',sink_uri='blackhole://',replica_config=replica))
    wait_rows(0,'remote-discard')
    def remote_running():
        value=native('GET','/remote-discard')
        return value['maintainer_addr']==f'127.0.0.1:{second_port}'
    c.wait(remote_running,'blackhole maintainer runs on the other real capture',attempts=1200)
    c.sql(f'INSERT INTO `{db}`.t2 VALUES(5,5,"remote",9)')
    wait_rows(26);wait_rows(1,'remote-discard');save('remote_maintainer',feed='remote-discard',maintainer=native('GET','/remote-discard')['maintainer_addr'])
    passed('a remote maintainer consumes Source events and commits its own fenced etcd checkpoint with no SQL registry')
    def election_members():
        prefix=f'/tidb/cdc/{c.cdc_cluster}/__cdc_meta__/'
        return c.etcd_request('range',dict(key=c.encoded(prefix),range_end=c.encoded(prefix[:-1]+'0')))['kvs']
    def capture_records(members):
        return sorted([x for x in members if b'/capture/' in base64.b64decode(x['key'])],key=lambda x:x['key'])
    def owner_epoch(members):
        return min(int(x['create_revision']) for x in members if b'/owner/' in base64.b64decode(x['key']))
    before_members=election_members();before_captures=capture_records(before_members)
    before_status=[request('GET','/api/v2/status',at=at) for at in [c.port,second_port]]
    assert before_status[0]['is_owner'] and not before_status[1]['is_owner']
    rounds=[]
    for old_port,new_port in [(c.port,second_port),(second_port,c.port)]:
        assert request('POST','/api/v2/owner/resign',{},at=old_port)=={}
        def handed_over():
            assert first.poll() is None and second.poll() is None
            try:return request('GET','/api/v2/status',at=new_port)['is_owner'] and not request('GET','/api/v2/status',at=old_port)['is_owner']
            except (urllib.error.URLError,TimeoutError):return False
        c.wait(handed_over,'coordinator resignation elects the other live capture',attempts=1500)
        wait_rows(26,at=new_port);wait_rows(1,'remote-discard',new_port)
        members=election_members();assert capture_records(members)==before_captures
        rounds.append(dict(old_port=old_port,new_port=new_port,members=members,status=[request('GET','/api/v2/status',at=at) for at in [c.port,second_port]]))
    assert all([r['status'][i]['pid']==before_status[i]['pid'] for r in rounds for i in range(2)])
    assert owner_epoch(rounds[-1]['members'])>owner_epoch(before_members)
    save('coordinator_resignation',before_members=before_members,before_status=before_status,rounds=rounds,remote_record=cursor('remote-discard'))
    passed('two live captures hand coordinator ownership back and forth with identical capture keys and PIDs, preserving both durable feed boundaries')
    c.stop(first,crash=True)
    def takeover():
        assert second.poll() is None
        try:return request('GET','/api/v2/status',at=second_port)['is_owner']
        except (urllib.error.URLError,TimeoutError):return False
    c.wait(takeover,'surviving capture takes coordinator ownership after crash',attempts=1500)
    c.sql(f'INSERT INTO `{db}`.w VALUES(10,10),(10,10),(10,10);DROP TABLE `{db}`.s;CREATE TABLE `{db}`.s(id INT PRIMARY KEY,n INT);INSERT INTO `{db}`.s VALUES(30,30),(40,40)')
    wait_rows(31,at=second_port);wait_rows(6,'remote-discard',second_port)
    save('coordinator_takeover',at=second_port);save('remote_after_takeover',feed='remote-discard',at=second_port)
    passed('coordinator crash and owner takeover resume both feeds through weak-row DML and DROP/CREATE physical-ID replacement')
    # Active SQL-only options remain fail-closed for blackhole updates.
    before_config=native('GET','/discard',at=second_port)['config']
    native('POST','/discard/pause',{},second_port);native('POST','/remote-discard/pause',{},second_port)
    unsupported=native('PUT','/discard',dict(replica_config=dict(enable_sync_point=True)),second_port,400)
    assert unsupported['error_code'] in ['CDC:ErrAPIInvalidParam','CDC:ErrInvalidReplicaConfig','CDC:ErrRustUnsupportedFeature'],unsupported
    assert native('GET','/discard',at=second_port)['config']==before_config
    for feed in ['discard','remote-discard']:
        native('DELETE','/'+feed,at=second_port);assert cursor(feed) is None
    assert c.sql("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='tidb_cdc'")=='0'
    closed_target()
    passed('removal clears both durable cursors without Source SQL metadata writes; unsupported config cannot mutate the stored selection')
    recreated=native('POST',body=dict(changefeed_id='discard',sink_uri='blackhole://create=test',replica_config=replica),at=second_port)
    fresh=wait_rows(0,at=second_port);assert fresh['baseline']==recreated['start_ts'] and fresh['baseline']>restarted['checkpoint']
    c.sql(f'INSERT INTO `{db}`.t2 VALUES(6,6,"new baseline",9)');wait_rows(1,at=second_port);save('recreated_feed',at=second_port)
    native('DELETE','/discard',at=second_port);assert cursor() is None
    passed('reusing a removed feed ID starts a fresh Native baseline and never resurrects old discard progress')
    partition_db=db+'_part'
    c.sql(f'CREATE DATABASE `{partition_db}`;CREATE TABLE `{partition_db}`.p(id INT PRIMARY KEY,n INT) PARTITION BY RANGE(id)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN(20),PARTITION p2 VALUES LESS THAN MAXVALUE)')
    partition_ids=[int(line.split('\t')[1]) for line in c.sql(f"SELECT partition_name,tidb_partition_id FROM information_schema.partitions WHERE table_schema='{partition_db}' AND table_name='p' ORDER BY partition_ordinal_position").splitlines()]
    assert len(partition_ids)==3 and len(set(partition_ids))==3
    native('POST',body=dict(changefeed_id='partition-discard',sink_uri='blackhole://',replica_config=dict(memory_quota=8<<20,filter=dict(rules=[partition_db+'.*']))),at=second_port)
    wait_rows(0,'partition-discard',second_port)
    c.sql(f'INSERT INTO `{partition_db}`.p VALUES(1,1),(2,2),(11,11),(12,12),(21,21),(22,22)')
    wait_rows(6,'partition-discard',second_port)
    def partition_events():
        events=[]
        for physical,start,commit,rows in re.findall(r'BlackHoleSink: WriteEvents physical_table_id=(-?\d+) start_ts=(\d+) commit_ts=(\d+) rows=(\d+)',Path(second_log.name).read_text()):
            if int(physical) in partition_ids:events.append(dict(physical_table_id=int(physical),start_ts=int(start),commit_ts=int(commit),rows=int(rows)))
        return events
    first_events=partition_events()
    assert len(first_events)==3 and {e['physical_table_id'] for e in first_events}==set(partition_ids)
    assert all(e['rows']==2 for e in first_events) and len({e['start_ts'] for e in first_events})==len({e['commit_ts'] for e in first_events})==1
    c.sql(f'INSERT INTO `{partition_db}`.p VALUES(3,3),(13,13)')
    wait_rows(8,'partition-discard',second_port)
    events=partition_events();assert len(events)==5
    later=[e for e in events if e not in first_events]
    assert len(later)==2 and {e['physical_table_id'] for e in later}==set(partition_ids[:2]) and all(e['rows']==1 for e in later)
    assert len({e['start_ts'] for e in events})==len({e['commit_ts'] for e in events})==2
    partition_export=c.run/'source-partition-final.tsv';partition_export.write_text(c.sql(f'SELECT * FROM `{partition_db}`.p ORDER BY id')+'\n')
    save('physical_partition_events',feed='partition-discard',at=second_port,physical_ids=partition_ids,first_events=first_events,all_events=events,source_export=ref(partition_export))
    native('DELETE','/partition-discard',at=second_port);assert cursor('partition-discard') is None
    passed('one multi-row transaction produces three physical-partition events; a later transaction stays separate without logging each row as a batch')
    lossy_db=db+'_lossy'
    c.sql(f'CREATE DATABASE `{lossy_db}`;CREATE TABLE `{lossy_db}`.t(id INT PRIMARY KEY,b TIMESTAMP NULL)')
    native('POST',body=dict(changefeed_id='lossy-discard',sink_uri='blackhole://',replica_config=dict(memory_quota=8<<20,filter=dict(rules=[lossy_db+'.*']))),at=second_port)
    wait_rows(0,'lossy-discard',second_port)
    c.sql(f"INSERT INTO `{lossy_db}`.t VALUES(1,'2023-04-19 11:48:00')")
    wait_rows(1,'lossy-discard',second_port)
    c.sql(f'ALTER TABLE `{lossy_db}`.t MODIFY COLUMN b DATETIME NULL')
    c.wait(lambda:cursor('lossy-discard')['ddls']==1,'Source TIMESTAMP to DATETIME conversion acknowledged',attempts=1200)
    c.sql(f"INSERT INTO `{lossy_db}`.t VALUES(2,'2023-04-20 12:00:00')")
    wait_rows(2,'lossy-discard',second_port)
    lossy_before=save('lossy_conversion',feed='lossy-discard',at=second_port)
    c.stop(second)
    c.sql(f"INSERT INTO `{lossy_db}`.t VALUES(3,'2023-04-21 13:00:00')")
    second=c.launch(directory=c.run/'second-state',at=second_port,binary=binary,env=c.base)
    wait_rows(3,'lossy-discard',second_port)
    lossy_export=c.run/'source-lossy-final.tsv'
    lossy_export.write_text(c.sql(f'SELECT * FROM `{lossy_db}`.t ORDER BY id')+'\n')
    lossy_schema=c.run/'source-lossy-column.tsv'
    lossy_schema.write_text(c.sql(f"SELECT column_name,data_type FROM information_schema.columns WHERE table_schema='{lossy_db}' AND table_name='t' ORDER BY ordinal_position")+'\n')
    save('lossy_conversion_restarted',feed='lossy-discard',at=second_port,previous_checkpoint=lossy_before['checkpoint'],source_export=ref(lossy_export),source_schema=ref(lossy_schema))
    native('DELETE','/lossy-discard',at=second_port);assert cursor('lossy-discard') is None
    passed('Source TIMESTAMP to DATETIME metadata conversion consumes subsequent rows and survives restart without SQL replay or synthetic DML')
    log_db=db+'_log'
    c.sql(f'CREATE DATABASE `{log_db}`;CREATE TABLE `{log_db}`.t(id INT PRIMARY KEY)')
    log_physical=int(c.sql(f"SELECT tidb_table_id FROM information_schema.tables WHERE table_schema='{log_db}' AND table_name='t'"))
    native('POST',body=dict(changefeed_id='log-discard',sink_uri='blackhole://',replica_config=dict(memory_quota=8<<20,filter=dict(rules=[log_db+'.*']))),at=second_port)
    wait_rows(0,'log-discard',second_port)
    process_log=Path(c.servers[-1][1].name)
    def log_events():
        return [dict(physical_table_id=int(p),start_ts=int(s),commit_ts=int(t),rows=int(n)) for p,s,t,n in re.findall(r'BlackHoleSink: WriteEvents physical_table_id=(-?\d+) start_ts=(\d+) commit_ts=(\d+) rows=(\d+)',process_log.read_text()) if int(p)==log_physical]
    phases=[]
    def log_row(row,events):
        c.sql(f'INSERT INTO `{log_db}`.t VALUES({row})')
        record=wait_rows(row,'log-discard',second_port)
        observed=log_events();assert len(observed)==events,(row,observed)
        phases.append(dict(rows=row,events=observed,record=record))
    assert request('POST','/api/v2/log',dict(log_level='debug'),second_port)=={}
    log_row(1,1)
    assert request('POST','/api/v2/log',dict(log_level='error'),second_port)=={}
    log_row(2,1)
    errors=[]
    for invalid in ['warning','trace','off',' debug ',123,True,{}]:
        error=request('POST','/api/v2/log',dict(log_level=invalid),second_port,400)
        assert error['error_code']=='CDC:ErrAPIInvalidParam';errors.append(error)
    log_row(3,1)
    assert request('POST','/api/v2/log',dict(LOG_LEVEL='DeBuG'),second_port)=={}
    log_row(4,2)
    assert request('POST','/api/v2/log',dict(log_level=None),second_port)=={}
    log_row(5,2)
    assert request('POST','/api/v2/log',dict(log_level='DEBUG'),second_port)=={}
    log_row(6,3)
    assert request('POST','/api/v2/log',{},second_port)=={}
    log_export=c.run/'source-dynamic-log-final.tsv';log_export.write_text(c.sql(f'SELECT * FROM `{log_db}`.t ORDER BY id')+'\n')
    save('dynamic_log_level',feed='log-discard',at=second_port,physical_table_id=log_physical,phases=phases,invalid_requests=errors,application_log=str(process_log),source_export=ref(log_export))
    native('DELETE','/log-discard',at=second_port);assert cursor('log-discard') is None
    passed('native log API changes actual application output without interrupting Source progress; malformed levels preserve the previous threshold and default/null fields restore info')
    alpha=db+'_alpha';beta=db+'_beta';feed='selection-discard'
    for selected_db in [alpha,beta]:
        c.sql(f'CREATE DATABASE `{selected_db}`;CREATE TABLE `{selected_db}`.t(id INT PRIMARY KEY);CREATE TABLE `{selected_db}`.w(n INT NOT NULL);INSERT INTO `{selected_db}`.t VALUES(1000);INSERT INTO `{selected_db}`.w VALUES(1000)')
    native('POST',body=dict(changefeed_id=feed,sink_uri='blackhole://',replica_config=dict(memory_quota=8<<20,filter=dict(rules=[alpha+'.*']),ignore_ineligible_table=True)),at=second_port)
    wait_rows(0,feed,second_port)
    c.sql(f'INSERT INTO `{alpha}`.t VALUES(1);INSERT INTO `{alpha}`.w VALUES(1);CREATE TABLE `{alpha}`.x(n INT NOT NULL);INSERT INTO `{alpha}`.x VALUES(7)')
    wait_rows(1,feed,second_port)
    c.sql(f'ALTER TABLE `{alpha}`.x ADD UNIQUE KEY ux(n)')
    c.wait(lambda:cursor(feed)['ddls']==1,'previously ineligible table becomes eligible',attempts=1200)
    c.sql(f'INSERT INTO `{alpha}`.x VALUES(8)');wait_rows(2,feed,second_port)
    c.sql(f'ALTER TABLE `{alpha}`.x DROP INDEX ux')
    drop_bound=int(c.sql('SELECT @@tidb_current_ts'))
    c.wait(lambda:cursor(feed)['checkpoint']>=drop_bound,'ineligible table unsubscribed at DDL boundary',attempts=1200)
    c.sql(f'INSERT INTO `{alpha}`.x VALUES(9);INSERT INTO `{alpha}`.t VALUES(2)');wait_rows(3,feed,second_port)
    c.sql(f'ALTER TABLE `{alpha}`.x ADD UNIQUE KEY ux(n)')
    c.wait(lambda:cursor(feed)['ddls']==2,'eligible table reappears',attempts=1200)
    c.sql(f'INSERT INTO `{alpha}`.x VALUES(10);INSERT INTO `{alpha}`.w VALUES(2)');wait_rows(4,feed,second_port)
    save('ineligible_transitions',feed,second_port,alpha=alpha,beta=beta)
    passed('initial and live ineligible tables have no row subscriptions; ADD/DROP unique keys changes eligibility without emitting old rows or resetting progress')
    native('POST','/'+feed+'/pause',{},second_port);frozen=cursor(feed)
    c.sql(f'INSERT INTO `{alpha}`.t VALUES(3);INSERT INTO `{beta}`.t VALUES(1);INSERT INTO `{beta}`.w VALUES(1)')
    config=native('GET','/'+feed,at=second_port)['config']
    config.update(memory_quota=1123450,force_replicate=False,ignore_ineligible_table=True,check_gc_safe_point=False,mounter=dict(worker_num=17),filter=dict(rules=[beta+'.*']))
    config['scheduler'].update(enable_table_across_nodes=False,region_threshold=13)
    config['sink'].update(protocol='simple',dispatchers=[dict(matcher=['*.*'],partition='columns',columns=['id'])],column_selectors=[dict(matcher=['never.*'],columns=['c'])],terminator='a')
    native('PUT','/'+feed,dict(sink_uri='blackhole://?aa=bb',replica_config=config),second_port)
    actual=native('GET','/'+feed,at=second_port)
    assert cursor(feed)==frozen and actual['config']['filter']['rules']==[beta+'.*'] and actual['config']['mounter']['worker_num']==17 and actual['config']['check_gc_safe_point'] is False
    assert actual['config']['memory_quota']==1123450 and actual['config']['sink']['protocol']=='simple'
    native('POST','/'+feed+'/resume',dict(overwrite_checkpoint_ts=0),second_port)
    wait_rows(5,feed,second_port)
    c.sql(f'INSERT INTO `{beta}`.t VALUES(2);INSERT INTO `{alpha}`.t VALUES(4);INSERT INTO `{beta}`.w VALUES(2)');wait_rows(6,feed,second_port)
    save('configuration_replaced',feed,second_port,before=frozen,config=actual['config'])
    passed('full stopped blackhole configuration replacement preserves the durable boundary and baseline while changing Source selection, quota and retained inactive native fields')
    native('POST','/'+feed+'/pause',{},second_port);frozen=cursor(feed)
    before=native('GET','/'+feed,at=second_port)['config'];invalid=json.loads(json.dumps(before));invalid['ignore_ineligible_table']=False
    rejected=native('PUT','/'+feed,dict(replica_config=invalid),second_port,400)
    assert rejected['error_code']=='CDC:ErrTableIneligible',rejected
    native('PUT','/'+feed,dict(sink_uri='mysql://127.0.0.1:9'),second_port,400)
    assert native('GET','/'+feed,at=second_port)['config']==before and cursor(feed)==frozen
    forced=json.loads(json.dumps(before));forced.update(force_replicate=True,ignore_ineligible_table=False,memory_quota=2<<20)
    native('PUT','/'+feed,dict(replica_config=forced),second_port);assert cursor(feed)==frozen
    c.stop(second)
    c.sql(f'INSERT INTO `{beta}`.w VALUES(3),(3);INSERT INTO `{beta}`.t VALUES(3)')
    second=c.launch(directory=c.run/'second-state',at=second_port,binary=binary,env=c.base)
    assert info(feed,second_port)['state']=='stopped' and cursor(feed)==frozen
    native('POST','/'+feed+'/resume',dict(overwrite_checkpoint_ts=0),second_port)
    wait_rows(9,feed,second_port)
    with urllib.request.urlopen(c.base['PD']+'/pd/api/v1/gc/safepoint',timeout=10) as response:gc=json.load(response)
    own_gc=[point for point in gc['service_gc_safe_points'] if point['service_id'].startswith('ticdc-rs:'+c.key(feed)+':owner:')]
    assert own_gc and any(0<int(point['safe_point'])<cursor(feed)['checkpoint'] for point in own_gc),own_gc
    selected_exports={}
    for label,query in dict(alpha_t=f'SELECT * FROM `{alpha}`.t ORDER BY id',alpha_w=f'SELECT * FROM `{alpha}`.w ORDER BY n',alpha_x=f'SELECT * FROM `{alpha}`.x ORDER BY n',beta_t=f'SELECT * FROM `{beta}`.t ORDER BY id',beta_w=f'SELECT * FROM `{beta}`.w ORDER BY n').items():
        path=c.run/('source-selection-'+label+'.tsv');path.write_text(c.sql(query)+'\n');selected_exports[label]=ref(path)
    save('forced_configuration_restarted',feed,second_port,before=frozen,config=native('GET','/'+feed,at=second_port)['config'],gc_points=own_gc,exports=selected_exports,rejected=rejected)
    native('DELETE','/'+feed,at=second_port);assert cursor(feed) is None
    assert native('DELETE','/'+feed,at=second_port)=={}
    missing=native('GET','/'+feed,at=second_port,expected=400)
    assert missing['error_code']=='CDC:ErrChangeFeedNotExists',missing
    passed('replacement survives a paused server restart and force-enables only the new suffix of weak rows; rejected updates are atomic and check_gc_safe_point=false retains actual PD GC protection')
    exports={}
    for name,query in dict(t2=f'SELECT * FROM `{db}`.t2 ORDER BY id',w=f'SELECT n,marker,COUNT(*) FROM `{db}`.w GROUP BY n,marker ORDER BY n,marker',s=f'SELECT * FROM `{db}`.s ORDER BY id',ids=f"SELECT table_name,tidb_table_id FROM information_schema.tables WHERE table_schema='{db}' ORDER BY table_name",control_schema="SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='tidb_cdc'").items():
        p=c.run/('source-final-'+name+'.tsv');p.write_text(c.sql(query)+'\n');exports[name]=dict(query=query,**ref(p))
    proofs.append(dict(stage='independent_source_exports',database=db,exports=exports))
    c.stop(second)
    completed=True
finally:
    c.cleanup()
    value=dict(completed=completed,checks=checks,proofs=proofs,binary=ref(binary),tests=ref(tests),binary_unchanged=sha(binary)==digest,sql_target='mysql://root@127.0.0.1:9',sql_target_started=False,owned_processes_stopped=all(p.poll() is not None for p,_ in c.servers),full_goal_complete=False,at=time.time())
    (c.run/'verification.json').write_text(json.dumps(value,indent=2)+'\n')
    print('BLACKHOLE_RECEIPT',c.run/'verification.json',completed,flush=True)
