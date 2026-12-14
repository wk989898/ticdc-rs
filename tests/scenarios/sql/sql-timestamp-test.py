#!/usr/bin/env python3
"""DDL CURRENT_TIMESTAMP backfill and session cleanup on real SQL targets."""
from control_test import *
import hashlib

binary=Path(os.environ.get('SQL_TIMESTAMP_BINARY',root/'target/debug/ticdc-rs')).resolve()
digest=hashlib.sha256(binary.read_bytes()).hexdigest()
db='timestamp_'+hashlib.sha256(run.name.encode()).hexdigest()[:12].translate(str.maketrans('0123456789abcdef','abefghjklmnpqrst'))
enabled=os.environ.get('SQL_TIMESTAMP_ENABLED','0')=='1'
points='ticdc-rs/sql/'
base['TICDC_RS_FAILPOINTS']=points+'MySQLSinkForceSingleConnection=return(true);'+points+'MySQLSinkSkipResetSessionTimestampAfterDDL=return("c2");'+points+'MySQLSinkSkipSetSessionTimestamp=return("d2")'
checks=[];receipt=dict(completed=False,checks=checks,binary_sha256=digest,target_backend=label)
relay=None;relay_log=None;trace=None

def check(text):checks.append(text);print('PASS:',label,'SQL timestamp',text,flush=True)
def caught(feed='main'):
    ts=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    def ready():
        state=info(feed);assert state['state']!='failed',(state.get('error'),run)
        return state.get('snapshot_done',True) and state.get('checkpoint_tso',state.get('checkpoint_ts',0))>=ts
    wait(ready,'DDL timestamp source barrier',attempts=1800)

def native(method,path,body=None,expected=200):
    request=urllib.request.Request(f'http://127.0.0.1:{port}/api/v2/{path}',method=method,
        data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    try:response=urllib.request.urlopen(request,timeout=45)
    except urllib.error.HTTPError as error:response=error
    value=json.load(response);assert response.code==expected,(response.code,value)
    return value

def configured():
    path=run/'server.toml';path.write_text('tz="Asia/Shanghai"\n')
    log=open(run/f'server-{len(servers)}.log','w')
    proc=subprocess.Popen([str(binary),'server','--listen',f'127.0.0.1:{port}','--data-dir',str(run/'state'),
        '--cluster-id',cdc_cluster,'--config',str(path)],env=base,stdout=log,stderr=log)
    servers.append((proc,log))
    def ready():
        assert proc.poll() is None,log.name
        try:
            value=native('GET','status');return value['is_owner'] and value['pid']==proc.pid
        except OSError:return False
    wait(ready,'server TOML time zone');return proc

def same(table,fields):
    query=f"SET time_zone='+00:00';SELECT {fields} FROM {table} ORDER BY id"
    left,right=sql(query),sql(query,True);assert left==right,(table,left,right,run)
    return left

try:
    print('SQL timestamp artifacts:',run,flush=True)
    sql(f'CREATE DATABASE {db};CREATE TABLE {db}.t(id INT PRIMARY KEY,n INT);INSERT INTO {db}.t VALUES(1,10),(2,20)')
    server=launch(binary=binary)
    api('POST',body=dict(changefeed_id='main',table=db+'.t'),expected=201)
    caught()
    sql(f"SET time_zone='Asia/Shanghai';SET @@timestamp=1000000000.123456;ALTER TABLE {db}.t ADD c DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6)")
    rows=sql('SELECT HEX(job_meta) FROM mysql.tidb_ddl_history ORDER BY job_id DESC LIMIT 15')
    receipt['source_jobs']=[j for row in rows.splitlines() if db in (j:=json.loads(bytes.fromhex(row)))['query']]
    caught()
    query=f'SELECT id,CAST(c AS CHAR) FROM {db}.t ORDER BY id'
    assert sql(query)==sql(query,True)=='1\t2001-09-09 09:46:40.123456\n2\t2001-09-09 09:46:40.123456'
    check('real CURRENT_TIMESTAMP DDL backfills the historical OriginDefaultValue with microsecond precision')
    sql(f"SET time_zone='Asia/Shanghai';SET @@timestamp=1000000001.654321;INSERT INTO {db}.t(id,n) VALUES(3,30)")
    caught();same(db+'.t','id,n,CAST(c AS CHAR)')
    check('subsequent real DML carries its own source values after the DDL session clock is reset')
    api('DELETE','/main');stop(server)

    server=configured();asia=db+'_asia'
    sink=base['DOWNSTREAM']+'?time-zone=Asia%2FShanghai'
    native('POST','changefeeds',dict(changefeed_id='bad-zone',sink_uri=base['DOWNSTREAM']+'?time-zone=UTC'),expected=400)
    native('POST','changefeeds',dict(changefeed_id='main',sink_uri=sink,replica_config=dict(filter=dict(rules=[asia+'.*']))))
    sql(f"SET time_zone='Asia/Shanghai';CREATE DATABASE {asia};CREATE TABLE {asia}.t(id INT PRIMARY KEY,n INT,literal_ts TIMESTAMP(6) DEFAULT '2001-09-09 09:46:00.123456');INSERT INTO {asia}.t(id,n) VALUES(1,10),(2,20)")
    caught();same(asia+'.t','id,n,CAST(literal_ts AS CHAR)')
    check('native SQL URI creation uses the server TOML zone and rejects a mismatched zone; TIMESTAMP literal CREATE defaults retain their source UTC value')

    sql(f"SET time_zone='Asia/Shanghai';SET @@timestamp=1000000000.123456;ALTER TABLE {asia}.t ADD stamp TIMESTAMP(6) DEFAULT CURRENT_TIMESTAMP(6),ADD wall DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6)")
    caught();same(asia+'.t','id,n,CAST(literal_ts AS CHAR),CAST(stamp AS CHAR),CAST(wall AS CHAR)')
    assert sql(f"SELECT CAST(wall AS CHAR) FROM {asia}.t WHERE id=1",True)=='2001-09-09 09:46:40.123456'
    sql(f"SET time_zone='Asia/Shanghai';SET @@timestamp=1000000001.654321;INSERT INTO {asia}.t(id,n) VALUES(3,30)")
    caught();same(asia+'.t','id,n,CAST(literal_ts AS CHAR),CAST(stamp AS CHAR),CAST(wall AS CHAR)')
    check('one named-zone DDL backfills TIMESTAMP and DATETIME from the same source instant and preserves later default-valued inserts')

    sql(f"SET time_zone='Asia/Shanghai';ALTER TABLE {asia}.t ALTER COLUMN literal_ts SET DEFAULT '2003-04-05 06:07:08.654321';INSERT INTO {asia}.t(id,n) VALUES(4,40)")
    caught();same(asia+'.t','id,n,CAST(literal_ts AS CHAR),CAST(stamp AS CHAR),CAST(wall AS CHAR)')
    check('ALTER of a literal TIMESTAMP default converts only that SQL literal to the sink zone while retaining existing row values')

    sql(f'CREATE TABLE {asia}.fp(id INT PRIMARY KEY,n INT);INSERT INTO {asia}.fp VALUES(1,10),(2,20)')
    caught()
    sql(f"SET time_zone='Asia/Shanghai';SET @@timestamp=1000000000.123456;ALTER TABLE {asia}.fp ADD c2 DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6)")
    caught();assert sql(f'SELECT CAST(c2 AS CHAR) FROM {asia}.fp WHERE id=1',True)=='2001-09-09 09:46:40.123456'
    sql(f"SET time_zone='Asia/Shanghai';SET @@timestamp=1000000001.654321;ALTER TABLE {asia}.fp ADD d2 DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6)")
    caught();value=sql(f'SELECT CAST(d2 AS CHAR) FROM {asia}.fp WHERE id=1',True)
    text='\n'.join(Path(log.name).read_text() for _,log in servers)
    if enabled:
        reset=re.findall(r'Skip resetting session timestamp after DDL execution due to failpoint session_id=(\d+) actual_timestamp=([0-9.]+).*ADD COLUMN `c2`',text)
        skip=re.findall(r'Skip setting session timestamp due to failpoint session_id=(\d+) prior_timestamp=([0-9.]+) reset_timestamp=([0-9.]+).*ADD COLUMN `d2`',text)
        assert len(reset)==len(skip)==1,(reset,skip,run)
        assert reset[0][0]==skip[0][0] and reset[0][1]==skip[0][1]=='1000000000.123456',(reset,skip,run)
        assert float(skip[0][2])>1500000000 and value not in ['2001-09-09 09:46:40.123456',sql(f'SELECT CAST(d2 AS CHAR) FROM {asia}.fp WHERE id=1')]
        receipt['reused_session']=dict(session_id=reset[0][0],leaked_timestamp=reset[0][1],reset_timestamp=skip[0][2],actual_d2=value)
    else:
        assert value==sql(f'SELECT CAST(d2 AS CHAR) FROM {asia}.fp WHERE id=1') and 'due to failpoint' not in text
    check('targeted skip-set/reset injections reuse one real DDL session and prove reset-before-DDL clears its stale clock' if enabled else 'default builds ignore all timestamp injections and apply both historical defaults')
    api('DELETE','/main')
    if not is_mysql:
        short=db+'_short'
        # Delay only the ALTER response. A 1ms limit on every metadata query
        # can fail status reads before this test reaches its intended DDL.
        trace=run/'short-timeout-wire.jsonl';arm=run/'short-timeout-control.json'
        relay_log=open(run/'short-timeout-proxy.log','w')
        relay=subprocess.Popen(['python3',str(root/'tests/scenarios/support/sql_timeout_proxy.py'),str(17100+offset),str(down_port),str(arm),str(trace)],stdout=relay_log,stderr=relay_log)
        def relay_ready():
            assert relay.poll() is None,run
            return trace.exists() and 'listening' in trace.read_text()
        wait(relay_ready,'DDL timeout relay')
        short_sink=f'mysql://root@127.0.0.1:{17100+offset}?time-zone=Asia%2FShanghai&read-timeout=200ms'
        native('POST','changefeeds',dict(changefeed_id='short',sink_uri=short_sink,replica_config=dict(filter=dict(rules=[short+'.*']))))
        sql(f'CREATE DATABASE {short};CREATE TABLE {short}.t(id INT PRIMARY KEY,n INT);INSERT INTO {short}.t VALUES(1,10),(2,20)')
        caught('short')
        arm.write_text(json.dumps(dict(mode='delay',match='ticdc-rs:',prefixes=['ALTER TABLE'],commands=[3],once=True,delay_ms=750)))
        sql(f"SET time_zone='Asia/Shanghai';SET @@timestamp=1000000004.222222;ALTER TABLE {short}.t ADD c DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6)")
        caught('short');same(short+'.t','id,n,CAST(c AS CHAR)')
        assert sql(f'SELECT CAST(c AS CHAR) FROM {short}.t WHERE id=1',True)=='2001-09-09 09:46:44.222222'
        events=[json.loads(line) for line in trace.read_text().splitlines()]
        delayed=[e for e in events if e['kind']=='response_delay']
        assert len(delayed)==1 and delayed[0]['milliseconds']==750 and not arm.exists(),(delayed,run)
        requests=[e for e in events if e['kind']=='request' and e['connection']==delayed[0]['connection'] and e['command']==3 and 'ALTER TABLE' in e['sql']]
        assert len(requests)==1,(requests,run)
        failures=[dict(log=handle.name,line=line) for _,handle in servers for line in Path(handle.name).read_text().splitlines() if 'cannot reset failed DDL session' in line and 'MySQL socket was closed after timeout' in line]
        assert failures,('the submitting socket did not exercise its deadline',run)
        receipt['short_timeout_wire']=dict(read_timeout='200ms',delayed_response=delayed[0],request=requests[0],socket_read_timeout_evidence=failures)
        jobs=sql(f"SELECT job_id FROM tidb_cdc.ddl_jobs WHERE feed='{key('short')}' AND job_id IS NOT NULL",True).splitlines()
        assert jobs and all(int(j)>0 for j in jobs),run
        receipt['short_timeout_jobs']=list(map(int,jobs));api('DELETE','/short')
        check('an accepted TiDB DDL retains its source clock after a real SQL timeout closes the submitting connection')
    receipt['completed']=True
finally:
    try:
        receipt['last_state']=info('main')
        receipt['target_rows']=sql(f'SELECT * FROM {db}.t ORDER BY id',True)
    except (AssertionError,OSError):pass
    cleanup()
    if relay is not None:
        if relay.poll() is None:relay.terminate();relay.wait(timeout=15)
        relay_log.close()
    if trace is not None and trace.exists():receipt['short_timeout_wire_trace']=dict(path=str(trace),sha256=hashlib.sha256(trace.read_bytes()).hexdigest())
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==digest,
                   owned_processes_stopped=all(p.poll() is not None for p,_ in servers) and (relay is None or relay.poll() is not None))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
