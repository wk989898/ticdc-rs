#!/usr/bin/env python3
"""Native Region scheduling APIs and paused TOML updates on real SQL targets."""
from pathlib import Path
import hashlib
import json
import os
import urllib.error
import urllib.request
import control_test as c
import shared_sql_target as target

source = int(os.environ.get('NATIVE_REGIONS_SOURCE_OFFSET', '0'))
c.up_port = 4000 + source
c.base.update(UPSTREAM=f'mysql://root@127.0.0.1:{c.up_port}',
              PD=f'http://127.0.0.1:{2379+source}', STATUS=f'http://127.0.0.1:{10080+source}')
binary = Path(os.environ['NATIVE_REGIONS_BINARY']).resolve()
db = 'native_regions_' + hashlib.sha256(c.run.name.encode()).hexdigest()[:10]
checks = []
def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()
receipt = dict(completed=False, binary=dict(path=str(binary), sha256=sha(binary)),
               driver=dict(path=str(Path(__file__).resolve()), sha256=sha(__file__)), checks=checks,
               backend=c.label, scope='native Region scheduling APIs and paused SQL configuration replacement')

def request(method, path, body=None, at=None, expected=200):
    req = urllib.request.Request(f'http://127.0.0.1:{c.port if at is None else at}' + path,
        method=method, data=None if body is None else json.dumps(body).encode(), headers={'Content-Type':'application/json'})
    try:
        response = urllib.request.urlopen(req, timeout=90)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        value = json.load(response)
        assert response.status == expected, (path, response.status, value, c.run)
        return value

def spawn(at, directory):
    log = (c.run/f'server-{len(c.servers)}.log').open('w')
    proc = c.subprocess.Popen([str(binary), 'server', '--listen', f'127.0.0.1:{at}',
        '--data-dir', str(directory), '--cluster-id', c.cdc_cluster], env=c.base, stdout=log, stderr=log)
    c.servers.append((proc, log))
    def ready():
        assert proc.poll() is None, log.name
        try:return request('GET', '/api/v2/status', at=at).get('pid') == proc.pid
        except OSError:return False
    c.wait(ready, 'native scheduling capture starts', attempts=1200)
    return proc

def cli(action, *args):
    result = c.subprocess.run([str(binary), 'cli', 'changefeed', action, '--server', f'http://127.0.0.1:{c.port}',
        '-c', 'main', *map(str,args)], env=c.base, text=True, capture_output=True, timeout=120)
    with (c.run/'cli.jsonl').open('a') as output:
        output.write(json.dumps(dict(action=action,args=list(map(str,args)),stdout=result.stdout,stderr=result.stderr,exit=result.returncode))+'\n')
    assert result.returncode == 0, (result.stdout, result.stderr, c.run)
    return result.stdout

def check(text):
    checks.append(text)
    print('PASS: native Regions', text, flush=True)

def plan():return request('GET','/api/rust/changefeeds/main/source-spans')
def layout():return plan()['plan']['tables'][str(table)]
def caught():
    point = int(c.sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        state = request('GET','/api/v2/changefeeds/main')
        assert state['state'] != 'failed', (state,c.run)
        return state.get('checkpoint_ts',0) >= point
    c.wait(ready,'native range global prefix catches up',attempts=1200)
    for name in ['t','u']:
        query=f'SELECT * FROM {db}.{name} ORDER BY id'
        assert c.sql(query) == c.sql(query, True), (query,c.run)

def inventory(addresses):
    return [a for at in addresses for a in request('GET','/api/rust/dispatchers',at=at)['spans'] if a['feed']==c.key('main')]

def converged(addresses):
    found=[]
    def ready():
        found[:]=inventory(addresses)
        saved=plan()
        selected=[a for a in found if a['table']==table]
        expected=saved['plan']['tables'][str(table)]['spans']
        return len(selected)==len(expected) and all(any(a['id']==r['id'] and a['span']==r['span']
            and a['capture']==r['capture'] and a['layout_revision']==saved['revision'] for a in selected) for r in expected)
    c.wait(ready,'native layout has current SQL registrations',attempts=1200)
    c.wait(lambda: request('GET','/api/v2/changefeeds/main/get_dispatcher_count')['count']==len(found)+1,
           'dispatcher count equals actual data actors plus table trigger',attempts=300)
    return found

try:
    assert c.is_mysql or os.environ.get('SQL_TARGET_TIKV')=='1'
    target.start()
    start=int(c.sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    c.sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.t(id BIGINT PRIMARY KEY,n INT); '
          f'CREATE TABLE {db}.u(id BIGINT PRIMARY KEY,n INT UNIQUE); '
          f'INSERT INTO {db}.t VALUES(1,1),(50000,2),(99999,3); INSERT INTO {db}.u VALUES(1,1); '
          f'SPLIT TABLE {db}.t BETWEEN(1) AND(100000) REGIONS 20')
    table=int(c.sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='t'"))
    first_at=c.port; first=spawn(first_at,c.run/'state')
    def initialized():
        try:request('GET','/api/v2/captures');return True
        except AssertionError as error:
            if error.args[0][1]!=503:raise
            return False
    c.wait(initialized,'coordinator API initialization',attempts=1200)
    c.settle_preflight_visibility(at=c.port)
    config=c.run/'create.toml'
    config.write_text(f'[filter]\nrules=["{db}.*"]\n[scheduler]\nenable-table-across-nodes=true\nregion-threshold=4\nregion-count-per-span=4\n')
    sink=f'mysql://root:{"ticdc-rs-demo" if c.is_mysql else ""}@127.0.0.1:{c.down_port}/?worker-count=8'
    cli('create','--sink-uri',sink,'--config',config,'--start-ts',start)
    c.sql(f'INSERT INTO {db}.t VALUES(70000,4); INSERT INTO {db}.u VALUES(2,2)')
    c.wait(lambda:str(table) in plan()['plan']['tables'],'initial native Region split',attempts=1200)
    caught()
    initial=layout();assert len(initial['spans'])>=5,initial
    assert len(plan()['plan']['tables'])==1,plan()
    receipt['initial_layout']=initial
    check('native CLI projects customized Region counts and automatically splits eligible primary-key tables only')
    regions=[]
    ids=[int(line.split('\t')[0]) for line in c.sql(f'SHOW TABLE {db}.t REGIONS').splitlines()]
    for region_id in ids:
        with urllib.request.urlopen(c.base['PD']+f'/pd/api/v1/region/id/{region_id}') as response:
            region=json.load(response)
            regions.append((list(bytes.fromhex(region['start_key'])),list(bytes.fromhex(region['end_key']))))
    regions.sort()
    spans=sorted(initial['spans'],key=lambda r:r['span']['start'])
    full_start,full_end=spans[0]['span']['start'],spans[-1]['span']['end']
    regions=[(max(a,full_start),min(b,full_end) if b else full_end) for a,b in regions
             if a<full_end and (not b or b>full_start)]
    count=(len(regions)+3)//4
    sizes=[len(regions)//count+(i<len(regions)%count) for i in range(count)]
    cursor=0;expected=[]
    for size in sizes:
        expected.append((regions[cursor][0],regions[cursor+size-1][1]));cursor+=size
    assert [(r['span']['start'],r['span']['end']) for r in spans]==expected,(spans,regions)
    receipt['pd_region_ranges']=regions
    check('all native range boundaries exactly match evenly grouped real PD Regions')
    receipt['initial_actors']=converged([first_at])
    check('native dispatcher count is derived from live current registrations and the assigned table-trigger task')
    before=len(layout()['spans']);cli('merge-table','-t',table)
    assert len(layout()['spans'])==before-1
    caught();converged([first_at])
    check('merge-table CLI merges exactly one adjacent pair while preserving the committed SQL prefix')
    # Manual splitting is idempotent when the table already has several tasks.
    revision=plan()['revision'];assert json.loads(cli('split-table-by-region-count','-t',table))['success']
    request('POST',f'/api/v2/changefeeds/main/split_table_by_region_count?tableID={table}&mode=malformed')
    request('POST',f'/api/v2/changefeeds/main/merge_table?tableID={table}&mode=1')
    assert plan()['revision']==revision
    check('split-table-by-region-count is idempotent for an already split table')
    while len(layout()['spans'])>1:
        assert json.loads(cli('merge-table','-t',table))['success']
    caught();converged([first_at])
    assert json.loads(cli('split-table-by-region-count','-t',table))['success']
    assert len(layout()['spans'])==len(initial['spans'])
    caught();converged([first_at])
    check('native Region split recreates actual PD-aligned ranges after repeated neighboring merges')
    second_at=first_at+1;second=spawn(second_at,c.run/'second')
    second_id=request('GET','/api/rust/dispatchers',at=second_at)['capture_id']
    assert json.loads(cli('move-split-table','-t',table,'-d',second_id))['success']
    assert all(r['capture']==second_id for r in layout()['spans'])
    c.sql(f'UPDATE {db}.t SET n=n+10; INSERT INTO {db}.t VALUES(80000,9)')
    caught();converged([first_at,second_at])
    check('move-split-table transfers every range to a real second capture and drains old SQL ownership')
    revision=plan()['revision']
    failed=json.loads(cli('move-split-table','-t',table,'-d','absent'))
    absent=request('POST','/api/v2/changefeeds/main/merge_table?tableID=-1',expected=400)
    assert absent['error_code']=='CDC:ErrTableIsNotFounded',absent
    assert not failed['success'] and plan()['revision']==revision
    request('PUT','/api/v2/changefeeds/main',dict(replica_config={}),expected=400)
    check('invalid capture and active configuration updates leave the durable layout unchanged')
    cli('pause')
    update=c.run/'update.toml'
    update.write_text(f'memory-quota=8388608\nenable-sync-point={"false" if c.is_mysql else "true"}\nsync-point-interval="30.5s"\n[scheduler]\nregion-threshold=2\nregion-count-per-span=2\n')
    cli('update','--config',update,'--no-confirm')
    model=request('GET','/api/v2/changefeeds/main')
    assert model['config']['filter']['rules']==[f'{db}.*'],model
    assert model['config']['enable_sync_point'] is (not c.is_mysql) and model['config']['sync_point_interval']==30500000000,model
    assert model['config']['scheduler']['region_threshold']==2,model
    assert model['config']['memory_quota']==8388608,model
    receipt['updated_config']=model['config']
    check('paused native TOML update retains omitted selection and sink fields and projects supported syncpoint and scheduler settings')
    cli('resume','--no-confirm');c.sql(f'UPDATE {db}.t SET n=n+100')
    caught();resumed=converged([first_at,second_at])
    for actor in resumed:
        key=f'/tidb/ticdc-rs/{c.cdc_cluster}/maintainers/'+hashlib.sha256(actor['role'].encode()).hexdigest()
        record=c.etcd_request('range',dict(key=c.encoded(key)))['kvs'][0]
        work=json.loads(c.base64.b64decode(record['value']))
        assert work['sorter']['memory_quota_bytes']==8388608,work['sorter']
    check('resumed SQL range workers apply the replaced memory budget and retain exact row contents')
    first.kill();first.wait(timeout=10);c.port=second_at
    c.wait(lambda:request('GET','/api/v2/status')['is_owner'],'coordinator failover',attempts=1200)
    c.wait(initialized,'replacement coordinator API initialization',attempts=1200)
    c.sql(f'INSERT INTO {db}.t VALUES(90000,10)');caught();converged([second_at])
    check('coordinator loss retains native layout identities and recovers all current SQL actors')
    if not c.is_mysql:
        def mapped():
            if c.sql("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='tidb_cdc' AND table_name='syncpoint_v1'",True)=='0':return False
            return int(c.sql("SELECT COUNT(*) FROM tidb_cdc.syncpoint_v1 WHERE changefeed='default/main'",True))>0
        c.wait(mapped,'replaced fractional syncpoint executes after coordinator failover',attempts=1200)
        receipt['syncpoint_mappings']=c.sql("SELECT primary_ts,secondary_ts FROM tidb_cdc.syncpoint_v1 WHERE changefeed='default/main' ORDER BY primary_ts",True)
        caught()
        check('the replaced TiDB fractional syncpoint configuration produces real durable snapshot mappings after failover')
    else:
        cli('pause')
        invalid=dict(model['config'],enable_sync_point=True)
        request('PUT','/api/v2/changefeeds/main',dict(replica_config=invalid),expected=400)
        assert request('GET','/api/v2/changefeeds/main')['config']['enable_sync_point'] is False
        check('a MySQL target rejects enabling TiDB snapshot syncpoints before persisting a configuration change')
    cli('remove')
    c.wait(lambda:not inventory([second_at]),'range registrations removed',attempts=1200)
    check('native feed removal retires every persistent range registration')
    receipt['completed']=True
finally:
    if not receipt['completed']:
        for query,name in [('SHOW ENGINE INNODB STATUS','innodb-status.txt')]:
            try:(c.run/name).write_text(c.sql(query,True))
            except Exception:pass
        try:
            dump=c.subprocess.run(['mysqldump','--protocol=tcp','-h127.0.0.1',f'-P{c.down_port}','-uroot',
                '--skip-lock-tables','--hex-blob','--databases','tidb_cdc',db],env=dict(os.environ,MYSQL_PWD='ticdc-rs-demo' if c.is_mysql else ''),capture_output=True,timeout=60)
            (c.run/'failure.sql').write_bytes(dump.stdout);(c.run/'failure-dump.stderr').write_bytes(dump.stderr)
            receipt['failure_dump_exit']=dump.returncode
        except Exception as error:receipt['failure_dump_error']=str(error)
    c.cleanup();target.stop()
    receipt['binary_unchanged']=sha(binary)==receipt['binary']['sha256']
    receipt['driver_unchanged']=sha(__file__)==receipt['driver']['sha256']
    receipt['owned_processes_stopped']=all(p.poll() is not None for p,_ in c.servers) and not target.cluster and target.proc is None and target.cid is None
    (c.run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Native Region verification:',c.run/'verification.json',flush=True)
