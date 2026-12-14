#!/usr/bin/env python3
"""Exercise real REST/CLI operations, durable state, and independent CDC workers."""
import concurrent.futures
import base64
import json
import http.client
import os
import re
from pathlib import Path
import signal
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

root = Path(__file__).resolve().parents[3]
offset = int(os.environ.get('PORT_OFFSET', '0'))
is_mysql = os.environ.get('SERVER_MYSQL') == '1'
label = 'MySQL' if is_mysql else 'TiDB'
stem = os.environ.get('SERVER_TEST_STEM', 'mysql_ctl' if is_mysql else 'ctl')
up_port, down_port = 4000 + offset, (13306 if is_mysql else 4001) + offset
port = (8302 if is_mysql else 8300) + offset
run = Path(tempfile.mkdtemp(prefix=os.environ.get('CONTROL_TEST_KIND','server')+'.', dir=root / '.demo'))
cdc_cluster = 'rust-' + re.sub(r'[^A-Za-z0-9]+', '-', run.name).strip('-')
base = os.environ.copy()
base.pop('MQ_ROUTES_JSON', None)
base.update(UPSTREAM=f'mysql://root@127.0.0.1:{up_port}',
            DOWNSTREAM=f'mysql://root:{"ticdc-rs-demo" if is_mysql else ""}@127.0.0.1:{down_port}',
            PD=f'http://127.0.0.1:{2379 + offset}', STATUS=f'http://127.0.0.1:{10080 + offset}')
servers, locks, lock_connections = [], [], []

def sql(query, downstream=False, timeout=30):
    env = os.environ.copy()
    env['MYSQL_PWD'] = 'ticdc-rs-demo' if downstream and is_mysql else ''
    result = subprocess.run(['mysql', '--default-character-set=utf8mb4', '--protocol=tcp',
        '-h127.0.0.1', f'-P{down_port if downstream else up_port}', '-uroot', '-NB', '-e', query],
        env=env, text=True, capture_output=True, timeout=timeout)
    assert result.returncode == 0, f'{query}\n{result.stderr}'
    return result.stdout.strip()

def api(method, path='', body=None, expected=200, at=port):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(f'http://127.0.0.1:{at}/api/rust/changefeeds{path}',
        data=data, method=method, headers={'Content-Type': 'application/json'})
    try:
        response = urllib.request.urlopen(request, timeout=45)
    except urllib.error.HTTPError as error:
        response = error
    result = json.loads(response.read())
    assert response.code == expected, (method, path, response.code, result)
    return result

def wait(check, description, attempts=600):
    for _ in range(attempts):
        if check():
            return
        time.sleep(.1)
    raise AssertionError(f'timed out: {description}')

def settle_preflight_visibility(at=port):
    """Observe the zero snapshot after both native-style caches can refresh.

    The etcd saved point, PD global point and cache's initial zero grace are
    separate states. Do not infer visibility from the PD global point alone.
    """
    def probe(url):
        request = urllib.request.Request(url + '/api/v2/get_all_tables', data=b'{}',
            headers={'Content-Type':'application/json'})
        try:
            response = urllib.request.urlopen(request, timeout=10)
        except urllib.error.HTTPError as error:
            response = error
        value = json.load(response)
        assert response.code in [200,500], (response.code,value)
        if response.code == 200:
            assert value == {}, value
        else:
            assert value['error_code'] == 'CDC:ErrMetaListDatabases', value
        return response.code
    local = f'http://127.0.0.1:{at}'
    return probe(local)

def passed(description):
    print(f'PASS: {label} control plane {description}', flush=True)

def launch(directory=run / 'state', at=port, expect_success=True, env=base, cluster_id=None,
           binary=root / 'target/debug/ticdc-rs', log_level='info'):
    cluster_id = cluster_id or cdc_cluster
    log = open(run / f'server-{len(servers)}.log', 'a')
    proc = subprocess.Popen([str(binary), 'server', '--listen',
        f'127.0.0.1:{at}', '--data-dir', str(directory), '--cluster-id', cluster_id,
        '--log-level', log_level], env=env, stdout=log, stderr=log)
    servers.append((proc, log))
    if expect_success:
        def ready():
            assert proc.poll() is None, log.name
            try:
                with urllib.request.urlopen(f'http://127.0.0.1:{at}/api/v2/status', timeout=1) as response:
                    status = json.load(response)
                    return status['is_owner'] and status['pid'] == proc.pid
            except (urllib.error.URLError, TimeoutError):
                return False
        wait(ready, 'server startup')
    else:
        assert proc.wait(timeout=15) != 0
    return proc

def transaction_planned(ts):
    marker = f"SQL transaction planned commit_ts={ts}"
    for process, output in servers:
        if process.poll() is None:
            with open(output.name, errors="replace") as log:
                if any(line.rstrip().endswith(marker) for line in log):
                    return True
    return False


def stop(proc, crash=False):
    proc.send_signal(signal.SIGKILL if crash else signal.SIGTERM)
    code = proc.wait(timeout=45)
    assert code == (-signal.SIGKILL if crash else 0), (code, run)

def info(id):
    return api('GET', f'/{id}')

def cli(action, id=None, *options):
    args=[str(root/'target/debug/ticdc-rs'),'cli','changefeed',action,'--server',f'http://127.0.0.1:{port}']
    if id is not None: args.extend(['--changefeed-id',id])
    args.extend(options)
    result=subprocess.run(args,env=base,text=True,capture_output=True,timeout=45)
    assert result.returncode==0,result.stderr
    if action in {'pause', 'resume', 'remove'}:
        return result.stdout
    return json.loads(result.stdout)

def key(id):
    manifest = json.loads((run / 'state/changefeeds.json').read_text())
    return f"{manifest['binding']['cluster_id']}:managed:{manifest['controller_id']}:{id}"

def etcd_request(operation, value):
    request = urllib.request.Request(base['PD'] + '/v3/kv/' + operation,
        data=json.dumps(value).encode(), headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.load(response)

def encoded(value):
    return base64.b64encode(value.encode() if isinstance(value, str) else value).decode()

def shared_record(directory=run / 'state'):
    manifest = json.loads((directory / 'changefeeds.json').read_text())
    binding = manifest['binding']
    path = f"/tidb/ticdc-rs/{binding['cdc_cluster_id']}/manifest/{binding['cluster_id']}"
    values = etcd_request('range', {'key':encoded(path)}).get('kvs', [])
    assert len(values) == 1, (path, values)
    return path, values[0]

def gc_scope(directory=run / 'state'):
    manifest=json.loads((directory/'changefeeds.json').read_text())
    cluster_id=manifest['binding']['cdc_cluster_id']
    prefix=f'/tidb/cdc/{cluster_id}/__cdc_meta__/owner'
    response=etcd_request('range',dict(key=encoded(prefix),
        range_end=encoded(prefix[:-1]+chr(ord(prefix[-1])+1))))
    owners=response.get('kvs',[])
    assert len(owners)==1,(cluster_id,owners)
    _,record=shared_record(directory)
    return dict(group=int(response['header']['cluster_id']),
        owner=int(owners[0]['create_revision']),revision=int(record['mod_revision']))

def gc_points(feed,points=None,scope=None,prefix=False):
    """Match the exact active owner, never a leftover lease from its predecessor."""
    scope=gc_scope() if scope is None else scope
    if points is None:
        with urllib.request.urlopen(base['PD']+'/pd/api/v1/gc/safepoint',timeout=5) as response:
            points=json.load(response)['service_gc_safe_points']
    selected=[]
    for point in points:
        service=point['service_id']
        if not service.startswith('ticdc-rs:') or ':owner:' not in service:continue
        other,numbers=service[len('ticdc-rs:'):].rsplit(':owner:',1)
        if not (other.startswith(feed) if prefix else other==feed):continue
        values=numbers.split(':')
        if len(values)!=3:continue
        group,owner,revision=(int(value,16) for value in values)
        if group==scope['group'] and owner==scope['owner'] and 0<revision<=scope['revision']:
            selected.append(point)
    return selected

def gc_point(feed):
    found=[]
    def present():
        found[:]=gc_points(feed)
        return bool(found)
    wait(present,'current-owner GC protection for '+feed)
    return max(found,key=lambda p:int(p['service_id'].rsplit(':',1)[1],16))

def replace_manifest(value, directory=run / 'state'):
    """Offline fixture mutation of authoritative metadata, with CAS and no owner."""
    path, record = shared_record(directory)
    binding = value['binding']
    prefix = f"/tidb/cdc/{binding['cdc_cluster_id']}/__cdc_meta__/owner"
    def replace():
        result = etcd_request('txn', {
            'compare':[{'key':encoded(path),'target':'MOD','mod_revision':record['mod_revision']},
                {'key':encoded(prefix),'range_end':encoded(prefix[:-1] + chr(ord(prefix[-1])+1)),
                    'target':'CREATE','create_revision':'0'}],
            'success':[{'request_put':{'key':encoded(path),'value':encoded(json.dumps(value))}}]})
        return result.get('succeeded', False)
    wait(replace, 'offline shared manifest fixture update', attempts=200)
    (directory / 'changefeeds.json').write_text(json.dumps(value))

def metadata(id, field='ts', table='checkpoints'):
    return sql(f"SELECT {field} FROM tidb_cdc.{table} WHERE feed='{key(id)}'", True)

def equal(id, table, columns='id,n', description=None):
    barrier = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def caught_up():
        state = info(id)
        assert state['state'] != 'failed', state
        return state['snapshot_done'] and state['checkpoint_tso'] >= barrier
    wait(caught_up, f'{id} checkpoint barrier')
    query = f'SELECT {columns} FROM {table} ORDER BY id'
    expected, actual = sql(query), sql(query, True)
    assert expected == actual, (expected, actual, run)
    if description:
        passed(description)

def read_lock(table):
    log = open(run/f'table-lock-{len(locks)}.log','w+')
    env = os.environ.copy(); env['MYSQL_PWD']='ticdc-rs-demo'
    proc = subprocess.Popen(['mysql','--unbuffered','--protocol=tcp','-h127.0.0.1',f'-P{down_port}',
        '-uroot','-NB','-e',f'SELECT CONNECTION_ID(); LOCK TABLES {table} READ; SELECT SLEEP(120)'],
        env=env,stdout=log,stderr=log)
    locks.append((proc,log))
    def locked():
        log.seek(0); first=log.readline().strip()
        return first.isdigit() and sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={first} AND INFO='SELECT SLEEP(120)'",True)=='1'
    wait(locked,'MySQL metadata read lock')
    log.seek(0); connection=int(log.readline())
    lock_connections.append(connection)
    return connection,proc

def unlock(connection,proc):
    sql(f'KILL CONNECTION {connection}',True)
    lock_connections.remove(connection)
    proc.wait(timeout=15)

def desired(id, value):
    return json.loads((run/'state/changefeeds.json').read_text())['feeds'][id]['state'] == value

def abandoned_request(pool, method, path):
    request=pool.submit(api,method,path)
    wait(lambda: desired(path.split('/')[1], 'removing' if method=='DELETE' else 'stopped'),'durable requested state')
    assert not request.done()
    return request

def disconnected(request):
    try:
        request.result(timeout=10)
        raise AssertionError('request returned success before the process crash')
    except (urllib.error.URLError,ConnectionError,http.client.RemoteDisconnected):
        pass


def cleanup():
    for connection in lock_connections:
        try: sql(f'KILL CONNECTION {connection}',True)
        except Exception: pass
    for proc,log in servers:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc.kill(); proc.wait(timeout=10)
        log.close()
    for proc,log in locks:
        if proc.poll() is None:
            proc.kill();proc.wait(timeout=10)
        log.close()
