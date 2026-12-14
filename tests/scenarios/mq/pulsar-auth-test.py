#!/usr/bin/env python3
"""JWT is required by a private broker; only the environment name is persisted."""
from control_test import *
import base64

image=os.environ.get('PULSAR_IMAGE','registry-mirror.pingcap.net/apachepulsar/pulsar:3.3.0')
broker_port,admin_port=6652+offset,8082+offset
endpoint=f'pulsar://127.0.0.1:{broker_port}'
cid=None;token=None
stamp=run.name.replace('.','_').replace('-','_');db='auth_'+stamp

def check(text):print(f'PASS: {label} Pulsar auth {text}',flush=True)
def capture(table,credential=None,expect_failure=False):
    env=dict(base,TABLE=f'{db}.{table}',SNAPSHOT='1',SORTER_DIR=str(run/'sorter'),SINK_URI=endpoint+f'/{stamp}_{table}?enable-tidb-extension=true&auth-token-env=PULSAR_TEST_AUTH_TOKEN')
    env.pop('PULSAR_TEST_AUTH_TOKEN',None)
    if credential is None:env['SINK_URI']=endpoint+f'/{stamp}_{table}?enable-tidb-extension=true'
    if credential is not None:env['PULSAR_TEST_AUTH_TOKEN']=credential
    log=open(run/f'capture-{len(servers)}.log','w')
    proc=subprocess.Popen([str(root/'target/debug/ticdc-rs')],env=env,stdout=log,stderr=log);servers.append((proc,log))
    if expect_failure:
        assert proc.wait(timeout=30)!=0
        text=Path(log.name).read_text();assert token not in text
        assert sql(f"SELECT COUNT(*) FROM tidb_cdc.checkpoints WHERE feed LIKE '%:{db}.{table}'",True)=='0'
    return proc

def frontier(table):return sql(f"SELECT ts FROM tidb_cdc.checkpoints WHERE feed LIKE '%:{db}.{table}'",True)
def caught(proc,table):
    ts=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        assert proc.poll() is None,run
        value=frontier(table)
        # The initialized snapshot TSO can exceed a barrier taken just after
        # Popen, before the worker has copied its first row.
        return value and int(value)>=ts and sql(f"SELECT COUNT(*) FROM tidb_cdc.snapshots WHERE feed LIKE '%:{db}.{table}' AND done=1",True)=='1'
    wait(ready,'authenticated Pulsar capture')

try:
    print(f'Pulsar authentication artifacts: {run}',flush=True)
    command='''set -e
bin/pulsar tokens create-secret-key --output /tmp/pulsar-test.key
bin/pulsar tokens create --secret-key file:///tmp/pulsar-test.key --subject ticdc-rs-test > /tmp/pulsar-test.jwt
pulsar_test_token=$(cat /tmp/pulsar-test.jwt)
export PULSAR_PREFIX_brokerClientAuthenticationPlugin=org.apache.pulsar.client.impl.auth.AuthenticationToken
export PULSAR_PREFIX_brokerClientAuthenticationParameters="token:$pulsar_test_token"
bin/apply-config-from-env.py conf/standalone.conf >/dev/null
exec bin/pulsar standalone --no-functions-worker
'''
    args=['docker','run','-d',f'-p127.0.0.1:{broker_port}:{broker_port}',f'-p127.0.0.1:{admin_port}:{admin_port}',
        '-e',f'PULSAR_PREFIX_brokerServicePort={broker_port}','-e',f'PULSAR_PREFIX_webServicePort={admin_port}',
        '-e','PULSAR_PREFIX_advertisedAddress=127.0.0.1','-e','PULSAR_PREFIX_authenticationEnabled=true','-e','PULSAR_PREFIX_authorizationEnabled=false',
        '-e','PULSAR_PREFIX_authenticationProviders=org.apache.pulsar.broker.authentication.AuthenticationProviderToken','-e','PULSAR_PREFIX_tokenSecretKey=file:///tmp/pulsar-test.key',
        '-e','PULSAR_PREFIX_superUserRoles=ticdc-rs-test','-e','PULSAR_PREFIX_defaultRetentionTimeInMinutes=60','-e','PULSAR_PREFIX_defaultRetentionSizeInMB=64',
        '-e','PULSAR_MEM=-Xms256m -Xmx512m -XX:MaxDirectMemorySize=512m','-e','JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=4',
        '--entrypoint','/bin/bash',image,'-c',command]
    cid=subprocess.run(args,text=True,capture_output=True,check=True).stdout.strip()
    def ready():
        global token
        assert subprocess.check_output(['docker','inspect','-f','{{.State.Running}}',cid],text=True).strip()=='true',run
        if token is None:
            result=subprocess.run(['docker','exec',cid,'cat','/tmp/pulsar-test.jwt'],text=True,capture_output=True)
            if result.returncode or not result.stdout.strip():return False
            token=result.stdout.strip()
        request=urllib.request.Request(f'http://127.0.0.1:{admin_port}/admin/v2/clusters',headers={'Authorization':'Bearer '+token})
        try:
            with urllib.request.urlopen(request,timeout=1) as response:return response.status==200
        except (OSError,TimeoutError):return False
    wait(ready,'authenticated broker startup',attempts=1200)
    def admin(method,path,body=None):
        request=urllib.request.Request(f'http://127.0.0.1:{admin_port}'+path,method=method,data=None if body is None else json.dumps(body).encode(),headers={'Authorization':'Bearer '+token,'Content-Type':'application/json'})
        try:response=urllib.request.urlopen(request,timeout=15)
        except urllib.error.HTTPError as error:response=error
        payload=response.read();assert response.status in (200,204,409),(method,path,response.status,payload)
    admin('PUT','/admin/v2/clusters/standalone',dict(serviceUrl=f'http://127.0.0.1:{admin_port}',brokerServiceUrl=endpoint))
    admin('PUT','/admin/v2/tenants/public',dict(allowedClusters=['standalone'],adminRoles=['ticdc-rs-test']))
    admin('PUT','/admin/v2/namespaces/public/default',{})
    admin('POST','/admin/v2/namespaces/public/default/retention',dict(retentionTimeInMinutes=60,retentionSizeInMB=64))
    sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.missing(id INT PRIMARY KEY CLUSTERED,n INT); CREATE TABLE {db}.bad LIKE {db}.missing; CREATE TABLE {db}.good LIKE {db}.missing; INSERT INTO {db}.good VALUES(1,7)')
    capture('missing',expect_failure=True);capture('bad','invalid-test-token',expect_failure=True)
    check('missing and invalid JWT credentials fail before creating a source checkpoint')
    proc=capture('good',token);caught(proc,'good')
    binding=sql(f"SELECT config_json FROM tidb_cdc.sink_bindings WHERE feed LIKE '%:{db}.good'",True)
    assert 'PULSAR_TEST_AUTH_TOKEN' in binding and token not in binding
    old=frontier('good');stop(proc)
    env=dict(base,PULSAR_TEST_AUTH_TOKEN=token)
    result=subprocess.run([str(root/'target/debug/examples/pulsar-dump'),endpoint,'persistent://public/default/'+stamp+'_good'],env=env,text=True,capture_output=True,timeout=45)
    assert result.returncode==0,result.stderr
    (run/'snapshot-messages.jsonl').write_text(result.stdout)
    records=[json.loads(base64.b64decode(json.loads(line)['value'])) for line in result.stdout.splitlines()]
    assert any(m['type']=='INSERT' and m['data'][0]['id']=='1' for m in records)
    check('valid JWT capture and raw replay succeed while durable sink binding stores only the environment variable name')
    env=dict(base,PULSAR_TEST_AUTH_TOKEN='invalid-test-token',TABLE=f'{db}.good',SINK_URI=endpoint+f'/{stamp}_good?enable-tidb-extension=true&auth-token-env=PULSAR_TEST_AUTH_TOKEN')
    log=open(run/'restart-invalid.log','w');failed=subprocess.Popen([str(root/'target/debug/ticdc-rs')],env=env,stdout=log,stderr=log);servers.append((failed,log))
    assert failed.wait(timeout=30)!=0 and frontier('good')==old
    sql(f'INSERT INTO {db}.good VALUES(2,9)')
    proc=capture('good',token);caught(proc,'good');stop(proc)
    assert int(frontier('good'))>int(old)
    check('credential replacement leaves the original checkpoint unchanged on failure and resumes the same feed after restoring a valid JWT')
    sql(f'CREATE TABLE {db}.managed(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {db}.managed VALUES(1,7)')
    good_env=dict(base,PULSAR_TEST_AUTH_TOKEN=token);bad_env=dict(base,PULSAR_TEST_AUTH_TOKEN='invalid-test-token')
    server=launch(env=good_env)
    sink_uri=endpoint+f'/{stamp}_managed?enable-tidb-extension=true&auth-token-env=PULSAR_TEST_AUTH_TOKEN'
    api('POST',body=dict(changefeed_id='auth',table=f'{db}.managed',sink_uri=sink_uri),expected=201)
    def caught_managed():
        ts=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
        def done():
            state=info('auth');assert state['state']!='failed',state
            return state['snapshot_done'] and state['checkpoint_tso']>=ts
        wait(done,'managed authenticated capture')
    caught_managed();old=metadata('auth');baseline=info('auth')['rows_copied'];stop(server)
    assert token not in (run/'state/changefeeds.json').read_text()
    server=launch(env=bad_env);wait(lambda:info('auth')['state']=='failed','structured authentication failure')
    assert metadata('auth')==old and info('auth')['rows_copied']==baseline
    stop(server);sql(f'INSERT INTO {db}.managed VALUES(2,9)')
    server=launch(env=good_env);api('POST','/auth/resume');caught_managed()
    assert int(metadata('auth'))>int(old) and info('auth')['rows_copied']==baseline
    api('DELETE','/auth')
    check('managed restart with invalid JWT enters failed without moving progress, then resumes the original baseline after credentials recover')
finally:
    cleanup()
    if cid:
        result=subprocess.run(['docker','logs',cid],text=True,capture_output=True)
        text=result.stdout+result.stderr
        if token:text=text.replace(token,'[test JWT redacted]')
        (run/'broker.log').write_text(text)
        subprocess.run(['docker','rm','-f',cid],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
