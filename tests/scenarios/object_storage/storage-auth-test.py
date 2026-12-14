#!/usr/bin/env python3
"""Real S3 authentication failures must fail without acknowledging source data."""
from control_test import *
from s3_test import Storage
base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)

store=Storage(os.environ['S3_TEST_ENDPOINT'],os.environ['S3_TEST_BUCKET'],os.environ['AWS_ACCESS_KEY_ID'],os.environ['AWS_SECRET_ACCESS_KEY'])
db='storage_auth_'+run.name.replace('.','_').replace('-','_')
good=dict(base);bad=dict(base,AWS_ACCESS_KEY_ID='invalid-storage-test-key',AWS_SECRET_ACCESS_KEY='invalid-storage-test-secret')
uri=store.uri('auth-data/'+run.name)+'&protocol=canal-json&content-compatible=true'
def check(text):print(f'PASS: {label} storage auth {text}',flush=True)
def caught():
    ts=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        state=info('auth');assert state['state']!='failed',state
        return state['snapshot_done'] and state['checkpoint_tso']>=ts
    wait(ready,'authenticated S3 capture')
try:
    print(f'Storage authentication artifacts: {run}',flush=True)
    sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.a(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {db}.a VALUES(1,7)')
    server=launch(env=bad)
    api('POST',body=dict(changefeed_id='auth',table=db+'.a',sink_uri=uri),expected=400)
    assert info('auth')['state']=='failed' and not metadata('auth')
    check('invalid AWS credentials fail before creating a source checkpoint')
    stop(server);server=launch(env=good);api('POST','/auth/resume');caught()
    before=int(metadata('auth'));baseline=info('auth')['rows_copied']
    assert baseline==1
    manifest=(run/'state/changefeeds.json').read_text()
    assert os.environ['AWS_SECRET_ACCESS_KEY'] not in manifest and 'invalid-storage-test-secret' not in manifest
    check('valid environment credentials resume the same durable dataset and are absent from URI/manifest bindings')
    stop(server);server=launch(env=bad);wait(lambda:info('auth')['state']=='failed','permanent S3 authentication error')
    assert int(metadata('auth'))==before and info('auth')['rows_copied']==baseline
    stop(server);sql(f'INSERT INTO {db}.a VALUES(2,9)');server=launch(env=good);api('POST','/auth/resume');caught()
    assert info('auth')['rows_copied']==baseline and int(metadata('auth'))>before
    messages=[]
    for path in store.objects(uri):
        if path.endswith('.index'):
            name=store.get(uri,path).decode().strip();prefix=path.rsplit('/meta/',1)[0]
            index=int(name.rsplit('_',1)[1].split('.')[0]);session=name.split('_')[1]
            for i in range(1,index+1):messages.extend(json.loads(v) for v in store.get(uri,prefix+f'/CDC_{session}_{i:020d}.json').split(b'\r\n') if v)
    assert any(m['data'][0]['id']=='2' for m in messages)
    api('DELETE','/auth')
    check('restart with invalid credentials preserves progress, and restoring credentials resumes the original snapshot baseline and CDC')
finally:cleanup()
