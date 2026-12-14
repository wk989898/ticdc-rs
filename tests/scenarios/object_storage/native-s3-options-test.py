#!/usr/bin/env python3
"""Native S3 credentials, region checks, write attributes and cache migration."""
from control_test import *
from s3_test import Storage

objects=Storage(base['S3_TEST_ENDPOINT'],base['S3_TEST_BUCKET'],base['AWS_ACCESS_KEY_ID'],base['AWS_SECRET_ACCESS_KEY'])
db='native_s3_'+re.sub('[^A-Za-z0-9]','_',run.name)
base.pop('SINK_URI',None)
base.update(SNAPSHOT='1',SORTER_DIR=str(run/'sorter'),REDO_CACHE_DIR=str(run/'cache'))
parts=urllib.parse.urlsplit(objects.uri('native-options/'+run.name))
pairs=[(k,v) for k,v in urllib.parse.parse_qsl(parts.query) if k not in ['allow-http','region']]
pairs += [('access_key',base['AWS_ACCESS_KEY_ID']),('secret_access_key',base['AWS_SECRET_ACCESS_KEY']),('storage-class','REDUCED_REDUNDANCY')]
uri=urllib.parse.urlunsplit(parts._replace(query=urllib.parse.urlencode(pairs)))
bad=dict(base,AWS_ACCESS_KEY_ID='incorrect-environment-key',AWS_SECRET_ACCESS_KEY='incorrect-environment-secret',AWS_SESSION_TOKEN='unrelated-environment-token',AWS_REGION='eu-west-3',AWS_DEFAULT_REGION='eu-west-3',AWS_WEB_IDENTITY_TOKEN_FILE='/dev/null',AWS_ROLE_ARN='invalid-environment-role')
offline=dict(bad,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')
checks=[]

def check(text):
    checks.append(text);print(f'PASS: {label} native S3 options {text}',flush=True)

def command(*args,env=offline,success=True):
    p=subprocess.run([str(root/'target/debug/ticdc-rs'),*args],env=env,text=True,capture_output=True,timeout=90)
    assert (p.returncode==0)==success,(args[0:2],p.returncode,p.stdout,p.stderr,run)
    return p

def meta(storage=uri,env=offline):
    return json.loads(command('redo','meta','--storage',storage,'--format=json',env=env).stdout)

try:
    print(f'Native S3 options artifacts: {run}',flush=True)
    sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.t(id INT PRIMARY KEY,n DECIMAL(20,8),b BLOB); INSERT INTO {db}.t VALUES(1,123.12345678,X\'00ff\')')
    output=open(run/'capture.log','w')
    proc=subprocess.Popen([str(root/'target/debug/ticdc-rs'),'redo','capture','--storage',uri,'--filter',db+'.t','--no-apply'],env=bad,stdout=output,stderr=output)
    servers.append((proc,output))
    barrier=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        assert proc.poll() is None,(proc.returncode,run)
        try:
            m=meta();return m['capture']['snapshot_done'] and m['resolved']>=barrier
        except AssertionError:return False
    wait(ready,'native URI static credentials capture',attempts=1200)
    stop(proc)
    check('URI static credentials override wrong environment credentials, region, token and web identity while HTTP needs no extra option')
    before=objects.get(uri,'_ticdc_rs/control.json')
    p=urllib.parse.urlsplit(uri)
    wrong=urllib.parse.urlunsplit(p._replace(query=p.query+'&region=ap-south-1'))
    failure=command('redo','meta','--storage',wrong,success=False)
    assert 'S3 bucket and configured region differ' in failure.stderr,failure.stderr
    assert objects.get(uri,'_ticdc_rs/control.json')==before
    check('bucket region mismatch fails before changing remote publication state')
    names=objects.objects(uri)
    assert any(name.endswith('.log') for name in names),names
    for name in names:
        result=objects.s3.head_object(Bucket=objects.bucket,Key=objects.key(uri,name))
        assert result.get('StorageClass')=='REDUCED_REDUNDANCY',(name,result)
    check('configured storage-class reaches redo data, index, metadata and conditional control-object writes')
    command('redo','apply','--storage',uri,'--sink-uri',base['DOWNSTREAM'],'--enable-profiling=false')
    query=f'SELECT id,n,HEX(b) FROM {db}.t ORDER BY id'
    assert sql(query)==sql(query,True)
    markers=list((run/'cache').rglob('remote.json'))
    assert markers and all(p.read_text().startswith('sha256:') for p in markers),markers
    assert all(base['AWS_SECRET_ACCESS_KEY'] not in p.read_text() for p in markers)
    check('offline apply preserves exact SQL values and writes credential-free cache bindings')
    env_pairs=[(k,v) for k,v in pairs if k not in ['access_key','secret_access_key']]
    env_uri=urllib.parse.urlunsplit(parts._replace(query=urllib.parse.urlencode(env_pairs)))
    env_good=dict(base,UPSTREAM=offline['UPSTREAM'],PD=offline['PD'],STATUS=offline['STATUS'])
    command('redo','apply','--storage',env_uri,'--sink-uri',base['DOWNSTREAM'],'--enable-profiling=false',env=env_good)
    import hashlib
    marker=run/'cache'/hashlib.sha256(env_uri.encode()).hexdigest()/'remote.json'
    marker.write_text(env_uri)
    command('redo','apply','--storage',env_uri,'--sink-uri',base['DOWNSTREAM'],'--enable-profiling=false',env=env_good)
    assert sql(query)==sql(query,True)
    check('existing raw-URI cache markers remain usable without resetting archive or SQL progress')
finally:
    cleanup()
    (run/'verification.json').write_text(json.dumps(dict(checks=checks,completed=len(checks)==5),indent=2)+'\n')
