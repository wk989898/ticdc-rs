#!/usr/bin/env python3
"""Native TOML consistent feeds, redo CLI compatibility and SQL charset replay."""
from control_test import *
from s3_test import Storage

base.pop('SINK_URI', None)
base.pop('KAFKA_ROUTES_JSON', None)
base.update(SORTER_DIR=str(run/'sorter'))
db='native_redo_'+run.name.replace('.', '_').replace('-', '_')
remote='S3_TEST_ENDPOINT' in base
if remote:
    objects=Storage(base['S3_TEST_ENDPOINT'],base['S3_TEST_BUCKET'],base['AWS_ACCESS_KEY_ID'],base['AWS_SECRET_ACCESS_KEY'])
    # Native BR options need neither allow-http nor lowercase/hyphen keys.
    parsed=urllib.parse.urlsplit(objects.uri('native-redo/'+run.name))
    pairs=[(k.upper().replace('-', '_'),v) for k,v in urllib.parse.parse_qsl(parsed.query) if k!='allow-http']
    pairs += [('REGION','ignored-second-value'),('unused-option','ignored')]
    storage=urllib.parse.urlunsplit(parsed._replace(query=urllib.parse.urlencode(pairs)))
else:
    storage=base.get('REDO_LOCAL_SCHEME','file')+':'+(run/'archives').as_uri().split(':',1)[1]
receipts=[]

def command(*args, env=base):
    result=subprocess.run([str(root/'target/debug/ticdc-rs'),*args],env=env,text=True,capture_output=True,timeout=90)
    receipts.append(dict(args=list(args),code=result.returncode,stdout=result.stdout,stderr=result.stderr))
    assert result.returncode==0,(args,result.stdout,result.stderr,run)
    return result.stdout.strip()

def native(action, *args):
    return command('cli','changefeed',action,'--server',f'http://127.0.0.1:{port}','--changefeed-id','native',*args)

def barrier():
    return int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))

def delivered(id):
    ts=barrier()
    def ready():
        value=info(id)
        assert value['state']!='failed',value
        return value.get('checkpoint_tso',value.get('checkpoint_ts',0))>=ts
    wait(ready,f'{id} SQL delivery',attempts=1800)

def same(table, fields):
    query=f'SELECT {fields} FROM {db}.{table} ORDER BY 1'
    assert sql(query)==sql(query,True),(query,sql(query),sql(query,True),run)

def check(text):
    print(f'PASS: {label} native redo {"S3" if remote else base.get("REDO_LOCAL_SCHEME","file")} {text}',flush=True)

try:
    print(f'Native redo artifacts: {run}',flush=True)
    server=launch()
    cfg=run/'changefeed.toml'
    cfg.write_text(f'''case-sensitive=false
[filter]
rules=["{db.upper()}.A", "{db.upper()}.SKIP", "!{db.upper()}.SKIP"]
[consistent]
level="eventual"
storage={json.dumps(storage)}
compression={json.dumps(base.get('REDO_COMPRESSION','none'))}
flush-concurrency={int(base.get('REDO_FLUSH_CONCURRENCY','1'))}
''')
    result=native('create','--sink-uri='+base['DOWNSTREAM'],'--config='+str(cfg))
    assert result.startswith('Create changefeed successfully!\nID: native\nInfo: '),result
    initial=info('native')
    manifest=json.loads((run/'state/changefeeds.json').read_text())
    generation=manifest['feeds']['native']['generation']
    parts=urllib.parse.urlsplit(storage)
    suffix=f"/{manifest['controller_id']}/native/{generation}"
    archive=urllib.parse.urlunsplit(parts._replace(path=parts.path.rstrip('/')+suffix))
    sql(f'''CREATE DATABASE {db};
      CREATE TABLE {db}.a(id VARCHAR(32) CHARACTER SET gbk COLLATE gbk_bin PRIMARY KEY,
        country CHAR(32) CHARACTER SET gbk, note TEXT CHARACTER SET gbk,b BLOB,n DECIMAL(20,8));
      CREATE TABLE {db}.skip(id INT PRIMARY KEY);
      INSERT INTO {db}.skip VALUES(1);
      INSERT INTO {db}.a VALUES('测试','中国','你好,世界',X'c4e3bac300ff',123.12345678),('部署','美国','世界,你好',X'',-0.00000001)''')
    delivered('native')
    fields='HEX(CONVERT(id USING utf8mb4)),HEX(CONVERT(country USING utf8mb4)),HEX(CONVERT(note USING utf8mb4)),HEX(b),n'
    same('a',fields)
    assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name='skip'",True)=='0'
    check('TOML defaults, case-insensitive ordered filters and UTF-8 to GBK delivery preserve text, exact decimals and raw binary bytes')
    sql(f"UPDATE {db}.a SET id='开发',country='中国',note='再见',b=X'00ff' WHERE id='测试'; DELETE FROM {db}.a WHERE id='部署'")
    delivered('native');same('a',fields)
    native('pause')
    wait(lambda:info('native')['state']=='stopped','native pause')
    offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')
    text=command('redo','meta','--storage='+storage,'--tmp-dir='+str(run/'native-cache'),env=offline)
    parsed=re.fullmatch(r'checkpoint-ts:(\d+), resolved-ts:(\d+) version:1',text)
    assert parsed,text
    meta=json.loads(command('redo','meta','--storage',storage,'--format=json',env=offline))
    assert [int(parsed[1]),int(parsed[2])]==[meta['checkpoint'],meta['resolved']],meta
    check('storage-root discovery and native meta text agree with explicit JSON')
    assert command('redo','apply','--storage='+storage,'--sink-uri='+base['DOWNSTREAM'],'--enable-profiling=false','--tmp-dir='+str(run/'apply-cache'),env=offline).endswith('Apply redo log successfully')
    same('a',fields)
    check('native apply flags and success output work with unavailable source SQL and PD')
    stop(server,crash=True)
    server=launch()
    assert json.loads((run/'state/changefeeds.json').read_text())['feeds']['native']['generation']==generation
    assert info('native')['state']=='stopped'
    native('resume')
    sql(f"ALTER TABLE {db}.a ADD COLUMN extra INT DEFAULT 7; INSERT INTO {db}.a(id,country,n) VALUES('恢复','中国',1.00000001)")
    delivered('native');same('a',fields+',extra')
    native('pause');wait(lambda:info('native')['state']=='stopped','second native pause')
    check('paused manifest survives controller crash and resumes DDL/DML in the same archive generation')

    # Full-snapshot extension exercises the same UTF-8 representation as CDC,
    # including exact preimage matching for force-replicated keyless rows.
    sql(f'''CREATE TABLE {db}.snap(id INT,s VARCHAR(30) CHARACTER SET gbk,b BLOB);
      INSERT INTO {db}.snap VALUES(1,'中国',X'c4e3'),(1,'中国',X'c4e3')''')
    api('POST',body=dict(changefeed_id='snapshot',table=f'{db}.snap',
        replica_config=dict(force_replicate=True,consistent=dict(level='eventual',storage=storage,compression=base.get('REDO_COMPRESSION','none'),**{'flush-concurrency':int(base.get('REDO_FLUSH_CONCURRENCY','1'))}))),expected=201)
    delivered('snapshot');same('snap','id,HEX(CONVERT(s USING utf8mb4)),HEX(b)')
    sql(f"UPDATE {db}.snap SET s='开发' LIMIT 1; DELETE FROM {db}.snap WHERE s='中国' LIMIT 1")
    delivered('snapshot');same('snap','id,HEX(CONVERT(s USING utf8mb4)),HEX(b)')
    api('POST','/snapshot/pause')
    check('snapshot and CDC share UTF-8 text encoding and preserve duplicate keyless GBK preimages')
    before=sql(f'SELECT {fields},extra FROM {db}.a ORDER BY 1',True)
    native('remove')
    assert sql(f'SELECT {fields},extra FROM {db}.a ORDER BY 1',True)==before
    assert json.loads(command('redo','meta','--storage',archive,'--format=json',env=offline))['id']==meta['id']
    check('removal preserves user rows and the archived redo generation')
finally:
    (run/'commands.json').write_text(json.dumps(receipts,indent=2))
    cleanup()
