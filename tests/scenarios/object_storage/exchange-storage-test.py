#!/usr/bin/env python3
"""One native EXCHANGE query and both schema versions in an actual S3 sink."""
from control_test import *
from s3_test import Storage
import re,zlib
base.pop('SINK_URI',None);base.pop('FORCE_REPLICATE',None)
store=Storage(os.environ['S3_TEST_ENDPOINT'],os.environ['S3_TEST_BUCKET'],os.environ['AWS_ACCESS_KEY_ID'],os.environ['AWS_SECRET_ACCESS_KEY'])
db='exchange_storage_'+run.name.replace('.','_').replace('-','_')+'_Mixed_É';uri=store.uri('exchange-storage/'+run.name)+'&protocol=canal-json&file-size=1024'
def check(text):print(f'PASS: {label} EXCHANGE storage {text}',flush=True)
def caught():
    barrier=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def done():
        state=info('exchange');assert state['state']!='failed',state
        return state['snapshot_done'] and state['checkpoint_tso']>=barrier
    wait(done,'exchange S3 metadata barrier',attempts=1800)
def schemas():
    result=[];paths=[]
    for path in store.objects(uri):
        if not re.search(r'/meta/schema_\d+_\d{10}\.json$',path):continue
        data=store.get(uri,path);v=json.loads(data)
        payload=dict(Table=v['Table'],Schema=v['Schema'],Version=0,TableColumns=sorted(v['TableColumns'],key=lambda c:c['ColumnName']),TableColumnsTotal=v['TableColumnsTotal'])
        raw=json.dumps(payload,indent=4,ensure_ascii=False,separators=(',',': ')).replace('&','\\u0026').replace('<','\\u003c').replace('>','\\u003e').replace('\u2028','\\u2028').replace('\u2029','\\u2029').encode()
        assert zlib.crc32(raw)==int(path.rsplit('_',1)[1][:-5]),path
        local=run/'schema'/path;local.parent.mkdir(parents=True,exist_ok=True);local.write_bytes(data);paths.append(str(local));result.append(v)
    if os.environ.get('STORAGE_INSPECTOR_BINARY') and paths:
        p=subprocess.run([os.environ['STORAGE_INSPECTOR_BINARY'],*paths],text=True,capture_output=True,timeout=45);assert p.returncode==0,p.stderr
        (run/'native-schema-inspector.log').write_text(p.stdout+p.stderr)
    return result
def rows():
    result=[]
    for index in store.objects(uri):
        if not index.endswith('.index'):continue
        name=store.get(uri,index).decode().strip();m=re.fullmatch(r'CDC_([a-f0-9]{32})_(\d+)\.json',name);assert m,name
        directory=index.rsplit('/meta/',1)[0]
        for n in range(1,int(m[2])+1):
            path=directory+f'/CDC_{m[1]}_{n:020d}.json'
            result.extend(json.loads(v) for v in store.get(uri,path).split(b'\r\n') if v)
    return result
try:
    print(f'EXCHANGE storage artifacts: {run}',flush=True);pt,nt=db+'.PT_É',db+'.NT_É'
    sql(f'CREATE DATABASE {db}; CREATE TABLE {pt}(id INT PRIMARY KEY,n INT) PARTITION BY RANGE(id)(PARTITION `P0_É` VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE); CREATE TABLE {nt} LIKE {pt}; ALTER TABLE {nt} REMOVE PARTITIONING; INSERT INTO {pt} VALUES(1,1),(20,20); INSERT INTO {nt} VALUES(2,2)')
    server=launch();api('POST',body=dict(changefeed_id='exchange',filter=dict(rules=[pt,nt]),sink_uri=uri),expected=201);caught()
    sql(f'ALTER TABLE {pt} EXCHANGE PARTITION `P0_É` WITH TABLE {nt}');caught()
    ss=schemas();ddl=[v for v in ss if v['Type']==42 and v['Query']];assert len(ddl)==1,ddl
    assert ddl[0]['Query']==f'ALTER TABLE `{db}`.`PT_É` EXCHANGE PARTITION `P0_É` WITH TABLE `{db}`.`NT_É`'
    ts=ddl[0]['TableVersion'];same=[v for v in ss if v['TableVersion']==ts];assert len(same)==2 and {v['Table'] for v in same}=={'PT_É','NT_É'}
    assert sum(bool(v['Query']) for v in same)==1 and all(v['Type'] in [0,42] for v in same)
    assert json.loads(store.get(uri,'metadata'))['checkpoint-ts']>=ts
    assert all(v['_tidb']['commitTs']!=ts for v in rows())
    check('one native EXCHANGE query and two independently checksummed schema files publish at the same acknowledged barrier without invented DML')
    sql(f'UPDATE {pt} SET n=12 WHERE id=2; UPDATE {nt} SET n=11 WHERE id=1');caught();rr=rows()
    assert any(v['table']=='PT_É' and v['data'][0]['n']=='12' for v in rr) and any(v['table']=='NT_É' and v['data'][0]['n']=='11' for v in rr)
    assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}'",True)=='0'
    check('new physical subscriptions publish both post-exchange row streams before public metadata and create no SQL shadow tables')
    stop(server,crash=True);server=launch();caught();assert len([v for v in schemas() if v['Type']==42 and v['Query']])==1
    api('DELETE','/exchange');check('restart preserves both schema versions and cannot duplicate the acknowledged native exchange query')
finally:cleanup()
