#!/usr/bin/env python3
"""Native Kafka EXCHANGE is one DDL, broadcast once per affected partition."""
from control_test import *
import base64,struct
base.pop('SINK_URI',None);base.pop('FORCE_REPLICATE',None)
is_pulsar=os.environ.get('EXCHANGE_BROKER_KIND')=='pulsar';kind='Pulsar' if is_pulsar else 'Kafka'
broker=os.environ['PULSAR_BROKER' if is_pulsar else 'KAFKA_BROKERS'];db='exchange_mq_'+run.name.replace('.','_').replace('-','_')+'_Mixed_É'
def check(protocol,text):print(f'PASS: {label} EXCHANGE {kind} {protocol} {text}',flush=True)
def caught(id):
    barrier=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def done():
        state=info(id);assert state['state']!='failed',state
        return state['snapshot_done'] and state['checkpoint_tso']>=barrier
    wait(done,id+' exchange watermark',attempts=1800)
def dump(topics,protocol):
    p=subprocess.run([str(root/('target/debug/examples/pulsar-dump' if is_pulsar else 'target/debug/examples/kafka-dump')),broker,','.join(topics)],text=True,capture_output=True,timeout=45);assert p.returncode==0,p.stderr
    records=[json.loads(line) for line in p.stdout.splitlines()];(run/('pulsar-raw.json' if is_pulsar else topics[0]+'-raw.json')).write_text(json.dumps(records,indent=2))
    rows=[];ddls=[];watermarks=[]
    for record in records:
        key,value=(b'' if is_pulsar else base64.b64decode(record['key'])),base64.b64decode(record['value']);where=(record['topic'],record['partition'])
        if protocol=='canal-json':
            m=json.loads(value)
            if m['isDdl']:ddls.append((*where,m['_tidb']['commitTs'],m['sql'],m['type']))
            elif m['type']=='TIDB_WATERMARK':watermarks.append((*where,m['_tidb']['watermarkTs']))
            else:rows.append((*where,m['_tidb']['commitTs'],m['table'],m['type'],int(m['data'][0]['n'])))
        else:
            assert struct.unpack('>Q',key[:8])[0]==1;key=key[8:]
            while key:
                nk,nv=struct.unpack('>Q',key[:8])[0],struct.unpack('>Q',value[:8])[0]
                k=json.loads(key[8:8+nk]);v=json.loads(value[8:8+nv]) if nv else None
                if k['t']==2:ddls.append((*where,k['ts'],v['q'],v['t']))
                elif k['t']==3:watermarks.append((*where,k['ts']))
                else:
                    kind='DELETE' if 'd' in v else 'UPDATE' if 'p' in v else 'INSERT';cols=v.get('u',v.get('d'));rows.append((*where,k['ts'],k['tbl'],kind,int(cols['n']['v'])))
                key,value=key[8+nk:],value[8+nv:]
    return rows,ddls,watermarks
try:
    print(f'EXCHANGE {kind} artifacts: {run}',flush=True);sql(f'CREATE DATABASE {db}');server=launch()
    for protocol in (['canal-json'] if is_pulsar else ['open-protocol','canal-json']):
        name=protocol.replace('-','_');pt,nt=db+'.'+name+'_PT_É',db+'.'+name+'_NT_É'
        sql(f"CREATE TABLE {pt}(id INT PRIMARY KEY,n INT) PARTITION BY RANGE(id)(PARTITION `P0_É` VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE); CREATE TABLE {nt} LIKE {pt}; ALTER TABLE {nt} REMOVE PARTITIONING; INSERT INTO {pt} VALUES(1,1),(20,20); INSERT INTO {nt} VALUES(2,2)")
        topic=('persistent://public/default/' if is_pulsar else '')+run.name.replace('.','_')+'_'+name;topics=[topic+'_pt',topic+'_nt']
        uri=(broker+'/'+topic if is_pulsar else f'kafka://{broker}/{topic}')+f'?protocol={protocol}&partition-num=3'+('&enable-tidb-extension=true' if protocol=='canal-json' else '')
        if is_pulsar:
            from pulsar_test import Broker
            admin=Broker(os.environ['PULSAR_ADMIN'])
            for t in [topic,*topics]:admin.create(t)
        routes=[dict(matcher=[pt],topic=topics[0]),dict(matcher=[nt],topic=topics[1])]
        api('POST',body=dict(changefeed_id=name,filter=dict(rules=[pt,nt]),sink_uri=uri,routes=routes),expected=201);caught(name)
        sql(f'ALTER TABLE {pt} EXCHANGE PARTITION `P0_É` WITH TABLE {nt}');caught(name)
        rows,ddls,watermarks=dump(topics,protocol);ex=[d for d in ddls if 'EXCHANGE PARTITION' in d[3]]
        assert len(ex)==6 and len({d[3] for d in ex})==1 and len({d[2] for d in ex})==1,ex
        assert ex[0][3]==f'ALTER TABLE `{db}`.`{pt.rsplit(".",1)[1]}` EXCHANGE PARTITION `P0_É` WITH TABLE `{db}`.`{nt.rsplit(".",1)[1]}`'
        assert {d[:2] for d in ex}=={(t,p) for t in topics for p in range(3)}
        assert all(d[4]==('QUERY' if protocol=='canal-json' else 42) for d in ex)
        ts=ex[0][2];assert not any(row[2]==ts for row in rows)
        assert all(max(w[2] for w in watermarks if w[:2]==(t,p))>=ts for t in topics for p in range(3))
        check(protocol,'one complete native query broadcasts once to each of six affected partitions, followed by watermarks and no invented DML')
        sql(f'UPDATE {pt} SET n=12 WHERE id=2; UPDATE {nt} SET n=11 WHERE id=1');caught(name)
        rows,_,_=dump(topics,protocol)
        assert any(r[3]==pt.rsplit('.',1)[1] and r[5]==12 for r in rows) and any(r[3]==nt.rsplit('.',1)[1] and r[5]==11 for r in rows)
        assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}'",True)=='0'
        check(protocol,'post-exchange row events follow both new physical identities and never create shadow SQL data')
        stop(server,crash=True);server=launch();caught(name);api('DELETE','/'+name)
        check(protocol,'durable catalog restart resumes both routes without repeating an already acknowledged exchange')
finally:cleanup()
