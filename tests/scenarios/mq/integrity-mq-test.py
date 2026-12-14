#!/usr/bin/env python3
"""Real CDC checksum faults must not become MQ data or resolved acknowledgements."""
from integrity_test import *
base.pop('SINK_URI',None);base.pop('FORCE_REPLICATE',None)
broker=os.environ['KAFKA_BROKERS'];db='crc_mq_'+run.name.replace('.','_').replace('-','_')
old_setting=sql('SELECT @@global.tidb_enable_row_level_checksum')
def check(protocol,text):print(f'PASS: {label} integrity Kafka {protocol} {text}',flush=True)
def dump(topic,protocol):
    p=subprocess.run([str(root/'target/debug/examples/kafka-dump'),broker,topic],text=True,capture_output=True,timeout=40);assert p.returncode==0,p.stderr
    records=[json.loads(v) for v in p.stdout.splitlines()];(run/(topic+'-raw.json')).write_text(json.dumps(records,indent=2))
    rows=[];watermarks=[]
    for record in records:
        key,value=base64.b64decode(record['key']),base64.b64decode(record['value'])
        if protocol=='canal-json':
            message=json.loads(value)
            if message['type']=='TIDB_WATERMARK':watermarks.append(message['_tidb']['watermarkTs'])
            elif message['type'] in ['INSERT','UPDATE','DELETE']:rows.append((message['type'],int(message['data'][0]['n'])))
        else:
            assert struct.unpack('>Q',key[:8])[0]==1;key=key[8:]
            while key:
                nk,nv=struct.unpack('>Q',key[:8])[0],struct.unpack('>Q',value[:8])[0]
                k=json.loads(key[8:8+nk]);v=json.loads(value[8:8+nv]) if nv else None
                if k['t']==3:watermarks.append(k['ts'])
                elif k['t']==1:
                    kind='DELETE' if 'd' in v else 'UPDATE' if 'p' in v else 'INSERT';data=v.get('u',v.get('d'));rows.append((kind,int(data['n']['v'])))
                key,value=key[8+nk:],value[8+nv:]
    return rows,watermarks
try:
    print(f'Row integrity Kafka artifacts: {run}',flush=True)
    sql(f'SET GLOBAL tidb_enable_row_level_checksum=ON; CREATE DATABASE {db}')
    proxy=Proxy();server=launch()
    for protocol in ['open-protocol','canal-json']:
        name=protocol.replace('-','_');table=db+'.'+name;topic=run.name.replace('.','_')+'_'+name;feed=name
        sql(f"CREATE TABLE {table}(id INT PRIMARY KEY,n INT,s VARCHAR(30)); INSERT INTO {table} VALUES(1,1,'é')")
        uri=f'kafka://{broker}/{topic}?protocol={protocol}&partition-num=1'+('&enable-tidb-extension=true' if protocol=='canal-json' else '')
        api('POST',body=dict(changefeed_id=feed,table=table,sink_uri=uri,replica_config=dict(integrity=integrity())),expected=201);caught(feed)
        rows,watermarks=dump(topic,protocol);assert ('INSERT',1) in rows and watermarks
        check(protocol,'valid checksum configuration delivers a snapshot and acknowledged watermarks without creating shadow SQL data')

        proxy.write(True,table);sql(f'UPDATE {table} SET n=2');state=failed(feed,'current value')
        ts=max(v['commit_ts'] for v in proxy.mutations());assert state['checkpoint_tso']<ts
        rows,watermarks=dump(topic,protocol);assert not any(n==2 for _,n in rows) and max(watermarks)<ts
        check(protocol,'a corrupted current checksum emits neither its row nor a resolved watermark and retains the source checkpoint')

        proxy.write(False);api('POST','/'+feed+'/resume');caught(feed);rows,_=dump(topic,protocol);assert ('UPDATE',2) in rows
        proxy.write(True,table,field='old_value');sql(f'DELETE FROM {table}');state=failed(feed,'old value')
        ts=max(v['commit_ts'] for v in proxy.mutations());rows,watermarks=dump(topic,protocol)
        assert not any(kind=='DELETE' for kind,_ in rows) and state['checkpoint_tso']<ts and max(watermarks)<ts
        proxy.write(False);api('POST','/'+feed+'/resume');caught(feed);rows,_=dump(topic,protocol);assert ('DELETE',2) in rows
        check(protocol,'valid source recapture resumes the same topic and corrupted DELETE preimages cannot acknowledge a deletion')

        api('POST','/'+feed+'/pause');cli('update',feed,'--corruption-handle-level','warn')
        proxy.write(True,table);api('POST','/'+feed+'/resume');sql(f"INSERT INTO {table} VALUES(2,3,'é')");caught(feed)
        ts=max(v['commit_ts'] for v in proxy.mutations());rows,watermarks=dump(topic,protocol)
        assert ('INSERT',3) in rows and max(watermarks)>=ts
        assert info(feed)['replica_config']['integrity']==integrity(handle='warn')
        assert any('integrity warning: row checksum mismatch' in Path(log.name).read_text() for _,log in servers if 'server-' in log.name)
        check(protocol,'warn mode logs the checksum mismatch and preserves protocol data plus acknowledged watermarks')
        proxy.write(False);api('DELETE','/'+feed)
    proxy.verify()
finally:
    cleanup()
    sql('SET GLOBAL tidb_enable_row_level_checksum='+('ON' if old_setting in ['1','ON'] else 'OFF'))
