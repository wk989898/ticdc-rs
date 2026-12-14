"""Real PD/TiKV relay and exact corruption evidence for integrity integration."""
from force_test import *
import base64,socket,struct,zlib

class Proxy:
    def __init__(self):
        self.rule=run/'fault.json';self.evidence=run/'cdc-relay.jsonl'
        self.port=2381+offset+int(is_mysql)
        self.write(False)
        log=open(run/'cdc-relay.log','w')
        self.proc=subprocess.Popen([str(root/'target/debug/examples/checksum-proxy'),base['PD'],f'http://127.0.0.1:{20160+offset}',f'127.0.0.1:{self.port}',str(self.rule),str(self.evidence)],stdout=log,stderr=log)
        servers.append((self.proc,log))
        def ready():
            assert self.proc.poll() is None,run
            with socket.socket() as s:s.settimeout(.1);return s.connect_ex(('127.0.0.1',self.port))==0
        wait(ready,'checksum CDC relay')
        base['PD']=f'http://127.0.0.1:{self.port}'
    def write(self,enabled,table=None,field='value',mode='corrupt',crc=0,extra=None):
        table_id=int(sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE CONCAT(table_schema,'.',table_name)='{table}'")) if table else 0
        temporary=self.rule.with_suffix('.tmp');temporary.write_text(json.dumps(dict(enabled=enabled,table_id=table_id,field=field,mode=mode,legacy_crc=crc,extra=extra)))
        temporary.replace(self.rule)
    def events(self):
        if not self.evidence.exists():return []
        return [json.loads(line) for line in self.evidence.read_text().splitlines() if line]
    def mutations(self):
        events=self.events();commits={(v['key'],v['start_ts']):v['commit_ts'] for v in events if v['kind']=='commit'}
        return [dict(v,commit_ts=v['commit_ts'] or commits.get((v['key'],v['start_ts']),0)) for v in events if v['kind']=='mutation']
    def verify(self):
        events=self.mutations();assert events,run
        for event in events:
            key,raw=base64.b64decode(event['key']),base64.b64decode(event['original'])
            assert raw[1]&2 and raw[-5]==2
            assert zlib.crc32(key[11:],zlib.crc32(raw[:-4]))==int.from_bytes(raw[-4:],'little'),event
            if event['mode']=='corrupt':
                modified=base64.b64decode(event['modified']);assert modified[:-1]==raw[:-1] and modified[-1]==raw[-1]^1
        return events

def integrity(level='correctness',handle='error'):return dict(integrity_check_level=level,corruption_handle_level=handle)
def caught(id):
    ts=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        state=info(id);assert state['state']!='failed',state
        return state['snapshot_done'] and state['checkpoint_tso']>=ts
    wait(ready,id+' checksum barrier',attempts=1800)
def failed(id,field):
    wait(lambda:info(id)['state']=='failed',id+' checksum failure',attempts=900)
    state=info(id);assert 'row checksum mismatch' in str(state) and field in str(state),state
    return state
def legacy(id,n,s):
    data=struct.pack('<qq',id,n);encoded=s.encode();data+=struct.pack('<I',len(encoded))+encoded
    return zlib.crc32(data)
