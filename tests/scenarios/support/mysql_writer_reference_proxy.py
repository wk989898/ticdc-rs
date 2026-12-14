#!/usr/bin/env python3
"""Private test relay for delayed greetings, reads, fragmented progress and writes."""
import asyncio
import hashlib
import json
import itertools
import os
from pathlib import Path
import signal
import socket
import sys
import time

async def main():
    listen, target = map(int, sys.argv[1:3])
    control, evidence = map(Path, sys.argv[3:5])
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in [signal.SIGTERM, signal.SIGINT]:loop.add_signal_handler(sig, stop.set)
    connections=set()
    identities=itertools.count(1)
    def record(**value):
        value['at']=time.monotonic()
        with evidence.open('a')as out:out.write(json.dumps(value)+'\n')
    def config():return json.loads(control.read_text())if control.exists()else{}
    def encoded(value):
        if value is None:return b'\xfb'
        raw=(str(int(value)) if isinstance(value,bool) else str(value)).encode()
        size=len(raw)
        if size<251:return bytes([size])+raw
        if size<65536:return b'\xfc'+size.to_bytes(2,'little')+raw
        return b'\xfd'+size.to_bytes(3,'little')+raw
    def reference_packets(reply,deprecate):
        if reply.get('error'):
            error=reply['error'];return [b'\xff'+int(error['code']).to_bytes(2,'little')+b'#HY000'+error['message'].encode()]
        columns=reply['columns'];result=[bytes([len(columns)])]
        for name in columns:
            result.append(b''.join(encoded(v) for v in ['def','','','',name,name])+b'\x0c'+(45).to_bytes(2,'little')+(1024).to_bytes(4,'little')+b'\xfd\x00\x00\x00\x00\x00')
        eof=b'\xfe\x00\x00\x02\x00'
        if not deprecate:result.append(eof)
        result.extend(b''.join(encoded(value) for value in row) for row in reply['rows'])
        result.append(b'\xfe\x00\x00\x02\x00\x00\x00' if deprecate else eof)
        return result
    async def packet(reader):
        header=await reader.readexactly(4);body=await reader.readexactly(int.from_bytes(header[:3],'little'))
        return header,body,header+body
    async def relay(client,writer):
        task=asyncio.current_task();connections.add(task);identity=next(identities);upstream=None;children=[]
        writer.get_extra_info('socket').setsockopt(socket.SOL_SOCKET,socket.SO_RCVBUF,4096)
        state=dict(active={},first=False,command=None,pending_prepare=None,statements={},commit_target=None,committing=False,server_caps=0,client_caps=0)
        greeting=config()
        try:
            remote,upstream=await asyncio.open_connection('127.0.0.1',target)
            record(kind='connected',connection=identity)
            async def requests():
                while True:
                    header=await client.readexactly(4);size=int.from_bytes(header[:3],'little')
                    prefix=await client.readexactly(min(size,129))
                    current=config();command=prefix[0]if prefix and header[3]==0 else None
                    sql=prefix[1:].decode(errors='replace')if command in[3,22]else''
                    if command==23:sql=state['statements'].get(int.from_bytes(prefix[1:5],'little'),'')
                    executable=sql.lstrip()
                    while executable.startswith('/*')and'*/'in executable:
                        executable=executable.split('*/',1)[1].lstrip()
                    matched=current and current.get('match','timeout-')in sql and command in current.get('commands',[3,22,23]) and (not current.get('prefixes')or any(executable.startswith(p)for p in current['prefixes']))
                    if matched and current.get('mode')=='write_stall':
                        if current.get('once'):control.unlink()
                        record(kind='write_stall',connection=identity,command=command,advertised_bytes=size,prefix=sql)
                        await asyncio.sleep(3)
                        return
                    if matched and current.get('mode')=='write_progress':
                        if current.get('once'):control.unlink()
                        parts=[prefix];remaining=size-len(prefix)
                        while remaining:
                            part=await client.readexactly(min(65536,remaining));parts.append(part);remaining-=len(part)
                            record(kind='request_fragment',connection=identity,bytes=len(part))
                            await asyncio.sleep(.01)
                        body=b''.join(parts)
                    else:body=prefix+await client.readexactly(size-len(prefix))
                    if command in[3,22]and os.environ.get('SQL_PROXY_TRACE_FULL')=='1':sql=body[1:].decode(errors='replace')
                    if header[3]==1 and not state['client_caps'] and len(body)>=4:
                        state['client_caps']=int.from_bytes(body[:4],'little')
                    if command==3 and current.get('mode')=='mysql_writer_reference':
                        sql=body[1:].decode()
                        replies=current['responses']
                        if replies and sql==replies[0]['match']:
                            reply=replies.pop(0);control.write_text(json.dumps(current))
                            deprecate=bool(state['server_caps']&state['client_caps']&(1<<24))
                            packets=reference_packets(reply,deprecate)
                            writer.write(b''.join(len(part).to_bytes(3,'little')+bytes([i])+part for i,part in enumerate(packets,1)))
                            await writer.drain()
                            record(kind='request',connection=identity,command=command,sql=sql,bytes=size,sha256=hashlib.sha256(body).hexdigest())
                            record(kind='native_variable_response',connection=identity,sql=sql,reply=reply,deprecate_eof=deprecate)
                            continue
                        if replies and sql.lower().startswith('show session variables like '):
                            raise AssertionError(('native probe order differs',sql,replies[0]['match']))
                    if command in[3,23] and current.get('mode')=='ddl_ts_errors':
                        if command==3:sql=body[1:].decode(errors='replace')
                        faults=current.get('errors',[])
                        if faults and faults[0]['match']in sql:
                            fault=faults.pop(0)
                            control.write_text(json.dumps(current))
                            record(kind='request',connection=identity,command=command,sql=sql,bytes=size,sha256=hashlib.sha256(body).hexdigest())
                            error=b'\xff'+int(fault['code']).to_bytes(2,'little')+b'#HY000'+fault.get('message','owned ddl-ts protocol fault').encode()
                            writer.write(len(error).to_bytes(3,'little')+b'\x01'+error);await writer.drain()
                            record(kind='injected_server_error',connection=identity,code=fault['code'],sql=sql)
                            if fault.get('stop_pid'):
                                os.kill(int(fault['stop_pid']),signal.SIGSTOP)
                                record(kind='stopped_client_after_error',connection=identity,pid=int(fault['stop_pid']))
                            continue
                    if matched and command==3 and current.get('mode')=='gated_disconnect_after_forward':
                        record(kind='request',connection=identity,command=command,sql=sql,bytes=size,sha256=hashlib.sha256(body).hexdigest())
                        upstream.write(header+body);await upstream.drain()
                        record(kind='submission_forwarded_before_disconnect',connection=identity,sql=sql)
                        while not config().get('release'):
                            await asyncio.sleep(.01)
                        if current.get('once'):control.unlink()
                        writer.close();await writer.wait_closed()
                        record(kind='submission_client_disconnected',connection=identity,sql=sql)
                        return
                    if command is not None:
                        if command not in[24,25]:state.update(active=current if matched else{},first=True,command=command,committing=False)
                        if matched and current.get('mode')=='delay_commit':state['commit_target']=current
                        if command==3 and sql.upper()=='COMMIT'and state['commit_target']:
                            state['active']=state['commit_target'];state['commit_target']=None
                            state['committing']=True
                            if state['active'].get('once'):control.unlink()
                        if command==3 and sql.upper()=='ROLLBACK':state['commit_target']=None
                        if command==22:state['pending_prepare']=body[1:].decode(errors='replace')
                        if matched and current.get('once')and current.get('mode')not in['delay_commit','write_progress']:control.unlink()
                        record(kind='request',connection=identity,command=command,sql=sql,bytes=size,sha256=hashlib.sha256(body).hexdigest())
                    upstream.write(header+body);await upstream.drain()
            async def responses():
                first_greeting=True
                while True:
                    header,body,wire=await packet(remote)
                    if first_greeting:
                        first_greeting=False
                        if body and body[0]==10:
                            start=body.index(b'\0',1)+1
                            record(kind='server_greeting',connection=identity,server_id=int.from_bytes(body[start:start+4],'little'))
                            state['server_caps']=int.from_bytes(body[start+13:start+15],'little')|(int.from_bytes(body[start+18:start+20],'little')<<16)
                        if greeting.get('mode')=='greeting':
                            record(kind='greeting_delay',connection=identity,milliseconds=greeting['delay_ms'])
                            await asyncio.sleep(greeting['delay_ms']/1000)
                    active=state['active']
                    if active.get('mode')=='delay'and state['first']:
                        record(kind='response_delay',connection=identity,milliseconds=active['delay_ms'])
                        await asyncio.sleep(active['delay_ms']/1000)
                    if active.get('mode')=='delay_commit'and state['committing']and state['first']and body and body[0]==0:
                        record(kind='successful_commit_response_delay',connection=identity,milliseconds=active['delay_ms'],ok_packet=body.hex())
                        await asyncio.sleep(active['delay_ms']/1000)
                    if active.get('mode')=='prepare_delay'and state['command']==22 and state['first']:
                        record(kind='prepare_delay',connection=identity,milliseconds=active['delay_ms'])
                        await asyncio.sleep(active['delay_ms']/1000)
                    state['first']=False
                    if state['pending_prepare']is not None and header[3]==1:
                        query=state['pending_prepare'];state['pending_prepare']=None
                        if body and body[0]==0:state['statements'][int.from_bytes(body[1:5],'little')]=query
                    if body and body[0]==255:record(kind='server_error',connection=identity,code=int.from_bytes(body[1:3],'little'))
                    if active.get('mode')=='dribble':
                        chunk=active.get('chunk',16)
                        for offset in range(0,len(wire),chunk):
                            part=wire[offset:offset+chunk];writer.write(part);await writer.drain()
                            record(kind='response_fragment',connection=identity,bytes=len(part))
                            await asyncio.sleep(active.get('interval_ms',20)/1000)
                    else:writer.write(wire);await writer.drain()
            children=[asyncio.create_task(requests()),asyncio.create_task(responses())]
            done,_=await asyncio.wait(children,return_when=asyncio.FIRST_COMPLETED)
            for child in done:
                try:child.result()
                except(ConnectionError,asyncio.IncompleteReadError):pass
        finally:
            for child in children:child.cancel()
            await asyncio.gather(*children,return_exceptions=True)
            writer.close()
            if upstream is not None:upstream.close()
            connections.discard(task);record(kind='closed',connection=identity)
    server=await asyncio.start_server(relay,'127.0.0.1',listen)
    record(kind='listening',listen=listen,target=target)
    async with server:await stop.wait()
    for task in list(connections):task.cancel()
    await asyncio.gather(*connections,return_exceptions=True)

if __name__=='__main__':asyncio.run(main())
