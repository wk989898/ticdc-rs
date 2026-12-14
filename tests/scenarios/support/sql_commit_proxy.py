#!/usr/bin/env python3
"""Test-only MySQL relay: discard one successful COMMIT response, after commit."""
import asyncio
import hashlib
import json
import itertools
import os
from pathlib import Path
import signal
import sys
from mysql_protocol import MAX_PACKET, encode, execute, ok_status, split_sql

async def main():
    listen, target, arm, evidence = int(sys.argv[1]), int(sys.argv[2]), Path(sys.argv[3]), Path(sys.argv[4])
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signum in [signal.SIGTERM, signal.SIGINT]:
        loop.add_signal_handler(signum, stop.set)
    connections = set()
    identities = itertools.count(1)
    def record(**value):
        with evidence.open('a') as output:
            output.write(json.dumps(value)+'\n')
    async def packet(reader):
        header = await reader.readexactly(4)
        body = await reader.readexactly(int.from_bytes(header[:3],'little'));parts=[body];wire=[header+body]
        while len(parts[-1])==MAX_PACKET:
            continuation=await reader.readexactly(4);body=await reader.readexactly(int.from_bytes(continuation[:3],'little'));parts.append(body);wire.append(continuation+body)
        return header,b''.join(parts),b''.join(wire)
    async def relay(client, writer):
        connection = asyncio.current_task()
        identity = next(identities)
        connections.add(connection)
        upstream = None
        tasks = []
        state = dict(touched=False,commit=False,pending_prepare=None,statements={},long_data={},command=None,capabilities=None,request=0,server_id=None,greeting=True)
        try:
            reader, upstream = await asyncio.open_connection('127.0.0.1',target)
            async def requests():
                while True:
                    header, body, wire = await packet(client)
                    if state['capabilities'] is None and header[3] == 1 and len(body) >= 4:
                        state['capabilities'] = int.from_bytes(body[:4],'little')
                    query=None
                    if header[3]==0 and body:
                        command=body[0];state['request']+=1
                        if command not in [24,25]:state['command']=command
                        metadata=dict(connection=identity,server_id=state['server_id'],request=state['request'])
                        tracing=os.environ.get('SQL_PROXY_TRACE')=='1'
                        if command in [3,22]:
                            query=body[1:].decode(errors='replace')
                            if command==22:state['pending_prepare']=query
                            if command==3:
                                statements=split_sql(query)
                                error_file=Path(os.environ['SQL_PROXY_MULTI_ERROR_FILE'])if os.environ.get('SQL_PROXY_MULTI_ERROR_FILE')else None
                                if error_file and error_file.exists()and error_file.read_text()in query and len(statements)>1:
                                    marker=error_file.read_text();error_file.unlink();statements.insert(1,"SELECT (SELECT 1 UNION ALL SELECT 2)");forwarded=';'.join(statements);wire=encode(b'\x03'+forwarded.encode());record(kind='injected_multi_statement_server_error',table=marker,original_sql=query,forwarded_sql=forwarded,**metadata);query=forwarded
                                if tracing:
                                    if len(statements)>1:record(kind='multi_query',sql=query,statements=statements,payload_sha256=hashlib.sha256(b'\x03'+query.encode()).hexdigest(),**metadata)
                                    for sql in statements:record(kind='query',sql=sql,**metadata)
                            elif tracing:record(kind='prepare',sql=query,**metadata)
                        elif command==23:
                            statement_id=int.from_bytes(body[1:5],'little');statement=state['statements'][statement_id];query,values=execute(body,statement,state['long_data'].pop(statement_id,{}))
                            if tracing:record(kind='execute',statement_id=statement_id,sql=query,template=statement['sql'],parameters=values,parameter_types=statement.get('types',[]),payload_bytes=len(body),payload_sha256=hashlib.sha256(body).hexdigest(),payload_hex=body.hex()if len(body)<=65536 else None,**metadata)
                        elif command==24:
                            statement_id=int.from_bytes(body[1:5],'little');index=int.from_bytes(body[5:7],'little');values=state['long_data'].setdefault(statement_id,{});values[index]=values.get(index,b'')+body[7:]
                        elif command==25:
                            statement_id=int.from_bytes(body[1:5],'little');statement=state['statements'].pop(statement_id,{});state['long_data'].pop(statement_id,None)
                            if tracing:record(kind='close',statement_id=statement_id,sql=statement.get('sql',''),**metadata)
                    if query is not None and body[0] in [3,23]:
                        marker = arm.read_bytes() if arm.exists() else b''
                        encoded=query.encode()
                        if marker and marker in encoded and (b'INSERT INTO' in encoded or b'INSERT IGNORE INTO' in encoded.upper() or b'REPLACE INTO' in encoded):
                            state['touched'] = True
                        statements=split_sql(query)
                        if body[0] == 3 and statements and statements[-1].upper()=='COMMIT':
                            state['commit'] = state['touched'] and arm.exists()
                            state['touched'] = False
                    upstream.write(wire)
                    await upstream.drain()
            async def responses():
                while True:
                    header, body, response = await packet(reader)
                    if state['greeting']:
                        state['greeting']=False
                        if body and body[0]==10:
                            position=body.index(0,1)+1;state['server_id']=int.from_bytes(body[position:position+4],'little')
                            record(kind='connected',connection=identity,server_id=state['server_id'])
                    if body and body[0]==255:
                        state['commit']=False;state['touched']=False
                        if os.environ.get('SQL_PROXY_TRACE')=='1':record(kind='server_error',connection=identity,server_id=state['server_id'],code=int.from_bytes(body[1:3],'little'),packet_hex=body.hex())
                    if os.environ.get('SQL_PROXY_TRACE') == '1' and header[3] == 1 and state['command'] in [3,23] and body and body[0] not in [0,251,255]:
                        # Keep a result's packets in one write. The pinned Go
                        # getSystemVar returns a borrowed row slice and reads
                        # EOF before using it; fragmented reads can overwrite
                        # that slice in the driver's reusable packet buffer.
                        count=body[0]
                        if count in [252,253,254]:
                            count=int.from_bytes(body[1:1+{252:2,253:3,254:8}[count]],'little')
                        packets=[response]
                        for _ in range(count):
                            h,b,raw=await packet(reader);packets.append(raw)
                        if not (state['capabilities'] or 0) & (1<<24):
                            h,b,raw=await packet(reader);packets.append(raw)
                        while True:
                            h,b,raw=await packet(reader);packets.append(raw)
                            if b and (b[0]==255 or b[0]==254 and len(b)<9):break
                        response=b''.join(packets)
                    if state['pending_prepare'] is not None and header[3] == 1:
                        query=state['pending_prepare'];state['pending_prepare']=None
                        if body and body[0] == 0:
                            statement_id=int.from_bytes(body[1:5],'little')
                            state['statements'][statement_id]=dict(sql=query,count=int.from_bytes(body[7:9],'little'))
                            record(kind='prepared',connection=identity,server_id=state['server_id'],statement_id=statement_id,sql=query)
                    if state['commit'] and ok_status(body) is not None and not ok_status(body)&8:
                        state['commit'] = False
                        assert body and body[0] == 0, ('COMMIT did not succeed',body.hex())
                        marker = arm.read_text()
                        arm.unlink()
                        record(kind='dropped_successful_commit_response',table=marker,ok_packet=body.hex())
                        hold = os.environ.get('SQL_PROXY_COMMIT_HOLD_FILE')
                        if hold:
                            record(kind='held_after_successful_commit',table=marker,hold=hold)
                            while Path(hold).exists():
                                await asyncio.sleep(.02)
                        return
                    writer.write(response)
                    await writer.drain()
            tasks = [asyncio.create_task(requests()),asyncio.create_task(responses())]
            done,_ = await asyncio.wait(tasks,return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                try:
                    task.result()
                except (ConnectionError,asyncio.IncompleteReadError):
                    pass
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
            writer.close()
            if upstream is not None:
                upstream.close()
            record(kind='closed',connection=identity,server_id=state['server_id'])
            connections.discard(connection)
    server = await asyncio.start_server(relay,'127.0.0.1',listen)
    record(kind='listening',port=listen,target=target)
    async with server:
        await stop.wait()
    for connection in list(connections):
        connection.cancel()
    await asyncio.gather(*connections,return_exceptions=True)

if __name__ == '__main__':
    asyncio.run(main())
