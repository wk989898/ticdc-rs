#!/usr/bin/env python3
"""Gate selected, complete event-service frames in an otherwise transparent relay."""
import argparse,asyncio,json,time
from pathlib import Path


def fields(data):
    def integer(at):
        value=shift=0
        while True:
            byte=data[at];at+=1;value|=(byte&127)<<shift
            if byte<128:return value,at
            shift+=7
            assert shift<70
    at=0
    while at<len(data):
        tag,at=integer(at);wire=tag&7
        if wire==0:value,at=integer(at)
        elif wire==2:
            size,at=integer(at);value=data[at:at+size];at+=size
        elif wire in [1,5]:size=8 if wire==1 else 4;value=data[at:at+size];at+=size
        else:raise AssertionError(('unsupported protobuf wire type',wire))
        yield tag>>3,value


def resolved(frame):
    for key,envelope in fields(frame):
        if key!=1:continue
        for field,event in fields(envelope):
            if field!=1:continue
            for name,value in fields(event):
                if name==6:return value
    return None


async def main(args):
    sequence=0
    def log(kind,**values):
        with Path(args.events).open('a')as output:output.write(json.dumps(dict(kind=kind,time=time.time(),**values))+'\n')
    def held(request):
        try:arm=json.loads(Path(args.arm).read_text())
        except (FileNotFoundError,json.JSONDecodeError):return False
        return arm.get('enabled')is True and arm.get('span')==request.get('span')
    async def relay(reader,writer):
        while data:=await reader.read(65536):writer.write(data);await writer.drain()
    async def source(reader,writer,request,ident):
        head=await reader.readuntil(b'\r\n\r\n');assert b'transfer-encoding: chunked' in head.lower(),head
        writer.write(head);await writer.drain();pending=bytearray();last=request['checkpoint']
        async def fill():
            line=await reader.readline()
            if not line:return False
            size=int(line.split(b';')[0].strip(),16)
            if not size:return False
            pending.extend(await reader.readexactly(size));assert await reader.readexactly(2)==b'\r\n'
            return True
        while True:
            while len(pending)<4:
                if not await fill():writer.write(b'0\r\n\r\n');await writer.drain();return
            size=int.from_bytes(pending[:4],'big');assert 0<size<=1<<28
            while len(pending)<4+size:
                assert await fill(),'truncated source envelope'
            frame=bytes(pending[:4+size]);del pending[:4+size];point=resolved(frame[4:])
            if held(request):
                log('source_frame_held',id=ident,last_resolved=last,held_resolved=point,request=request)
                while held(request):await asyncio.sleep(.025)
                log('source_frame_released',id=ident,last_resolved=last,request=request)
            writer.write(f'{len(frame):x}\r\n'.encode()+frame+b'\r\n');await writer.drain()
            if point is not None:
                last=point;log('resolved_forwarded',id=ident,resolved=point,request=request)
    async def connection(reader,writer):
        nonlocal sequence
        sequence+=1;ident=sequence;backend=None;tasks=[]
        try:
            head=await reader.readuntil(b'\r\n\r\n');method,path,_=head.split(b'\r\n',1)[0].split(b' ',2)
            peer,backend=await asyncio.open_connection('127.0.0.1',args.backend)
            backend.write(head)
            request=None
            if method==b'POST'and path==b'/api/rust/source/stream':
                headers={line.split(b':',1)[0].lower():line.split(b':',1)[1].strip()for line in head.split(b'\r\n')[1:]if b':'in line}
                payload=await reader.readexactly(int(headers[b'content-length']));request=json.loads(payload);backend.write(payload)
                log('source_subscription',id=ident,request=request)
            await backend.drain()
            tasks=[asyncio.create_task(relay(reader,backend)),asyncio.create_task(source(peer,writer,request,ident)if request else relay(peer,writer))]
            done,pending=await asyncio.wait(tasks,return_when=asyncio.FIRST_COMPLETED)
            for task in done:task.result()
        except (asyncio.IncompleteReadError,ConnectionError,OSError):pass
        except Exception as error:log('proxy_error',id=ident,error=repr(error))
        finally:
            for task in tasks:task.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
            for stream in [writer,backend]:
                if stream is not None:
                    stream.close()
                    try:await stream.wait_closed()
                    except (ConnectionError,OSError):pass
    server=await asyncio.start_server(connection,'127.0.0.1',args.listen)
    log('ready',listen=args.listen,backend=args.backend)
    async with server:await server.serve_forever()


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--listen',type=int,required=True);parser.add_argument('--backend',type=int,required=True);parser.add_argument('--arm',required=True);parser.add_argument('--events',required=True)
    asyncio.run(main(parser.parse_args()))
