#!/usr/bin/env python3
"""Observe real MySQL connection/statement IDs; delay selected Prepare replies."""
import asyncio
import itertools
import json
from pathlib import Path
import signal
import sys
import time


async def main():
    listen, target = map(int, sys.argv[1:3])
    control, evidence = map(Path, sys.argv[3:5])
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in [signal.SIGTERM, signal.SIGINT]:
        loop.add_signal_handler(sig, stop.set)
    tasks = set()
    identities = itertools.count(1)
    prepares = {}

    def record(**value):
        value['at'] = time.monotonic()
        with evidence.open('a') as out:
            out.write(json.dumps(value) + '\n')

    last_settings = {}

    def settings():
        nonlocal last_settings
        if not control.exists():
            return {}
        try:
            last_settings = json.loads(control.read_text())
        except (json.JSONDecodeError, FileNotFoundError):
            # A case transition truncates and rewrites this file. Keep the
            # previous complete settings while draining no-reply CLOSE packets.
            pass
        return last_settings

    async def packet(reader):
        header = await reader.readexactly(4)
        body = await reader.readexactly(int.from_bytes(header[:3], 'little'))
        return header, body

    async def relay(client, writer):
        task = asyncio.current_task()
        tasks.add(task)
        identity = next(identities)
        upstream = None
        children = []
        state = dict(command=None, prepare=None, statements={}, first=False, active={}, server_id=None)
        try:
            remote, upstream = await asyncio.open_connection('127.0.0.1', target)
            header, body = await packet(remote)
            # Protocol 10: NUL terminated server version, followed by thread ID.
            position = body.index(0, 1) + 1
            state['server_id'] = int.from_bytes(body[position:position+4], 'little')
            record(kind='connected', connection=identity, server_id=state['server_id'])
            writer.write(header + body)
            await writer.drain()

            async def requests():
                while True:
                    header, body = await packet(client)
                    record(kind='client_packet',connection=identity,server_id=state['server_id'],sequence=header[3],bytes=len(body),command=body[0] if body else None)
                    if header[3] == 0 and body:
                        command = body[0]
                        stmt_id = int.from_bytes(body[1:5], 'little') if command in [23, 24, 25, 26] else None
                        sql = body[1:].decode(errors='replace') if command in [3, 22] else state['statements'].get(stmt_id, '')
                        current = settings()
                        phase = current.get('phase', 'setup')
                        matched = current.get('match', '\x00') in sql
                        active = {}
                        if command == 22:
                            state['prepare'] = sql
                            if matched:
                                prepares[phase] = prepares.get(phase, 0) + 1
                                if prepares[phase] == current.get('delay_prepare_index'):
                                    active = current
                        if command not in [24, 25]:
                            state.update(command=command, first=True, active=active)
                        record(kind='request', phase=phase, connection=identity, server_id=state['server_id'],
                               command=command, statement_id=stmt_id, sql=sql)
                        if command == 25:
                            state['statements'].pop(stmt_id, None)
                    upstream.write(header + body)
                    await upstream.drain()

            async def responses():
                pending = bytearray()
                while True:
                    # Forward the server's read batches unchanged. Splitting every
                    # row and EOF into separate writes exposes the MySQL driver's
                    # getSystemVar buffer aliasing during maxAllowedPacket=0.
                    data = await remote.read(65536)
                    if not data:
                        return
                    pending.extend(data)
                    while len(pending) >= 4:
                        length = 4 + int.from_bytes(pending[:3], 'little')
                        if len(pending) < length:
                            break
                        header, body = pending[:4], pending[4:length]
                        del pending[:length]
                        if state['prepare'] is not None and header[3] == 1:
                            query = state['prepare']
                            state['prepare'] = None
                            if body and body[0] == 0:
                                stmt_id = int.from_bytes(body[1:5], 'little')
                                state['statements'][stmt_id] = query
                                record(kind='prepared', phase=settings().get('phase', 'setup'), connection=identity,
                                       server_id=state['server_id'], statement_id=stmt_id, sql=query)
                        if state['first'] and state['active']:
                            active = state['active']
                            record(kind='prepare_delay', phase=active['phase'], connection=identity,
                                   server_id=state['server_id'], milliseconds=active['delay_ms'])
                            await asyncio.sleep(active['delay_ms'] / 1000)
                        state['first'] = False
                        if body and body[0] == 255:
                            record(kind='server_error', connection=identity, code=int.from_bytes(body[1:3], 'little'))
                    writer.write(data)
                    await writer.drain()

            children = [asyncio.create_task(requests()), asyncio.create_task(responses())]
            done, _ = await asyncio.wait(children, return_when=asyncio.FIRST_COMPLETED)
            # A server EOF after QUIT can win the race against parsing the
            # client's final no-reply CLOSE/QUIT packets. Drain its reader
            # before retiring this observer connection.
            if children[0] not in done:
                try:
                    await asyncio.wait_for(asyncio.shield(children[0]), timeout=1)
                except (ConnectionError, asyncio.IncompleteReadError, asyncio.TimeoutError):
                    pass
            for child in children:
                if not child.done():
                    continue
                try:
                    child.result()
                except (ConnectionError, asyncio.IncompleteReadError):
                    pass
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            for child in children:
                child.cancel()
            await asyncio.gather(*children, return_exceptions=True)
            writer.close()
            if upstream is not None:
                upstream.close()
            tasks.discard(task)
            record(kind='closed', connection=identity, server_id=state['server_id'])

    server = await asyncio.start_server(relay, '127.0.0.1', listen)
    record(kind='listening', listen=listen, target=target)
    async with server:
        await stop.wait()
    for task in list(tasks):
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == '__main__':
    asyncio.run(main())
