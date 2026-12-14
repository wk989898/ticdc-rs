#!/usr/bin/env python3
"""Local HTTP proxy for observing PD and TiKV RPCs in the proxy fixture."""

import argparse
import asyncio
import urllib.parse

from hpack import Decoder


class RpcRequests:
    PREFACE = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"

    def __init__(self):
        self.decoder = Decoder(max_header_list_size=65536)
        self.buffer = bytearray()
        self.header = bytearray()
        self.stream = None
        self.started = False
        self.http2 = True

    def read(self, data):
        if not self.http2:
            return
        self.buffer.extend(data)
        if not self.started:
            if not self.PREFACE.startswith(self.buffer[:len(self.PREFACE)]):
                self.http2 = False
                self.buffer.clear()
                return
            if len(self.buffer) < len(self.PREFACE):
                return
            del self.buffer[:len(self.PREFACE)]
            self.started = True
        while len(self.buffer) >= 9:
            length = int.from_bytes(self.buffer[:3], "big")
            if len(self.buffer) < 9 + length:
                return
            kind, flags = self.buffer[3:5]
            stream = int.from_bytes(self.buffer[5:9], "big") & 0x7FFFFFFF
            payload = self.buffer[9:9 + length]
            del self.buffer[:9 + length]
            if kind == 1:
                if flags & 8:
                    padding = payload[0]
                    payload = payload[1:len(payload) - padding]
                if flags & 32:
                    payload = payload[5:]
                self.stream = stream
                self.header = payload
            elif kind == 9 and self.stream == stream:
                self.header.extend(payload)
            else:
                continue
            if flags & 4:
                for name, value in self.decoder.decode(self.header):
                    if name == ":path" and value.startswith("/"):
                        print(value, flush=True)
                self.header.clear()
                self.stream = None


async def relay(reader, writer, observe=None):
    try:
        while data := await reader.read(65536):
            if observe:
                observe.read(data)
            writer.write(data)
            await writer.drain()
    finally:
        if writer.can_write_eof():
            writer.write_eof()


async def serve(host, ports, listen):
    async def handle(reader, writer):
        upstream = None
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
            first, *headers = head.split(b"\r\n")
            method, target, protocol = first.decode("ascii").split(" ")
            uri = urllib.parse.urlsplit("//" + target if method == "CONNECT" else target)
            port = uri.port or 80
            if method not in {"GET", "CONNECT"} or uri.hostname != host or port not in ports:
                writer.write(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
                await writer.drain()
                return
            peer, upstream = await asyncio.wait_for(asyncio.open_connection(host, port), 5)
            if method == "CONNECT":
                writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                await writer.drain()
                await asyncio.gather(relay(reader, upstream, RpcRequests()), relay(peer, writer))
            else:
                path = urllib.parse.urlunsplit(("", "", uri.path or "/", uri.query, ""))
                fields = [line for line in headers if line and line.split(b":", 1)[0].lower()
                          not in {b"connection", b"proxy-connection", b"proxy-authorization"}]
                upstream.write(b"\r\n".join([f"{method} {path} {protocol}".encode(), *fields,
                                             b"Connection: close", b"", b""]))
                await upstream.drain()
                await relay(peer, writer)
        except (ConnectionError, asyncio.IncompleteReadError, TimeoutError):
            pass
        finally:
            writer.close()
            if upstream is not None:
                upstream.close()

    server = await asyncio.start_server(handle, "127.0.0.1", listen)
    print(f"listening {server.sockets[0].getsockname()[1]}", flush=True)
    async with server:
        await server.serve_forever()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", required=True)
    parser.add_argument("--ports", type=int, nargs="+", required=True)
    parser.add_argument("--listen", type=int, default=0)
    args = parser.parse_args()
    asyncio.run(serve(args.host, set(args.ports), args.listen))


if __name__ == "__main__":
    main()
