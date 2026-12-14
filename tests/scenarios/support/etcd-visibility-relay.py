#!/usr/bin/env python3
"""Loopback relay that can delay or replace reads of the fixture's saved GC point."""

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from threading import Event, Lock, Thread
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import build_opener, ProxyHandler, Request

import grpc


SAVED = b"/tidb/store/gcworker/saved_safe_point"
RANGE = "/etcdserverpb.KV/Range"
PUT = "/etcdserverpb.KV/Put"
DELETE_SAFEPOINT = "/pdpb.PD/UpdateServiceGCSafePoint"
STREAMING = {"/pdpb.PD/Tso", "/etcdserverpb.Lease/LeaseKeepAlive", "/etcdserverpb.Watch/Watch",
             "/pdpb.PD/RegionHeartbeat"}
MODES = {"pass", "invalid", "unavailable", "slow"}


def varint(number):
    data = bytearray()
    while number > 127:
        data.append(number & 127 | 128)
        number >>= 7
    data.append(number)
    return bytes(data)


def take_varint(data, start):
    number = 0
    for shift in range(0, 70, 7):
        byte = data[start]
        start += 1
        number |= (byte & 127) << shift
        if byte < 128:
            return number, start
    raise ValueError("invalid protobuf varint")


def fields(data):
    end = 0
    while end < len(data):
        start = end
        tag, end = take_varint(data, end)
        kind = tag & 7
        value = None
        if kind == 0:
            _, end = take_varint(data, end)
        elif kind == 1:
            end += 8
        elif kind == 2:
            size, end = take_varint(data, end)
            value = data[end:end + size]
            end += size
        elif kind == 5:
            end += 4
        else:
            raise ValueError(f"unsupported protobuf wire type {kind}")
        if end > len(data):
            raise ValueError("truncated protobuf field")
        yield tag >> 3, value, data[start:end]


def blob(number, value):
    return varint(number << 3 | 2) + varint(len(value)) + value


def first(data, number):
    return next((value for field, value, _ in fields(data) if field == number), None)


def replace(data, number, value):
    return b"".join(raw for field, _, raw in fields(data) if field != number) + blob(number, value)


def display_status(code):
    return {grpc.StatusCode.CANCELLED: "Canceled", grpc.StatusCode.DEADLINE_EXCEEDED: "DeadlineExceeded"}.get(
        code, code.name.title().replace("_", "") if code != grpc.StatusCode.OK else "OK")


class Relay(grpc.GenericRpcHandler):
    def __init__(self, channel):
        self.channel = channel
        self.endpoint = None
        self.lock = Lock()
        self.mode = "pass"
        self.events = []
        self.match = None
        self.pending = []

    def service(self, details):
        path = details.method
        if path in STREAMING:
            return grpc.stream_stream_rpc_method_handler(lambda requests, ctx: self.stream(path, requests, ctx))
        return grpc.unary_unary_rpc_method_handler(lambda request, ctx: self.request(path, request, ctx))

    def stream(self, path, requests, context):
        stream = self.channel.stream_stream(path)(requests, timeout=context.time_remaining())
        context.add_callback(stream.cancel)
        try:
            yield from stream
        except grpc.RpcError as error:
            context.abort(error.code(), error.details())

    def request(self, path, request, context):
        sample = None
        code = grpc.StatusCode.OK
        try:
            if path == DELETE_SAFEPOINT and self.match is not None:
                service = (first(request, 2) or b"").decode()
                ttl = next((raw for number, _, raw in fields(request) if number == 3), b"\x18\x00")
                if take_varint(ttl, 1)[0] == 0:
                    with self.lock:
                        armed = bool(self.match and service.startswith(self.match))
                        if armed:
                            item = dict(service_id=service, forwarded=False)
                            released, finished = Event(), Event()
                            self.pending.append((item, released, finished))
                            self.match = None
                    if armed:
                        released.wait()
                        try:
                            response = self.channel.unary_unary(path)(request, timeout=5)
                            item["forwarded"] = True
                            return response
                        except grpc.RpcError as error:
                            item["error"] = error.details()
                            raise
                        finally:
                            finished.set()
            if path == RANGE and first(request, 1) == SAVED:
                with self.lock:
                    mode = self.mode
                    sample = dict(start_ns=time.time_ns(), end_ns=0, mode=mode, code="")
                    self.events.append(sample)
                if mode == "unavailable":
                    code = grpc.StatusCode.UNAVAILABLE
                    context.abort(code, "owned safepoint outage")
                if mode == "slow":
                    canceled = Event()
                    context.add_callback(canceled.set)
                    if canceled.wait(7):
                        code = (grpc.StatusCode.DEADLINE_EXCEEDED if context.time_remaining() == 0
                                else grpc.StatusCode.CANCELLED)
                        context.abort(code, "owned safepoint request ended")
            forwarded = self.channel.unary_unary(path).future(request, timeout=context.time_remaining(),
                                                             metadata=context.invocation_metadata())
            context.add_callback(forwarded.cancel)
            response = forwarded.result()
            if sample is not None and sample["mode"] == "invalid":
                response = replace(response, 2, blob(1, SAVED) + blob(5, b"invalid-owned-safepoint"))
            if path in {"/etcdserverpb.Cluster/MemberList", "/pdpb.PD/GetMembers"}:
                member_fields = {2} if path.endswith("MemberList") else {2, 3, 4}
                response = b"".join(blob(number, replace(value, 4, self.endpoint.encode()))
                                    if number in member_fields else raw for number, value, raw in fields(response))
            return response
        except grpc.FutureCancelledError:
            code = grpc.StatusCode.CANCELLED
            context.abort(code, "upstream call canceled")
        except grpc.RpcError as error:
            code = error.code()
            context.abort(code, error.details())
        finally:
            if sample is not None:
                with self.lock:
                    sample.update(end_ns=time.time_ns(), code=display_status(code))

    def control(self, update):
        mode = update.get("mode")
        point = update.get("point")
        if mode is not None and mode not in MODES:
            raise ValueError("invalid owned fixture mode")
        if point is not None:
            if isinstance(point, bool) or not isinstance(point, int) or not 0 <= point < 1 << 64:
                raise ValueError("fixture point must be an unsigned 64-bit integer")
            current = self.channel.unary_unary(RANGE)(blob(1, SAVED), timeout=5)
            kv = first(current, 2)
            value = first(kv, 5) if kv else None
            if value and int(value) > point:
                raise ValueError("fixture cannot lower the saved point")
            self.channel.unary_unary(PUT)(blob(1, SAVED) + blob(2, str(point).encode()), timeout=5)
        with self.lock:
            if mode is not None:
                self.mode = mode
            return json.dumps(dict(mode=self.mode, events=self.events)).encode()

    def gate(self, operation, payload):
        with self.lock:
            if operation == "/test/status":
                return 200, dict(armed=self.match is not None, pending=[item for item, _, _ in self.pending])
            if operation == "/test/arm":
                match = json.loads(payload).get("match")
                if not isinstance(match, str) or not match:
                    return 400, dict(error="missing match")
                if any(not item["forwarded"] for item, _, _ in self.pending):
                    return 409, dict(error="unflushed request")
                self.match, self.pending = match, []
                return 200, {}
            pending = self.pending[:]
        if operation != "/test/flush":
            return 404, dict(error="unknown test operation")
        for _, released, _ in pending:
            released.set()
        for _, _, finished in pending:
            if not finished.wait(10):
                return 504, dict(error="forward timeout")
        return 200, [item for item, _, _ in pending]


def http_server(relay, upstream):
    opener = build_opener(ProxyHandler({}))

    class Handler(BaseHTTPRequestHandler):
        def handle_request(self):
            payload = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            if self.path == "/control":
                try:
                    body = relay.control(json.loads(payload) if payload else {})
                except (ValueError, grpc.RpcError) as error:
                    self.send_error(400, str(error))
                    return
                status, content_type = 200, "application/json"
            elif self.path.startswith("/test/"):
                status, value = relay.gate(self.path, payload)
                content_type, body = "application/json", json.dumps(value).encode()
            else:
                request = Request(f"http://{upstream}{self.path}", data=payload or None, method=self.command)
                try:
                    response = opener.open(request, timeout=15)
                except HTTPError as error:
                    response = error
                with response:
                    status, content_type, body = response.status, response.headers.get("Content-Type"), response.read()
            self.send_response(status)
            self.send_header("Content-Type", content_type or "application/octet-stream")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_GET = do_POST = handle_request

    http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    Thread(target=http.serve_forever, daemon=True).start()
    return http


async def transfer(reader, writer):
    while data := await reader.read(65536):
        writer.write(data)
        await writer.drain()
    if writer.can_write_eof():
        writer.write_eof()


async def serve(relay, grpc_port, http_port, runtime, port):
    async def handle(reader, writer):
        outgoing = None
        try:
            head = await asyncio.wait_for(reader.readexactly(4), 10)
            target = grpc_port if head == b"PRI " else http_port
            stream, outgoing = await asyncio.open_connection("127.0.0.1", target)
            outgoing.write(head)
            await asyncio.gather(transfer(reader, outgoing), transfer(stream, writer))
        except (ConnectionError, asyncio.IncompleteReadError, TimeoutError):
            pass
        finally:
            writer.close()
            if outgoing is not None:
                outgoing.close()

    listener = await asyncio.start_server(handle, "127.0.0.1", port)
    relay.endpoint = f"http://127.0.0.1:{listener.sockets[0].getsockname()[1]}"
    ready = dict(endpoint=relay.endpoint, pid=os.getpid())
    if runtime is not None:
        temporary = runtime.with_suffix(".tmp")
        temporary.write_text(json.dumps(ready) + "\n")
        temporary.replace(runtime)
    print(json.dumps(ready), flush=True)
    async with listener:
        await listener.serve_forever()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", type=Path)
    parser.add_argument("--upstream", required=True)
    parser.add_argument("--listen", default="127.0.0.1:0")
    args = parser.parse_args()
    upstream = urlsplit(args.upstream).netloc if "://" in args.upstream else args.upstream
    host, at = args.listen.rsplit(":", 1)
    if host != "127.0.0.1":
        parser.error("the relay listens on 127.0.0.1")
    with grpc.insecure_channel(upstream) as channel, ThreadPoolExecutor(24) as workers:
        relay = Relay(channel)
        service = grpc.server(workers)
        service.add_generic_rpc_handlers((relay,))
        port = service.add_insecure_port("127.0.0.1:0")
        service.start()
        http = http_server(relay, upstream)
        try:
            asyncio.run(serve(relay, port, http.server_port, args.runtime, int(at)))
        finally:
            http.shutdown()
            http.server_close()
            service.stop(0)


if __name__ == "__main__":
    main()
