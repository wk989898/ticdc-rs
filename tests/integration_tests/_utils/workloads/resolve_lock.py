"""Leave 10,000 uncommitted TiKV prewrites and split the locked table."""

from contextlib import ExitStack
from importlib import import_module
import json
import os
from pathlib import Path
import random
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from urllib.request import urlopen

import grpc

from sql import connect, endpoint


def encoded_integer(value):
    return ((value ^ (1 << 63)) & ((1 << 64) - 1)).to_bytes(8, "big")


def memcomparable(key):
    encoded = bytearray()
    for index in range(0, len(key) + 1, 8):
        group = key[index:index + 8]
        padding = 8 - len(group)
        encoded.extend(group + bytes(padding) + bytes([255 - padding]))
    return bytes(encoded)


def rpc(channel, path, response, *, stream=False):
    bind = channel.stream_stream if stream else channel.unary_unary
    return bind(path, request_serializer=lambda msg: msg.SerializeToString(), response_deserializer=response.FromString)


def create_locks(pb, table_id):
    prefix = b"t" + encoded_integer(table_id) + b"_r"
    pd_address = f"{os.environ['UP_PD_HOST_1']}:{os.environ['UP_PD_PORT_1']}"
    deadline = time.monotonic() + 120
    with ExitStack() as stack:
        pd = stack.enter_context(grpc.insecure_channel(pd_address))
        members = rpc(pd, "/pdpb.PD/GetMembers", pb.GetMembersResponse)(pb.GetMembersRequest(), timeout=5)
        header = pb.Header(cluster_id=members.header.cluster_id)
        tso = rpc(pd, "/pdpb.PD/Tso", pb.TsoResponse, stream=True)
        region = rpc(pd, "/pdpb.PD/GetRegion", pb.GetRegionResponse)
        store = rpc(pd, "/pdpb.PD/GetStore", pb.GetStoreResponse)
        writers = {}
        index = 0
        while index < 10_000:
            end = min(index + random.randint(1, 1000), 10_000)
            primary = prefix + encoded_integer(index)
            while index < end:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"created only {index} of 10,000 locks")
                key = prefix + encoded_integer(index)
                located = region(pb.GetRegionRequest(header=header, region_key=memcomparable(key)), timeout=5)
                if not located.region.id or not located.leader.store_id:
                    time.sleep(0.1)
                    continue
                store_id = located.leader.store_id
                if store_id not in writers:
                    address = store(pb.GetStoreRequest(header=header, store_id=store_id), timeout=5).store.address
                    channel = stack.enter_context(grpc.insecure_channel(address))
                    writers[store_id] = rpc(channel, "/tikvpb.Tikv/KvPrewrite", pb.PrewriteResponse)
                request = pb.PrewriteRequest(context=pb.Context(region_id=located.region.id,
                                             region_epoch=located.region.region_epoch, peer=located.leader),
                                             primary_lock=primary, lock_ttl=10_000)
                timestamp = next(tso(iter([pb.TsoRequest(header=header, count=1)]), timeout=5)).timestamp
                request.start_version = (timestamp.physical << 18) | timestamp.logical
                size = 0
                for row in range(index, end):
                    key = prefix + encoded_integer(row)
                    if located.region.end_key and memcomparable(key) >= located.region.end_key:
                        break
                    value = b"".join(f"a{random.randrange(26)}".encode() for _ in range(random.randrange(128)))
                    request.mutations.add(key=key, value=value)
                    size += len(key) + len(value)
                    if size >= 16 * 1024:
                        break
                if not request.mutations:
                    raise AssertionError(f"PD returned a region that does not cover row {index}")
                response = writers[store_id](request, timeout=20)
                if response.HasField("region_error"):
                    time.sleep(0.1)
                    continue
                if response.errors:
                    raise AssertionError(f"TiKV prewrite failed for row {index}: {response.errors}")
                index += len(request.mutations)
    print(f"generateLocks done: {index} successful prewrites", flush=True)


def main():
    proto = Path(__file__).with_name("lock_fixture.proto")
    with TemporaryDirectory() as generated, connect(*endpoint("UP"), database="test") as db, db.cursor() as cursor:
        subprocess.run(["protoc", f"--proto_path={proto.parent}", f"--python_out={generated}", str(proto)], check=True)
        sys.path.insert(0, generated)
        pb = import_module("lock_fixture_pb2")
        cursor.execute("CREATE TABLE t1 (a INT PRIMARY KEY)")
        cursor.execute("SPLIT TABLE t1 BETWEEN (0) AND (10000) REGIONS 10")
        host, port = endpoint("UP")[0], os.environ["UP_TIDB_STATUS"]
        with urlopen(f"http://{host}:{port}/schema/test/t1", timeout=10) as response:
            table_id = json.load(response)["id"]
        create_locks(pb, table_id)
        cursor.execute("SPLIT TABLE test.t1 BETWEEN (0) AND (20000) REGIONS 20")
        time.sleep(12)
        cursor.execute("CREATE TABLE finish_mark (a INT PRIMARY KEY)")
        cursor.execute("INSERT INTO finish_mark VALUES (1)")
        cursor.execute("CREATE TABLE t2 (a INT PRIMARY KEY)")


if __name__ == "__main__":
    main()
