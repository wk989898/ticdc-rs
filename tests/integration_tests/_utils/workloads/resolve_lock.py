"""Leave expired prewrites on a split table and behind live shared readers."""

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


def shared_readers(pb, pd, header, tso, region, store, table_id):
    if os.environ.get("NEXT_GEN") == "1":
        return
    stores = rpc(pd, "/pdpb.PD/GetAllStores", pb.GetAllStoresResponse)(
        pb.GetAllStoresRequest(header=header, exclude_tombstone_stores=True), timeout=5).stores
    versions = [s.version for s in stores if not any(
        label.key == "engine" and label.value == "tiflash" for label in s.labels)]
    if not versions:
        raise AssertionError("no TiKV stores in PD")
    if any(int(version.lstrip("v").split(".")[0]) < 9 for version in versions):
        print(f"Shared readers require Classic TiKV 9+, stores: {versions}", flush=True)
        return

    prefix = b"t" + encoded_integer(table_id) + b"_r"
    first, marker = prefix + encoded_integer(0), prefix + encoded_integer(20_000)
    # A page of 1,024 holders ends partway through row 12. All holders,
    # the short-lived Put and the marker must share a Region.
    count = 16 * 80
    timestamp = next(tso(iter([pb.TsoRequest(header=header, count=count)]), timeout=5)).timestamp
    last = (timestamp.physical << 18) | timestamp.logical
    start = time.monotonic()
    index = 0
    while index <= count:
        if time.monotonic() - start > 90:
            raise TimeoutError(f"shared lock setup stalled at {index}/{count}")
        location = region(pb.GetRegionRequest(header=header, region_key=memcomparable(first)), timeout=5)
        if not location.leader.store_id:
            time.sleep(0.1)
            continue
        if location.region.end_key and location.region.end_key <= memcomparable(marker):
            raise AssertionError("shared reader and marker keys span multiple Regions")
        context = pb.Context(region_id=location.region.id, region_epoch=location.region.region_epoch,
                             peer=location.leader)
        address = store(pb.GetStoreRequest(header=header, store_id=location.leader.store_id), timeout=5).store.address
        with grpc.insecure_channel(address) as channel:
            lock = rpc(channel, "/tikvpb.Tikv/KvPessimisticLock", pb.PessimisticLockResponse)
            put = rpc(channel, "/tikvpb.Tikv/KvPrewrite", pb.PrewriteResponse)
            while index <= count:
                if index < count:
                    ts = last - count + index + 1
                    key = prefix + encoded_integer(index // 80)
                    response = lock(pb.PessimisticLockRequest(
                        context=context, mutations=[pb.Mutation(key=key, op=pb.SharedPessimisticLock)],
                        primary_lock=key, start_version=ts, for_update_ts=ts, lock_ttl=300_000, is_first_lock=True),
                        timeout=20)
                else:
                    timestamp = next(tso(iter([pb.TsoRequest(header=header, count=1)]), timeout=5)).timestamp
                    ts = (timestamp.physical << 18) | timestamp.logical
                    key = prefix + encoded_integer(10_000)
                    response = put(pb.PrewriteRequest(
                        context=context, mutations=[pb.Mutation(key=key, value=b"pending")],
                        primary_lock=key, start_version=ts, lock_ttl=10_000), timeout=20)
                if response.HasField("region_error"):
                    time.sleep(0.1)
                    break
                if response.errors:
                    raise AssertionError(f"shared lock workload failed at {index}: {response.errors}")
                index += 1
            if index > count:
                scan = rpc(channel, "/tikvpb.Tikv/KvScanLock", pb.ScanLockResponse)
                page = scan(pb.ScanLockRequest(context=context, max_version=ts, start_key=first,
                                               end_key=marker, limit=count + 1), timeout=20)
                if page.HasField("region_error") or page.HasField("error"):
                    raise AssertionError(f"shared lock scan failed: {page.region_error} {page.error}")
                readers = sum(len(item.shared_lock_infos) for item in page.locks)
                if readers != count or page.locks[-1].key != key or page.locks[-1].lock_version != ts:
                    raise AssertionError(f"expected {count} live readers followed by a Put, saw {readers} readers")
    print(f"Created {count} shared readers before a short-lived Put in Region {context.region_id}", flush=True)


def create_locks(pb, table_id, shared_table_id):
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
        shared_readers(pb, pd, header, tso, region, store, shared_table_id)
    print(f"generateLocks done: {index} successful prewrites", flush=True)


def main():
    proto = Path(__file__).with_name("lock_fixture.proto")
    with TemporaryDirectory() as generated, connect(*endpoint("UP"), database="test") as db, db.cursor() as cursor:
        subprocess.run(["protoc", f"--proto_path={proto.parent}", f"--python_out={generated}", str(proto)], check=True)
        sys.path.insert(0, generated)
        pb = import_module("lock_fixture_pb2")
        cursor.execute("CREATE TABLE t1 (a INT PRIMARY KEY)")
        cursor.execute("CREATE TABLE t_shared (a INT PRIMARY KEY)")
        cursor.execute("SPLIT TABLE t1 BETWEEN (0) AND (10000) REGIONS 10")
        host, port = endpoint("UP")[0], os.environ["UP_TIDB_STATUS"]
        def table_id(name):
            with urlopen(f"http://{host}:{port}/schema/test/{name}", timeout=10) as response:
                return json.load(response)["id"]

        create_locks(pb, table_id("t1"), table_id("t_shared"))
        cursor.execute("SPLIT TABLE test.t1 BETWEEN (0) AND (20000) REGIONS 20")
        time.sleep(12)
        cursor.execute("INSERT INTO t_shared VALUES (20000)")
        cursor.execute("CREATE TABLE finish_mark (a INT PRIMARY KEY)")
        cursor.execute("INSERT INTO finish_mark VALUES (1)")
        cursor.execute("CREATE TABLE t2 (a INT PRIMARY KEY)")


if __name__ == "__main__":
    main()
