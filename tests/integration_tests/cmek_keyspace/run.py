"""Exercise encrypted Next Generation keyspaces with a private local KMS."""

from contextlib import ExitStack
import json
import re
import subprocess
import time

from harness import Case
from sql import connect, rows


KMS = "http://127.0.0.1:18080"
SINK = "mysql://root@127.0.0.1:14002/"
SPILL = "ticdc-rs/eventservice/PauseAfterLargeTxnSpillAppend"


def stop(process):
    process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def create_key(case):
    result = case.cdc_json("curl", "-fsS", KMS, "-H", "Content-Type: application/x-amz-json-1.1",
                           "-H", "X-Amz-Target: TrentService.CreateKey", "-d", "{}")
    key = result["KeyMetadata"]["KeyId"]
    if not key:
        raise AssertionError("local KMS did not create a key")
    return key


def start_keyspace(case, stack, name, pd, key, port, worker):
    endpoint = f"http://127.0.0.1:{pd}/pd/api/v2/keyspaces"
    encryption = dict(enabled=True, cmek_id=key, vendor="aws", region="eu-west-2", endpoint=KMS)
    body = {"name": name, "config": {"encryption": json.dumps(encryption)}}
    case.call("curl", "-fsS", endpoint, "-H", "Content-Type: application/json", "-d", json.dumps(body))

    def ready():
        spaces = case.cdc_json("curl", "-fsS", endpoint)["keyspaces"]
        return any(space["name"] == name and space["state"] == "ENABLED" and space.get("id") is not None
                   and json.loads(space["config"]["encryption"])["enabled"] for space in spaces)

    case.wait_for(60, ready, interval=2)
    config = case.work / f"{name}.toml"
    config.write_text(f'keyspace-name = "{name}"\nsocket = "/tmp/{name}.sock"\n'
                      f'tikv-worker-url = "http://127.0.0.1:{worker}"\n'
                      'enable-telemetry = false\n[security]\nenable-sem = false\n')
    server = case.spawn(("tidb-server", "-P", port, "-config", config, "--store", "tikv",
                         "--path", f"127.0.0.1:{pd}", "--status", port + 1000,
                         "--log-file", case.work / f"{name}.log"),
                        {"output": (case.work / f"{name}.stdout", "wb"), "stderr": subprocess.STDOUT})
    stack.callback(stop, server)
    case.call("check_tidb_health", "127.0.0.1", port, 60)


def encrypted_spill(case):
    # The Rust sorter stores pending rows in RocksDB or redb. Inspect the
    # committed records while the writer is paused and before cleanup.
    records = 0
    for path in (case.work / "cdc_data").rglob("*"):
        if path.suffix not in (".sst", ".blob", ".redb"):
            continue
        try:
            data = path.read_bytes()
        except FileNotFoundError:
            continue  # A background compaction retired this file.
        if b"cmek-spill-before-" in data or b"cmek-spill-after-" in data:
            raise AssertionError(f"plaintext payload in {path}")
        for match in re.finditer(rb"\xffSRC\x04(.)(...)", data, re.DOTALL):
            version, key_id = match.groups()
            if not version[0] or version[0] != key_id[-1]:
                raise AssertionError(f"invalid encrypted sorter header in {path}")
            records += 1
    return records > 0


def replicate(case, mode, port, space):
    case.server("--config", case.directory / f"conf/cdc_{mode}.toml",
                "--logsuffix", "" if mode == "valid" else "-invalid")
    feed = f"cmek-{mode}"
    case.call("run_cdc_cli", "changefeed", "-k", space, "create", "--sink-uri", SINK, "-c", feed)
    database = f"cmek_{mode}"
    with connect("127.0.0.1", port) as db:
        rows(db, f"CREATE DATABASE {database}")
        rows(db, f"USE {database}")
        rows(db, "CREATE TABLE t (id BIGINT PRIMARY KEY, name VARCHAR(64))")
        rows(db, "INSERT INTO t VALUES (1,'apple'),(2,'banana')")
        if mode == "valid":
            case.call("check_table_exists", "cmek_valid.t", "127.0.0.1", 14002, 90)
            rows(db, "CREATE TABLE spill_table (id BIGINT PRIMARY KEY, uk BIGINT NOT NULL UNIQUE, payload LONGTEXT)")
            case.call("enable_failpoint", "--name", SPILL, "--expr", "pause")
            try:
                db.begin()
                with db.cursor() as cursor:
                    cursor.executemany("INSERT INTO spill_table VALUES (%s,%s,%s)",
                                       [(i, i, "cmek-spill-before-" + "a" * 1024) for i in range(1, 2049)])
                db.commit()
                rows(db, "UPDATE spill_table SET uk=uk+1000000, payload=CONCAT('cmek-spill-after-',REPEAT('b',1024))")
                case.wait_for(60, lambda: encrypted_spill(case), interval=1)
            finally:
                case.call("disable_failpoint", "--name", SPILL)
            case.compare("conf/diff_config.toml", 180)
        else:
            with connect("127.0.0.1", 14002) as down:
                for _ in range(30):
                    if rows(down, "SELECT 1 FROM information_schema.tables "
                                  "WHERE table_schema='cmek_invalid' AND table_name='t'"):
                        raise AssertionError("unavailable KMS did not prevent replication")
                    time.sleep(2)
            if "failed to decrypt master key" not in (case.work / "cdc-invalid.log").read_text():
                raise AssertionError("no KMS failure observed for the invalid endpoint")
    case.call("timeout", "-k", "5", "30", "run_cdc_cli", "changefeed", "-k", space, "remove", "-c", feed,
              check=mode == "valid")
    case.call("cleanup_process", case.binary)


with Case(__file__) as case, ExitStack() as stack:
    if case.env["NEXT_GEN"] != "1":
        raise RuntimeError("cmek_keyspace requires --nextgen")
    case.env.update(AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test", AWS_EC2_METADATA_DISABLED="true")
    store = case.work / "local-kms"
    store.mkdir()
    kms = case.spawn(("local-kms",), {"env": {"KMS_DATA_PATH": str(store), "PORT": "18080"},
                                     "output": (case.work / "kms.log", "wb"), "stderr": subprocess.STDOUT})
    stack.callback(stop, kms)
    case.call("check_port_available", "127.0.0.1", 18080, "waiting for local KMS", 60)
    case.call("start_tidb_cluster", "--workdir", case.work, "--pd-config", case.directory / "conf/pd_config.toml")
    upstream = create_key(case)
    # Only the second CDC server uses a bad endpoint. TiKV must still accept both workloads.
    start_keyspace(case, stack, "keyspace-foo", 2379, upstream, 14001, 20170)
    start_keyspace(case, stack, "keyspace-foo-invalid", 2379, upstream, 14011, 20170)
    start_keyspace(case, stack, "keyspace-bar", 2479, create_key(case), 14002, 21170)
    replicate(case, "valid", 14001, "keyspace-foo")
    replicate(case, "invalid", 14011, "keyspace-foo-invalid")
    case.call("check_logs", case.work)
    case.success()
