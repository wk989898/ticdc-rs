"""Leave a real Go redo tail undelivered. Compare offline apply to online failover."""
from contextlib import ExitStack
import hashlib
import json
import shutil

from azurite import download_blobs, start_azurite
from harness import Case
from native_server import metadata, native_server, request
from sql import connect, rows

SERVER = "http://127.0.0.1:8300"
FEEDS = SERVER + "/api/v2/changefeeds"
NAME = "redo-gap"
TABLE = "redo_gap.events"
BASELINE = (f"CREATE DATABASE redo_gap; CREATE TABLE {TABLE}(id INT PRIMARY KEY,v INT); "
            f"INSERT INTO {TABLE} VALUES (1,10),(2,20)")


def contents(down):
    return rows(down, f"SELECT * FROM {TABLE} ORDER BY id")


def hashes(root):
    return {p: hashlib.sha256(p.read_bytes()).digest() for p in root.rglob("*") if p.is_file()}


def caught_up(goal):
    detail = request(f"{FEEDS}/{NAME}")
    assert detail["state"] != "failed", detail.get("error")
    return detail["checkpoint_ts"] >= goal


with Case(__file__) as case, ExitStack() as cleanup:
    case.call("start_tidb_cluster", "--workdir", case.work)
    mirror = case.work / "mirror"
    archive = mirror / "go-redo"
    storage = archive.as_uri()
    if case.sink == "storage":
        storage = "azblob://handoff/go-redo?" + start_azurite(case)
        case.env["REDO_CACHE_DIR"] = str(case.work / "cache")

    def archive_hashes():
        if case.sink == "storage":
            download_blobs(case, mirror)
        return hashes(archive)

    for side in ("UP", "DOWN"):
        case.sql(BASELINE, side)
    start = int(case.timestamp())

    def read_meta():
        return json.loads(case.call(case.binary, "redo", "meta", "--storage", storage,
                                    "--format=json", capture=True))

    # Hold the first update at the SQL sink while the independent redo writer
    # flushes the whole transaction. The Go process exits before the lock owner.
    with connect("127.0.0.1", 3306) as down:
        with native_server(case, SERVER):
            request(FEEDS, "POST", {
                "changefeed_id": NAME, "start_ts": start, "sink_uri": case.env["DOWNSTREAM"] + "/",
                "replica_config": {"filter": {"rules": [TABLE]},
                                   "consistent": {"level": "eventual", "storage": storage}}})
            ready = int(case.timestamp())
            case.wait_for(60, lambda: caught_up(ready), interval=1)
            rows(down, "BEGIN PESSIMISTIC")
            rows(down, f"SELECT * FROM {TABLE} WHERE id=1 FOR UPDATE")
            case.sql(f"BEGIN; UPDATE {TABLE} SET v=11 WHERE id=1; DELETE FROM {TABLE} WHERE id=2; "
                     f"INSERT INTO {TABLE} VALUES (3,30); COMMIT")
            goal = int(case.timestamp())
            case.wait_for(60, lambda: read_meta()["resolved"] >= goal, interval=1)
            assert not caught_up(goal)
        down.rollback()
        assert contents(down) == ((1, 10), (2, 20)), contents(down)

    meta = read_meta()
    saved = metadata(case, "status", NAME)["checkpoint-ts"]
    gid = metadata(case, "info", NAME)["id"]["id"]
    assert meta["capture"]["native"] and meta["checkpoint"] < goal <= meta["resolved"]
    assert start <= saved < goal
    original = archive_hashes()
    print("Redo gap", start, saved, meta["checkpoint"], goal, meta["resolved"], len(original), flush=True)

    replay = storage
    if case.sink != "storage":
        copy = case.work / "replay"
        shutil.copytree(archive, copy)
        replay = copy.as_uri()
    second = case.spawn(("tidb-server", "-P", "3307", "--status", "10307", "--store", "unistore",
                         "--path", case.work / "offline", "--socket", case.work / "offline.sock",
                         "--log-file", case.work / "offline.log"))
    cleanup.callback(second.wait)
    cleanup.callback(second.kill)
    case.call("check_tidb_health", "127.0.0.1", "3307", "60")
    with connect("127.0.0.1", 3307) as offline, connect("127.0.0.1", 3306) as down:
        for query in BASELINE.split("; "):
            rows(offline, query)
        case.call(case.binary, "redo", "apply", "--storage", replay,
                  "--tmp-dir", case.work / "apply", "--sink-uri", "mysql://root@127.0.0.1:3307/")
        assert contents(offline) == ((1, 11), (3, 30)), contents(offline)
        case.env.update(UPSTREAM="mysql://root@127.0.0.1:1", STATUS="http://127.0.0.1:1")
        case.server()
        case.wait_for(90, lambda: caught_up(goal), interval=1)
        assert metadata(case, "info", NAME)["id"]["id"] == gid
        assert contents(down) == contents(offline), (contents(down), contents(offline))
        print("Redo offline and online rows", contents(offline), contents(down), flush=True)
        case.sql(f"INSERT INTO {TABLE} VALUES (4,40)")
        goal = int(case.timestamp())
        case.wait_for(90, lambda: caught_up(goal), interval=1)
        assert contents(down) == ((1, 11), (3, 30), (4, 40))
        current = archive_hashes()
        assert original.items() <= current.items()
        if case.sink == "storage":
            assert any(path.name == "control.json" for path in current.keys() - original.keys())
            print("Azure redo original objects preserved", len(original), flush=True)
    case.finish()
