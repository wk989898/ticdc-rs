"""Resume a named NextGen keyspace from the checkpoint stored by Go TiCDC."""
import base64
import json
import re
import subprocess

from harness import Case
from native_server import metadata, native_server, request
from sql import connect, rows


SERVER = "http://127.0.0.1:8300"
FEEDS = SERVER + "/api/v2/changefeeds"
NAME = "handoff"


def durable_checkpoint(case):
    # PD has no HTTP etcd gateway in this profile. There is one changefeed
    # in this cluster. The same prefix can contain binary catalog records.
    response = subprocess.check_output(
        ["etcdctl", "--endpoints", case.env["PD"], "get", "--prefix",
         "/tidb/ticdc-rs/default/checkpoints/", "--write-out=json"], env=case.env)
    values = (base64.b64decode(kv["value"]) for kv in json.loads(response).get("kvs", []))
    records = (json.loads(data) for data in values if data.startswith(b"{"))
    saved = [r["checkpoint"] for r in records if "identity" in r and "checkpoint" in r]
    assert len(saved) <= 1, saved
    return saved[0] if saved else 0


def verify(case):
    if case.env["NEXT_GEN"] != "1":
        raise RuntimeError("native_keyspace_cutover requires --nextgen")
    space = case.env["KEYSPACE_NAME"]
    scope = f"?keyspace={space}"
    detail = f"{FEEDS}/{NAME}{scope}"

    def caught_up(goal):
        state = request(detail)
        if state["state"] == "failed":
            raise AssertionError(state["error"])
        return state["checkpoint_ts"] >= goal

    case.call("start_tidb_cluster", "--workdir", case.work)
    for side in ("UP", "DOWN"):
        case.sql("CREATE DATABASE handoff; CREATE TABLE handoff.t(id INT PRIMARY KEY, v INT)", side)
    start = int(case.timestamp())
    with native_server(case, SERVER, space):
        request(FEEDS + scope, "POST", {"changefeed_id": NAME, "start_ts": start,
                "sink_uri": case.env["DOWNSTREAM"] + "/",
                "replica_config": {"filter": {"rules": ["handoff.t"]}, "performance_mode": "low-latency"}})
        case.sql("INSERT INTO handoff.t VALUES (1,10),(2,20),(3,30)")
        goal = int(case.timestamp())
        case.wait_for(90, lambda: caught_up(goal), interval=1)

    original = metadata(case, "info", NAME, space)
    saved = metadata(case, "status", NAME, space)["checkpoint-ts"]
    keyspace_id = request(case.env["PD"] + "/pd/api/v2/keyspaces/" + space)["id"]
    assert original["keyspace-id"] == keyspace_id > 0
    assert saved >= goal > start
    assert original["id"]["display"]["keyspace"] == space
    print("Go saved", space, keyspace_id, original["id"]["id"], saved, flush=True)
    with connect(case.env["DOWN_TIDB_HOST"], int(case.env["DOWN_TIDB_PORT"])) as down:
        assert rows(down, "SELECT * FROM handoff.t ORDER BY id") == ((1, 10), (2, 20), (3, 30))
        # Keep a downstream-only sentinel in an untouched row. Replaying
        # the original INSERT in safe mode would clobber it.
        rows(down, "UPDATE handoff.t SET v=303 WHERE id=3")
        down.commit()
        case.sql("UPDATE handoff.t SET v=11 WHERE id=1; DELETE FROM handoff.t WHERE id=2; "
                 "ALTER TABLE handoff.t ADD COLUMN n INT DEFAULT 7; INSERT INTO handoff.t VALUES (4,40,8)")
        for attempt in range(2):
            goal = int(case.timestamp())
            suffix = "-restart" if attempt else ""
            case.server("--logsuffix", suffix)
            case.wait_for(90, lambda: caught_up(goal), interval=1)
            case.wait_for(30, lambda: durable_checkpoint(case) >= goal, interval=1)
            log = (case.work / f"cdc{suffix}.log").read_text(errors="replace")
            starts = re.findall(r"native region startup region=\d+ checkpoint=\d+ global_checkpoint=(\d+)", log)
            assert starts and int(starts[0]) == saved, (starts, saved)
            info = metadata(case, "info", NAME, space)
            assert info["id"] == original["id"] and info["keyspace-id"] == keyspace_id
            assert request(detail)["config"]["performance_mode"] == "low-latency"
            assert rows(down, "SELECT * FROM handoff.t ORDER BY id") == (
                (1, 11, 7), (3, 303, 7), (4, 40, 8 + attempt))
            print("Rust resumed", space, attempt, "from", saved, "durable", durable_checkpoint(case), flush=True)
            if not attempt:
                case.call("cleanup_process", case.binary)
                saved = durable_checkpoint(case)
                assert saved >= goal
                case.sql("UPDATE handoff.t SET n=9 WHERE id=4")
    case.finish()


with Case(__file__) as case:
    verify(case)
