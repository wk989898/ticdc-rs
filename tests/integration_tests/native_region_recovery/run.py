"""Keep a native low-latency feed running through two online Region splits."""
from datetime import datetime
import re

from harness import Case
from native_server import metadata, native_server, request
from sql import connect, rows


SERVER = "http://127.0.0.1:8300"
NAME = "region-recovery"
FEEDS = SERVER + "/api/v2/changefeeds"
FEED = f"{FEEDS}/{NAME}"
TABLE = "region_recovery.items"


def checkpoint(case, target):
    def reached():
        detail = request(FEED)
        assert detail["state"] != "failed", detail
        return detail["checkpoint_ts"] >= target

    case.wait_for(90, reached, interval=0.25)


def regions(case):
    host = f"http://{case.env['UP_TIDB_HOST']}:{case.env['UP_TIDB_STATUS']}"
    result = request(host + "/tables/region_recovery/items/regions")
    return {r["region_id"] for r in result["record_regions"]}


def verify_resubscription(log, before, after):
    # Bound the assertion to the table's Regions. Unrelated DDL subscriptions
    # can also reset during the test. Wall time includes PD and scheduler lag.
    failed = None
    for line in log.splitlines():
        failure = re.search(r"retry TiKV region (\d+) from resolved (\d+)", line)
        if failure and int(failure[1]) in before:
            failed = datetime.fromisoformat(line.split()[0].replace("Z", "+00:00"))
        registered = re.search(r"resubscribe TiKV region (\d+) from resolved (\d+)", line)
        if failed and registered and int(registered[1]) in after - before:
            resumed = datetime.fromisoformat(line.split()[0].replace("Z", "+00:00"))
            return round((resumed - failed).total_seconds() * 1000, 2)
    raise AssertionError(f"Missing TiKV recovery across split {before} -> {after}")


with Case(__file__) as case:
    case.env["SKIP_TIFLASH"] = "1"
    case.call("start_tidb_cluster", "--workdir", case.work)
    for side in ("UP", "DOWN"):
        case.sql(f"CREATE DATABASE region_recovery; CREATE TABLE {TABLE}"
                 "(id INT PRIMARY KEY CLUSTERED, v INT NOT NULL)", side)
    start = int(case.timestamp())
    with native_server(case, SERVER):
        request(FEEDS, "POST", {
            "changefeed_id": NAME, "start_ts": start, "sink_uri": case.env["DOWNSTREAM"] + "/",
            "replica_config": {"filter": {"rules": [TABLE]}, "performance_mode": "low-latency"},
        })
        case.sql(f"INSERT INTO {TABLE} VALUES " + ",".join(f"({i},{i})" for i in range(128)))
        baseline = int(case.timestamp())
        checkpoint(case, baseline)
        case.wait_for(60, lambda: metadata(case, "status", NAME)["checkpoint-ts"] >= baseline, interval=1)
    gid = metadata(case, "info", NAME)["id"]["id"]
    case.sql(f"UPDATE {TABLE} SET v=v+1")
    case.server()
    checkpoint(case, int(case.timestamp()))
    assert request(FEED)["config"]["performance_mode"] == "low-latency"
    log = case.work / "cdc.log"
    with connect("127.0.0.1", 3306) as down:
        query = f"SELECT id,v FROM {TABLE} ORDER BY id"
        assert rows(down, query) == tuple((i, i + 1) for i in range(128))
        for step, split in enumerate((64, 96), 1):
            before = regions(case)
            offset = log.stat().st_size
            case.sql(f"SPLIT TABLE {TABLE} BY ({split})")
            # Touch both sides of each new boundary and a previously split peer.
            case.sql(f"BEGIN; UPDATE {TABLE} SET v=v+10; DELETE FROM {TABLE} WHERE id={split}; "
                     f"INSERT INTO {TABLE} VALUES ({split},{split + 1 + step * 10}); COMMIT")
            target = int(case.timestamp())
            checkpoint(case, target)
            after = regions(case)
            assert len(after) > len(before), (before, after)
            with log.open("rb") as stream:
                stream.seek(offset)
                elapsed = verify_resubscription(stream.read().decode(errors="replace"), before, after)
            assert rows(down, query) == tuple((i, i + 1 + step * 10) for i in range(128))
            assert metadata(case, "info", NAME)["id"]["id"] == gid
            print("Recovered split", split, "regions", sorted(before), sorted(after),
                  "resubscribe_ms", elapsed, "checkpoint", target, "gid", gid, flush=True)
    case.finish()
