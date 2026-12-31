"""Move one Region leader to another TiKV already serving the same native feed."""
import re

from harness import Case
from latency import start_cluster
from native_server import metadata, native_server, request
from sql import connect, rows


SERVER = "http://127.0.0.1:8300"
NAME = "leader-change"
FEEDS = SERVER + "/api/v2/changefeeds"
FEED = f"{FEEDS}/{NAME}"
TABLE = "leader_test.items"


def checkpoint(case, target):
    def reached():
        detail = request(FEED)
        assert detail["state"] != "failed", detail
        return detail["checkpoint_ts"] >= target

    case.wait_for(120, reached, interval=0.25)


def region(case, ident):
    return request(f"{case.env['PD']}/pd/api/v1/region/id/{ident}")


def leader(case, ident):
    return region(case, ident)["leader"]["store_id"]


def transfer(case, ident, store):
    request(case.env["PD"] + "/pd/api/v1/operators", "POST", {
        "name": "transfer-leader", "region_id": ident, "to_store_id": store,
    })
    case.wait_for(80, lambda: leader(case, ident) == store, interval=0.25)


def replicated(case, ident):
    info = region(case, ident)
    return (len(info.get("peers", [])) == 3 and not info.get("pending_peers")
            and not info.get("down_peers") and all(p["role_name"] == "Voter" for p in info["peers"]))


with Case(__file__) as case:
    case.env["SKIP_TIFLASH"] = "1"
    start_cluster(case)
    # Only the upstream of this isolated Classic cluster has three stores.
    request(case.env["PD"] + "/pd/api/v1/config", "POST", {"leader-schedule-limit": 0})
    request(case.env["PD"] + "/pd/api/v1/config/replicate", "POST", {"max-replicas": 3})
    for side in ("UP", "DOWN"):
        case.sql(f"CREATE DATABASE leader_test; CREATE TABLE {TABLE}"
                 "(id INT PRIMARY KEY CLUSTERED, v INT NOT NULL)", side)
    case.sql(f"SPLIT TABLE {TABLE} BY (32),(64),(96)")
    host = f"http://{case.env['UP_TIDB_HOST']}:{case.env['UP_TIDB_STATUS']}"
    ids = [r["region_id"] for r in request(host + "/tables/leader_test/items/regions")["record_regions"]]
    assert len(ids) >= 4, ids
    case.wait_for(120, lambda: all(replicated(case, i) for i in ids), interval=0.5)
    # Keep a second Region on each store so both CDC streams stay open.
    stores = sorted(p["store_id"] for p in region(case, ids[0])["peers"])
    for i, ident in enumerate(ids[:4]):
        dest = stores[i % 2]
        if leader(case, ident) != dest:
            transfer(case, ident, dest)
    print("Replicated Regions", ids, stores, flush=True)
    with native_server(case, SERVER):
        request(FEEDS, "POST", {
            "changefeed_id": NAME, "start_ts": int(case.timestamp()),
            "sink_uri": case.env["DOWNSTREAM"] + "/",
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
    log = case.work / "cdc.log"
    with connect("127.0.0.1", 3306) as down:
        for step in range(2):
            leaders = {i: leader(case, i) for i in ids}
            old = leaders[ids[step]]
            dest = next(v for v in leaders.values() if v != old)
            ident = ids[step]
            offset = log.stat().st_size
            transfer(case, ident, dest)
            case.sql(f"UPDATE {TABLE} SET v=v+10")
            target = int(case.timestamp())
            checkpoint(case, target)
            assert rows(down, f"SELECT id,v FROM {TABLE} ORDER BY id") == tuple(
                (i, i + 1 + 10 * (step + 1)) for i in range(128))
            assert metadata(case, "info", NAME)["id"]["id"] == gid
            with log.open("rb") as f:
                f.seek(offset)
                detail = f.read().decode(errors="replace")
            failed = re.search(rf"retry TiKV region {ident} from resolved (\d+) .*not_leader: Some", detail)
            assert failed, ident
            assert (f"redirect TiKV region {ident} from resolved {failed[1]} to known store {dest}"
                    in detail), (ident, failed[1], dest)
            assert f"resubscribe TiKV region {ident} " not in detail, ident
            print("Transferred leader", ident, old, dest, "checkpoint", target, "128 rows", flush=True)
    case.finish()
