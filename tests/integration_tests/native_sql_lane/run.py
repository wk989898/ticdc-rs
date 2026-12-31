"""Exercise TiDB session locks across native handoff, bursts, a competing connection and DDL."""
import re

from harness import Case
from latency import start_cluster
from native_server import metadata, native_server, request
from sql import connect, rows


SERVER = "http://127.0.0.1:8300"
NAME = "lane-recovery"
FEEDS = SERVER + "/api/v2/changefeeds"
FEED = f"{FEEDS}/{NAME}"
TABLE = "lane_test.items"


def checkpoint(case, target):
    def reached():
        detail = request(FEED)
        assert detail["state"] != "failed", detail
        return detail["checkpoint_ts"] >= target

    case.wait_for(120, reached, interval=0.25)


with Case(__file__) as case:
    case.env["SKIP_TIFLASH"] = "1"
    start_cluster(case)
    for side in ("UP", "DOWN"):
        case.sql(f"CREATE DATABASE lane_test; CREATE TABLE {TABLE}(id INT PRIMARY KEY, v INT)", side)
    with native_server(case, SERVER):
        request(FEEDS, "POST", {
            "changefeed_id": NAME, "start_ts": int(case.timestamp()),
            "sink_uri": case.env["DOWNSTREAM"] + "/",
            "replica_config": {"filter": {"rules": [TABLE]}, "performance_mode": "low-latency"},
        })
        case.sql(f"INSERT INTO {TABLE} VALUES(0,0)")
        baseline = int(case.timestamp())
        checkpoint(case, baseline)
        case.wait_for(60, lambda: metadata(case, "status", NAME)["checkpoint-ts"] >= baseline, interval=1)

    gid = metadata(case, "info", NAME)["id"]["id"]
    case.server()
    log = case.work / "cdc.log"
    with connect("127.0.0.1", 4000) as up, connect("127.0.0.1", 3306) as down:
        # Each next write follows visibility. One large delivery cannot satisfy this check.
        for i in range(1, 41):
            rows(up, f"INSERT INTO {TABLE} VALUES (%s,%s)", (i, i))
            case.wait_for(1000, lambda: rows(down, f"SELECT v FROM {TABLE} WHERE id=%s", (i,)) == ((i,),),
                          interval=0.01)
        text = log.read_text(errors="replace")
        reused = re.findall(r"reused native SQL lane revision=\d+ connection=(\d+) lock=(ticdc-rs:[0-9a-f]{40})", text)
        assert reused and all(int(conn) > 1 for conn, _ in reused), reused
        assert "matched validated TiDB target" in text
        key = reused[-1][1]
        # An idle writer must release its actual session lock even without a new request.
        assert rows(down, "SELECT GET_LOCK(%s,5)", (key,)) == ((1,),)
        assert rows(down, "SELECT RELEASE_LOCK(%s)", (key,)) == ((1,),)

        # Each transaction changes both rows. A batch must release the lock
        # before the dispatcher reports completion, even during a burst.
        offset = log.stat().st_size
        for step in range(8):
            rows(up, f"UPDATE {TABLE} SET v=1-v WHERE id IN (0,1)")

            def delivered():
                with log.open("rb") as f:
                    f.seek(offset)
                    return f.read().count(b" rows=2 commits=1 ") == step + 1

            case.wait_for(1000, delivered, interval=0.01)
            assert rows(down, "SELECT IS_USED_LOCK(%s)", (key,)) == ((None,),)
            assert rows(down, f"SELECT v FROM {TABLE} WHERE id IN (0,1) ORDER BY id") == (
                (1 - step % 2,), (step % 2,))
        with log.open("rb") as f:
            f.seek(offset)
            # Log buffering can outlast the idle timeout. An unlocked
            # session alone does not prove the batch released it on return.
            _, first, burst = f.read().partition(b" rows=2 commits=1 ")
            assert first and burst.count(b" rows=2 commits=1 ") == 7
            assert b"reused native SQL lane" not in burst
            assert b"released idle native SQL lane" not in burst
        print("Native SQL lane released after 8 two-row transactions", flush=True)

        assert rows(down, "SELECT GET_LOCK(%s,5)", (key,)) == ((1,),)
        try:
            rows(up, f"INSERT INTO {TABLE} VALUES (41,41)")
            target = int(case.timestamp())

            def waiting():
                result = rows(down, "SELECT count(*) FROM information_schema.processlist "
                              "WHERE ID<>CONNECTION_ID() AND LOWER(INFO) LIKE '%%get_lock(%%' "
                              "AND LOWER(INFO) LIKE '%%connection_id()%%'")
                return result[0][0] > 0

            case.wait_for(200, waiting, interval=0.01)
            assert rows(down, f"SELECT v FROM {TABLE} WHERE id=41") == ()
            assert request(FEED)["checkpoint_ts"] < target
        finally:
            assert rows(down, "SELECT RELEASE_LOCK(%s)", (key,)) == ((1,),)

        checkpoint(case, target)
        assert rows(down, f"SELECT v FROM {TABLE} WHERE id=41") == ((41,),)
        rows(up, f"ALTER TABLE {TABLE} ADD COLUMN extra INT DEFAULT 7")
        rows(up, f"UPDATE {TABLE} SET extra=9 WHERE id=41")
        checkpoint(case, int(case.timestamp()))
        assert rows(down, f"SELECT * FROM {TABLE} ORDER BY id") == tuple(
            (i, i, 7 if i < 41 else 9) for i in range(42))
        assert metadata(case, "info", NAME)["id"]["id"] == gid
        print("Native SQL lane verified", len(reused), "reuses, blocked checkpoint, DDL and 42 rows", flush=True)
    case.finish()
