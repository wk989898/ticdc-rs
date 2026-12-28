"""Exercise one dispatcher with eight internal puller subscriptions."""

import json
import time
from urllib.request import urlopen

from harness import Case
from sql import connect, endpoint, rows

FEED = "puller-span-split"
CDC = "127.0.0.1:8300"


def read(url):
    with urlopen(url, timeout=5) as response:
        return json.load(response)


def wait_for(check):
    deadline = time.monotonic() + 60
    while True:
        try:
            if check():
                return
            error = None
        except OSError as exc:
            error = exc
        if time.monotonic() >= deadline:
            raise AssertionError(f"timed out waiting for {check.__name__}") from error
        time.sleep(1)


def check_replication(case, *, streaming=False):
    target = int(case.timestamp())

    def checkpoint_advanced():
        feed = read(f"http://{CDC}/api/v2/changefeeds/{FEED}?keyspace={case.env['KEYSPACE_NAME']}")
        return int(feed["checkpoint_ts"]) >= target

    wait_for(checkpoint_advanced)
    case.call("query_dispatcher_count", CDC, FEED, 2, 30, "eq")
    query = "SELECT id, val FROM puller_span_split.t ORDER BY id"
    with connect(*endpoint("UP")) as up, connect(*endpoint("DOWN")) as down:
        expected, actual = rows(up, query), rows(down, query)
    if len(expected) != 12288 or expected != actual:
        raise AssertionError(f"row mismatch at {target}, upstream={len(expected)}, downstream={len(actual)}")
    if streaming and expected[:2] != ((0, 100), (2, 202)):
        raise AssertionError(f"missing update/delete/insert at {target}: {expected[:2]}")
    print(f"streaming={streaming} matched {len(actual)} ordered rows past {target}", flush=True)


with Case(__file__) as case:
    case.env["SKIP_TIFLASH"] = "1"
    case.call("start_tidb_cluster", "--workdir", case.work)
    for side in ("UP", "DOWN"):
        case.sql("""CREATE DATABASE puller_span_split;
                    CREATE TABLE puller_span_split.t (id INT PRIMARY KEY CLUSTERED, val INT);""", side)
    case.sql("SPLIT TABLE puller_span_split.t BETWEEN (0) AND (16384) REGIONS 16;")
    table_id = case.call("get_table_id", "puller_span_split", "t", capture=True)
    start = case.timestamp()
    # Cover both sides of every split key and reserve every fourth key for INSERT.
    case.sql("""
        INSERT INTO puller_span_split.t
        WITH RECURSIVE seq(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM seq WHERE n < 127)
        SELECT id, id FROM (SELECT a.n * 128 + b.n AS id FROM seq a CROSS JOIN seq b) AS ids
        WHERE id % 4 != 2;
    """)
    case.server("--config", case.directory / "conf/server.toml", "--failpoint",
                "ticdc-rs/logpuller/scaleDownSpanSplitRegionCounts=return(true)")
    case.call("cdc_cli_changefeed", "create", "-c", FEED, "--start-ts", start,
              "--sink-uri", f"mysql://root@{case.env['DOWN_TIDB_HOST']}:{case.env['DOWN_TIDB_PORT']}/",
              "--config", case.directory / "conf/changefeed.toml")

    def split_subscription_ready():
        tidb = f"{case.env['UP_TIDB_HOST']}:{case.env['UP_TIDB_STATUS']}"
        regions = read(f"http://{tidb}/tables/puller_span_split/t/regions")["record_regions"]
        if len(regions) != 16:
            return False
        # TiDB returns key order, the puller returns lag order.
        ids = [str(region["region_id"]) for region in regions]
        expected = sorted(sorted(ids[i:i + 2]) for i in range(0, 16, 2))
        url = f"http://{CDC}/debug/puller?subscription_limit=20&region_limit=2&keyspace={case.env['KEYSPACE_NAME']}"
        dump = read(url)
        (case.work / "puller.json").write_text(json.dumps(dump, indent=2))
        (case.work / "record_regions.json").write_text(json.dumps(ids))
        children = [s for s in dump["slow_subscriptions"] if s["table_id"] == table_id]
        parents = {s["parent_subscription_id"] for s in children}
        child_ids = {s["subscription_id"] for s in children}
        pairs = sorted(sorted(r["region_id"] for r in s["slow_regions"]) for s in children)
        return (len(parents) == 1 and not parents & {None, "0"} and parents.isdisjoint(child_ids)
                and len(child_ids) == 8 and pairs == expected
                and all(s["initialized"] and s["locked_regions"] == s["initialized_regions"] == 2
                        and s["uncovered_ranges"] == 0 for s in children))

    wait_for(split_subscription_ready)
    print(f"table {table_id} covers 16 ordered Regions in 8 initialized subscriptions", flush=True)
    check_replication(case)
    case.sql("""
        BEGIN;
        UPDATE puller_span_split.t SET val = val + 100;
        DELETE FROM puller_span_split.t WHERE id % 4 = 1;
        INSERT INTO puller_span_split.t SELECT id + 2, id + 202 FROM puller_span_split.t WHERE id % 4 = 0;
        COMMIT;
    """)
    check_replication(case, streaming=True)
    case.finish()
