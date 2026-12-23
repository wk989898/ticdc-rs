"""A moved idle span must publish the schema used by both writers (TiCDC #6658)."""

import json

from cdc_api import Client
from harness import Case
from sql import connect, endpoint, rows


FEED = "storage-split-span-schema"
TABLE = "storage_split_span_schema.t"


def assignments(case, node, table):
    url = f"http://127.0.0.1:830{node}/api/rust/source/subscriptions"
    return {item["assignment"]["replica"]: item["checkpoint"]
            for item in case.cdc_json("curl", "-fsS", url)["items"]
            if item.get("assignment") and str(item["assignment"]["table"]) == table}


def durable(directory, key):
    # Rust indexes are per storage session, independent of the source replica ID.
    for index in directory.glob("meta/CDC_*.index"):
        file = directory / index.read_text().strip()
        if file.is_file() and any(msg.get("type") == "INSERT" and any(int(row["id"]) == key for row in msg["data"])
                                  for msg in map(json.loads, file.read_text().splitlines())):
            return True
    return False


with Case(__file__) as case:
    case.env["SKIP_TIFLASH"] = "1"
    case.call("start_tidb_cluster", "--workdir", case.work)
    for side in ("UP", "DOWN"):
        case.sql(f"CREATE DATABASE {case.name}; CREATE TABLE {TABLE} (id INT PRIMARY KEY CLUSTERED)", side)
    case.sql(f"SPLIT TABLE {TABLE} BY (0)")
    table = case.call("get_table_id", case.name, "t", capture=True)
    for node in (0, 1):
        case.server("--logsuffix", node, "--addr", f"127.0.0.1:830{node}",
                    "--config", case.directory / "conf/server.toml")
    api = Client()
    case.wait_for(60, lambda: len(api.request("GET", "/captures")["items"]) == 2, interval=1)
    start = int(case.timestamp())
    root = case.work / "storage_test"
    folder = root / case.name / "t"
    uri = root.as_uri() + "?flush-interval=1s&enable-tidb-extension=true"
    config = case.directory / "conf/changefeed.toml"
    case.call("cdc_cli_changefeed", "create", "-c", FEED, "--start-ts", start, "--sink-uri", uri, "--config", config)
    case.call("query_dispatcher_count", "127.0.0.1:8300", FEED, 3, 60, "eq")
    case.wait_for(60, lambda: all(list(assignments(case, n, table).values()) == [start] for n in (0, 1)), interval=1)
    retained, moved = [next(iter(assignments(case, n, table))) for n in (0, 1)]
    # A split at zero assigns -1 to the lower span and +1 to the upper span.
    plan = case.cdc_json("curl", "-fsS", f"http://127.0.0.1:8300/api/rust/changefeeds/{FEED}/source-spans")
    spans = sorted(plan["plan"]["tables"][table]["spans"], key=lambda s: s["span"]["start"])
    if len(spans) != 2 or retained == moved or {s["id"] for s in spans} != {retained, moved}:
        raise AssertionError(f"expected one dispatcher per span: {spans}")
    moved_key = -1 if spans[0]["id"] == moved else 1
    case.wait_for(60, lambda: api.request("GET", f"/changefeeds/{FEED}")["checkpoint_ts"] > start + (1000 << 18),
                  interval=1)
    case.call("move_split_table_with_retry", "127.0.0.1:8300", table, FEED, 10)
    def relocated():
        current = assignments(case, 0, table)
        return (set(current) == {retained, moved} and current[moved] > start
                and not assignments(case, 1, table))

    case.wait_for(60, relocated, interval=1)
    if list(folder.glob("meta/schema_*.json")):
        raise AssertionError("schema published before either span wrote a row")
    # The Rust sink keys the file by TableVersion, not the subscription start TSO.
    first = None
    for key in (moved_key, -moved_key):
        case.sql(f"INSERT INTO {TABLE} VALUES ({key})")
        case.wait_for(60, lambda: list(folder.glob("meta/schema_*.json")), interval=1)
        schemas = list(folder.glob("meta/schema_*.json"))
        if len(schemas) != 1 or (first and first != schemas[0]):
            raise AssertionError(f"expected one shared schema, got {schemas}")
        first = schemas[0]
        version = json.loads(first.read_text())["TableVersion"]
        if not version or not first.name.startswith(f"schema_{version}_"):
            raise AssertionError(f"invalid version {version} for {first}")
        case.wait_for(60, lambda: durable(folder / str(version), key), interval=1)
        if list(folder.glob("meta/schema_*.json")) != [first]:
            raise AssertionError("second writer replaced the original schema")
    case.start_consumer(uri, config=config)
    with connect(*endpoint("DOWN")) as db:
        case.wait_for(60, lambda: rows(db, f"SELECT id FROM {TABLE} ORDER BY id") == ((-1,), (1,)), interval=1)
    case.finish()
