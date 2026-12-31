"""Compare the two SQL performance modes on one isolated cluster."""
import json
import math

from native_server import metadata, native_server, request


MODES = {"fast": "low-latency", "bulk": "throughput"}
SERVER = "http://127.0.0.1:8300"
FEEDS = SERVER + "/api/v2/changefeeds"


def report(case, label, times):
    for table, samples in times.items():
        values = sorted(samples)
        summary = {str(p): round(values[math.ceil(len(values) * p / 100) - 1], 2)
                   for p in (50, 95, 99)}
        print("latency_ms", label, MODES[table], len(values), json.dumps(summary), flush=True)
    (case.work / f"{label}-samples.json").write_text(json.dumps(times))


def start_cluster(case):
    # A 1s TiKV resolution interval otherwise dominates both CDC modes.
    config = case.work / "latency-tikv.toml"
    config.write_text('''[storage]
reserve-space = "0MB"
[rocksdb]
max-open-files = 4096
[raftdb]
max-open-files = 4096
[raftstore]
sync-log = false
[cdc]
hibernate-regions-compatible = true
min-ts-interval = "50ms"
''')
    case.call("start_tidb_cluster", "--workdir", case.work, "--tikv-config", config)


def compare_modes(case, columns, measure, keys):
    start_cluster(case)
    for side in ("UP", "DOWN"):
        case.sql(f"CREATE DATABASE latency; CREATE TABLE latency.fast({columns}); "
                 f"CREATE TABLE latency.bulk({columns})", side)
    start = int(case.timestamp())
    with native_server(case, SERVER):
        for table, mode in MODES.items():
            request(FEEDS, "POST", {"changefeed_id": table, "start_ts": start,
                    "sink_uri": case.env["DOWNSTREAM"] + "/",
                    "replica_config": {"filter": {"rules": [f"latency.{table}"]},
                                       "performance_mode": mode}})
        measure(case, "go", 1)
        goal = int(case.timestamp())
        for table in MODES:
            case.wait_for(60, lambda: request(f"{FEEDS}/{table}")["checkpoint_ts"] >= goal, interval=1)
    gids = {t: metadata(case, "info", t)["id"]["id"] for t in MODES}
    case.server()
    for table, mode in MODES.items():
        assert metadata(case, "info", table)["id"]["id"] == gids[table]
        assert request(f"{FEEDS}/{table}")["config"]["performance_mode"] == mode
    measure(case, "rust", keys + 1)
