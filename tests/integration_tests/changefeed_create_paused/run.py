"""Creation-time pause, GC ownership and first resume with stale sink checkpoints."""

import json
import re
import time

from cdc_api import Client
from harness import Case
from sql import connect, endpoint, rows


SINK = "mysql://normal:123456@127.0.0.1:3306/"


def gc_handoff(case, ts):
    cluster = case.cdc_json("curl", "-fsS", case.env["PD"] + "/pd/api/v1/cluster")["id"]
    prefix = f"/pd/{cluster}/gc/safe_point/service/ticdc-default-"
    data = case.call("etcdctl", "--endpoints", case.env["PD"], "get", prefix, "--prefix", capture=True)
    entries = data.splitlines()
    points = [json.loads(value)["safe_point"] for key, value in zip(entries[::2], entries[1::2])
              if re.fullmatch(prefix + r"[0-9]+", key)]
    return points == [ts - 1] and not any("-creating-" in key for key in entries[::2])


def rejected(case, name, error, **fields):
    url = "http://127.0.0.1:8300/api/v2/changefeeds"
    for path, code in [("", error), (f"/{name}", "ErrChangeFeedNotExists")]:
        data = json.dumps(dict(changefeed_id=name, pause=True, **fields))
        args = [] if path else ["-H", "Content-Type: application/json", "-d", data]
        response = case.call("curl", "-sS", "-w", "\\n%{http_code}", *args,
                             f"{url}{path}?keyspace={case.env['KEYSPACE_NAME']}", capture=True)
        body, status = response.rsplit("\n", 1)
        if status != "400" or json.loads(body)["error_code"] != f"CDC:{code}":
            raise AssertionError(f"{name}: expected HTTP 400 {code}, received {response}")


def paused(case, api, ts, names, seconds):
    with connect(*endpoint("DOWN"), database="create_paused") as db:
        for _ in range(seconds):
            for name in names:
                feed = api.request("GET", f"/changefeeds/{name}", keyspace=case.env["KEYSPACE_NAME"])
                if (feed["state"] != "stopped" or feed["checkpoint_ts"] != ts or feed.get("maintainer_addr")
                        or feed.get("task_status") or rows(db, f"SELECT COUNT(*) FROM {name}")[0][0]):
                    raise AssertionError(f"{name} did not remain paused at {ts}: {feed['state']}")
            time.sleep(1)


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    case.env["TICDC_RS_FAILPOINTS"] = "ticdc-rs/coordinator/InjectUpdateGCTickerInterval=return(5)"
    case.server()
    api = Client()
    keyspace = case.env["KEYSPACE_NAME"]
    names = ["api", "cli", "omitted", "explicit", "legacy"]
    for side in ("UP", "DOWN"):
        case.sql("CREATE DATABASE create_paused", side)
        for name in names:
            case.sql(f"CREATE TABLE create_paused.{name} (id INT PRIMARY KEY, value INT)", side)
    start = int(case.timestamp())
    for name in names:
        case.sql(f"INSERT INTO create_paused.{name} VALUES (1, 10)")
    stale = case.timestamp()
    case.sql("CREATE DATABASE IF NOT EXISTS tidb_cdc", "DOWN")
    case.sql("""CREATE TABLE IF NOT EXISTS tidb_cdc.ddl_ts_v1 (
        ticdc_cluster_id VARCHAR(255), changefeed VARCHAR(255), ddl_ts VARCHAR(18),
        table_id BIGINT, finished BOOL, is_syncpoint BOOL,
        PRIMARY KEY(ticdc_cluster_id, changefeed, table_id))""", "DOWN")
    for name in ("api", "cli"):
        case.sql(f"INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('default','{keyspace}/{name}','{stale}',-1,1,0),"
                 f"('default','{keyspace}/{name}','{stale}',0,1,0)", "DOWN")

    for name, options in [("api", {"pause": True}), ("omitted", {}), ("explicit", {"pause": False})]:
        feed = api.request("POST", "/changefeeds", {
            "changefeed_id": name, "start_ts": start, "sink_uri": SINK,
            "replica_config": {"filter": {"rules": [f"create_paused.{name}"]}}, **options,
        }, keyspace=keyspace)
        if name == "api" and (feed["state"] != "stopped" or feed["checkpoint_ts"] != start):
            raise AssertionError(f"pause=true returned state={feed['state']} checkpoint={feed['checkpoint_ts']}")
    for name, file in [("cli", "paused.toml"), ("legacy", "legacy.toml")]:
        case.call("cdc_cli_changefeed", "create", "-c", name, f"--start-ts={start}", f"--sink-uri={SINK}",
                  "--config", case.directory / "conf" / file)
    for name in names[2:]:
        case.retry(10, "check_changefeed_state", case.env["PD"], name, "normal", "null")
    rejected(case, "future", "ErrAPIInvalidParam", sink_uri=SINK, start_ts=2**64 - 1)
    rejected(case, "target", "ErrTargetTsBeforeStartTs", sink_uri=SINK, start_ts=start, target_ts=start)
    rejected(case, "sink", "ErrSinkURIInvalid", sink_uri="")
    paused(case, api, start, names[:2], 10)
    case.wait_for(60, lambda: gc_handoff(case, start), interval=1)
    case.call("cdc_cli_changefeed", "resume", "-c", "api")
    with connect(*endpoint("DOWN")) as db:
        case.wait_for(60, lambda: rows(db, "SELECT * FROM create_paused.api") == ((1, 10),), interval=1)
    case.call("cleanup_process", case.binary)
    case.server()
    case.retry(10, "check_changefeed_state", case.env["PD"], "cli", "stopped", "null")
    paused(case, api, start, ["cli"], 5)
    for name in names[:2]:
        case.sql(f"INSERT INTO create_paused.{name} VALUES (2, 20)")
    case.call("cdc_cli_changefeed", "resume", "-c", "cli")
    for name in names[:2]:
        case.retry(10, "check_changefeed_state", case.env["PD"], name, "normal", "null")
    case.compare("conf/diff_config.toml")
    case.finish()
