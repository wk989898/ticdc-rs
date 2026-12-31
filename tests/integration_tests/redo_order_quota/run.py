"""Exercise native v2 redo options with a single ordered table and checkpoint recovery."""
import json
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from harness import Case
from sql import connect, rows


def api(path="", method="GET", body=None):
    url = "http://127.0.0.1:8300/api/v2/changefeeds" + path
    request = Request(url, method=method, data=None if body is None else json.dumps(body).encode(),
                      headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=30) as response:
        return json.loads(response.read() or "{}")


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    case.server()
    feed = "/ordered"
    spec = {
        "changefeed_id": feed[1:],
        "sink_uri": case.env["DOWNSTREAM"] + "/",
        "replica_config": {
            "performance_mode": "low-latency",
            "filter": {"rules": ["quota.*"]},
            "scheduler": {"enable_table_across_nodes": False},
            "sink": {"mysql_config": {"txn_order_tables": ["quota.items"]}},
            "consistent": {"level": "eventual", "storage": (case.work / "redo").as_uri(),
                           "flush_interval": 200, "spool_disk_quota": 0},
        },
    }
    try:
        api(method="POST", body=spec)
    except HTTPError as error:
        message = error.read().decode()
        assert error.code == 500 and "ErrInvalidReplicaConfig" in message and "quota" in message.lower(), (error.code, message)
    else:
        raise AssertionError("zero spool quota accepted")
    spec["replica_config"]["consistent"]["spool_disk_quota"] = 1 << 29
    api(method="POST", body=spec)
    assert api(feed)["config"]["consistent"]["spool_disk_quota"] == 1 << 29

    def wait_until_current():
        goal = int(case.timestamp())

        def current():
            detail = api(feed)
            assert detail["state"] != "failed", detail
            return detail["checkpoint_ts"] >= goal

        case.wait_for(90, current, interval=1)

    case.sql("CREATE DATABASE quota; CREATE TABLE quota.items(id INT PRIMARY KEY CLUSTERED, v INT); "
             "INSERT INTO quota.items VALUES(1,1),(2,2); UPDATE quota.items SET v=v+10; "
             "UPDATE quota.items SET v=v+10")
    wait_until_current()
    api(feed + "/pause", "POST", {})
    case.wait_for(30, lambda: api(feed)["state"] == "stopped", interval=1)
    checkpoint = api(feed)["checkpoint_ts"]
    api(feed, "PUT", {"replica_config": {"consistent": {"spool_disk_quota": 1 << 30}}})
    case.sql("UPDATE quota.items SET v=v+100")
    case.call("cleanup_process", case.binary)
    case.server()
    detail = api(feed)
    assert detail["checkpoint_ts"] == checkpoint
    assert detail["config"]["consistent"]["spool_disk_quota"] == 1 << 30
    assert detail["config"]["sink"]["mysql_config"]["txn_order_tables"] == ["quota.items"]
    api(feed + "/resume", "POST", {})
    wait_until_current()
    with connect("127.0.0.1", 3306) as down:
        assert rows(down, "SELECT * FROM quota.items ORDER BY id") == ((1, 121), (2, 122))

    # Final values alone cannot detect a replay that merged source commits.
    def commits(handle):
        status = f"http://{case.env['DOWN_TIDB_HOST']}:{case.env['DOWN_TIDB_STATUS']}"
        with urlopen(f"{status}/mvcc/key/quota/items/{handle}", timeout=10) as response:
            writes = json.load(response)["value"]["info"]["writes"]
        return {write["commit_ts"] for write in writes}

    first, second = commits(1), commits(2)
    assert len(first) == 4 and first == second, (first, second)
    print("Downstream MVCC commits shared by both rows", sorted(first), flush=True)
    case.finish()
