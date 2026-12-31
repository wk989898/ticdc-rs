"""Revalidate low-latency writer assignments after moving a table and changing its schema."""
from cdc_api import Client
from harness import Case
from move_table import snapshot
from sql import connect, rows


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    for side in ("UP", "DOWN"):
        case.sql("CREATE DATABASE moving; CREATE TABLE moving.t(id INT PRIMARY KEY, v INT)", side)
    start = int(case.timestamp())
    # Longer than any checkpoint wait below. Both owners must bypass the
    # throughput interval for low-latency subscriptions, even after a move.
    server_config = case.work / "server.toml"
    server_config.write_text("[kv-client]\nadvance-interval-in-ms = 600000\n")
    case.server("--config", server_config, "--logsuffix", "1", "--addr", "127.0.0.1:8300")
    client = Client()
    name = "fast-move"
    feed = f"/changefeeds/{name}"
    client.request("POST", "/changefeeds", {"changefeed_id": name, "start_ts": start,
                   "sink_uri": case.env["DOWNSTREAM"] + "/",
                   "replica_config": {"filter": {"rules": ["moving.t"]}, "performance_mode": "low-latency"}})

    def wait():
        goal = int(case.timestamp())

        def caught_up():
            detail = client.request("GET", feed)
            assert detail["state"] != "failed", detail["error"]
            assert detail["config"]["performance_mode"] == "low-latency"
            return detail["checkpoint_ts"] >= goal

        case.wait_for(90, caught_up, interval=1)

    with connect("127.0.0.1", 3306) as down:
        # Separate checkpoints force subsequent writes to revalidate the same lane.
        for i in (1, 2):
            case.sql(f"INSERT INTO moving.t VALUES ({i},{i})")
            wait()
        case.server("--config", server_config, "--logsuffix", "2", "--addr", "127.0.0.1:8301")
        case.wait_for(30, lambda: len(snapshot(client)) == 2, interval=1)
        table = ("default", name, int(case.call("get_table_id", "moving", "t", capture=True)))
        for i in (3, 4):
            current = snapshot(client)
            source, = [node for node, tables in current.items() if table in tables]
            target, = set(current) - {source}
            case.sql(f"INSERT INTO moving.t VALUES ({i},{i})")
            client.request("POST", feed + "/move_table", keyspace=table[0], tableID=table[2],
                           targetNodeID=target, mode=0, wait="true")
            new = snapshot(client)
            assert table in new[target] and table not in new[source], new
            case.sql(f"UPDATE moving.t SET v=v+10 WHERE id={i}")
            wait()
            assert rows(down, f"SELECT v FROM moving.t WHERE id={i}") == ((i+10,),)
            print("Low latency table moved", source, target, i, flush=True)
        case.sql("ALTER TABLE moving.t ADD COLUMN extra INT DEFAULT 8; "
                 "INSERT INTO moving.t VALUES(5,5,9)")
        wait()
        assert rows(down, "SELECT * FROM moving.t ORDER BY id") == (
            (1, 1, 8), (2, 2, 8), (3, 13, 8), (4, 14, 8), (5, 5, 9))
        # Widening only the target column still permits INSERT. A stale
        # validation from the previous transaction would silently accept it.
        case.sql("ALTER TABLE moving.t MODIFY COLUMN v BIGINT", "DOWN")
        case.sql("INSERT INTO moving.t VALUES (6,6,10)")
        blocked = int(case.timestamp())

        def rejected():
            detail = client.request("GET", feed)
            assert detail["checkpoint_ts"] < blocked, detail
            assert rows(down, "SELECT v FROM moving.t WHERE id=6") == ()
            issue = detail.get("error") or detail.get("warning")
            return "column name/type mismatch for v" in str(issue)

        case.wait_for(60, rejected, interval=1)
        print("Low latency rejected downstream schema drift", blocked, flush=True)
        case.sql("ALTER TABLE moving.t MODIFY COLUMN v INT", "DOWN")
        if client.request("GET", feed)["state"] == "failed":
            client.request("POST", feed + "/resume", {})
        wait()
        assert rows(down, "SELECT * FROM moving.t WHERE id=6") == ((6, 6, 10),)
        print("Low latency resumed after schema repair", flush=True)
    case.finish()
