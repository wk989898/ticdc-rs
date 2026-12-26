"""An independent row may not overtake a blocked ordered transaction."""

import json
import time
from urllib.request import urlopen

from cdc_api import Client
from harness import Case
from sql import connect, endpoint, rows


UPDATES = 2100
PARTITION_ERROR = "txn-order-tables does not support partitioned table"


def verify_commit_boundaries(case):
    host = case.env["DOWN_TIDB_HOST"]
    port = case.env["DOWN_TIDB_STATUS"]

    def commits(handle):
        url = f"http://{host}:{port}/mvcc/key/{case.name}/t/{handle}"
        with urlopen(url, timeout=10) as response:
            writes = json.load(response)["value"]["info"]["writes"]
        return {write["commit_ts"] for write in writes}

    # Each row already had a version before replication started.
    hot, cold = commits(1), commits(2)
    if len(hot) != UPDATES + 1 or len(cold) != 2 or max(hot) >= max(cold):
        raise AssertionError(f"ordered row commits {len(hot)}, independent row commits {len(cold)}")


def verify_order(case):
    with connect(*endpoint("UP"), database=case.name) as up, \
            connect(*endpoint("DOWN"), database=case.name) as down, \
            connect(*endpoint("DOWN"), database=case.name) as lock:
        rows(up, "INSERT INTO t VALUES (3,0)")
        case.wait_for(60, lambda: rows(down, "SELECT id FROM t WHERE id=3"), interval=1)
        rows(lock, "BEGIN PESSIMISTIC")
        rows(lock, "SELECT id FROM t WHERE id=1 FOR UPDATE")
        try:
            for n in range(1, UPDATES + 1):
                rows(up, "UPDATE t SET v=%s WHERE id=1", (n,))
            rows(up, "UPDATE t SET v=1 WHERE id=2")
            for _ in range(50):
                if rows(down, "SELECT v FROM t WHERE id=2") != ((0,),):
                    raise AssertionError("independent update passed the locked row")
                time.sleep(0.1)
        finally:
            lock.rollback()

        def complete():
            (hot,), (cold,) = rows(down, "SELECT v FROM t WHERE id IN (1,2) ORDER BY id")
            if cold and hot != UPDATES:
                raise AssertionError(f"independent update overtook transaction {hot + 1}")
            return (hot, cold) == (UPDATES, 1)

        case.wait_for(3000, complete, interval=0.05)
        verify_commit_boundaries(case)


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    case.server()
    for side in ("UP", "DOWN"):
        case.sql("CREATE DATABASE mysql_txn_order; CREATE TABLE mysql_txn_order.t "
                 "(id INT PRIMARY KEY, v INT NOT NULL); INSERT INTO mysql_txn_order.t VALUES (1,0),(2,0)", side)
    uri = "--sink-uri=mysql://root@127.0.0.1:3306/?worker-count=4&max-txn-row=64&safe-mode=false&batch-dml-enable=false"
    config = case.directory / "conf/changefeed.toml"
    case.call("cdc_cli_changefeed", "create", "-c", "ordered", f"--start-ts={case.timestamp()}", uri, "--config", config)
    settings = Client().request("GET", "/changefeeds/ordered", keyspace=case.env["KEYSPACE_NAME"])["config"]
    if ("mysql_txn_order.t" not in settings["sink"]["mysql_config"]["txn_order_tables"]
            or settings["scheduler"]["enable_table_across_nodes"] is not False):
        raise AssertionError("ordered table configuration did not persist")
    verify_order(case)
    case.sql("CREATE TABLE mysql_txn_order.unordered_p (id INT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 2")
    case.downstream_table("mysql_txn_order.unordered_p")
    case.sql("RENAME TABLE mysql_txn_order.unordered_p TO mysql_txn_order.ordered_p")
    case.retry(10, "check_changefeed_state", case.env["PD"], "ordered", "failed", PARTITION_ERROR, "")
    case.call("check_table_not_exists", "mysql_txn_order.ordered_p", *endpoint("DOWN"))
    case.downstream_table("mysql_txn_order.unordered_p")
    unordered = case.work / "unordered.toml"
    unordered.write_text("".join(line for line in config.read_text().splitlines(True)
                                 if not line.startswith("txn-order-tables")))
    for action in ("create", "update"):
        if action == "update":
            case.call("cdc_cli_changefeed", "create", "-c", "update-order", uri, "--config", unordered)
            case.call("cdc_cli_changefeed", "pause", "-c", "update-order")
            case.retry(10, "check_changefeed_state", case.env["PD"], "update-order", "stopped", "null", "")
        options = ["-c", "invalid-partition", uri] if action == "create" else ["-c", "update-order", "--no-confirm"]
        result = case.result("cdc_cli_changefeed", action, *options, "--config", config)
        if not result.returncode or PARTITION_ERROR not in result.stdout:
            raise AssertionError(f"{action} failed to reject a partitioned ordered table: {result.stdout}")
    case.finish()
