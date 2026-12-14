import base64
import json
from urllib.request import Request, urlopen

from harness import Case
from sql import connect


FEED = "audit-demo"
SERVER = "http://127.0.0.1:8300"
FEED_URL = f"{SERVER}/api/rust/changefeeds/{FEED}"


def feed(path="", method="GET"):
    with urlopen(Request(FEED_URL + path, method=method), timeout=10) as response:
        state = json.load(response)
    assert state.get("state") != "failed", state
    return state


def events(path):
    if not path.exists():
        return []
    # A live writer may be appending the next record while we read the file.
    return [json.loads(line) for line in path.read_text().splitlines(keepends=True)
            if line.endswith("\n")]


def insert(cursor, row_id, marker):
    cursor.execute("INSERT INTO test.plugin_items VALUES (%s, %s, %s)",
                   (row_id, f"value-{row_id}", marker))
    cursor.execute("SELECT @@tidb_last_txn_info")
    return int(json.loads(cursor.fetchone()[0])["commit_ts"])


def delivered(path, commit_ts):
    state = feed()
    if (state["checkpoint_tso"] or 0) < commit_ts:
        return False
    after_dml = False
    for event in events(path):
        if event["event"] == "dml" and (event["db"], event["table"]) == ("test", "plugin_items"):
            for row in event["rows"]:
                if row["commit_ts"] == commit_ts:
                    assert base64.b64decode(row["row_pb_base64"], validate=True), row
                    after_dml = True
        if after_dml and event["event"] == "resolved" and event["ts"] >= commit_ts:
            return True
    return False


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    case.sql("CREATE TABLE test.plugin_items (id INT PRIMARY KEY, val VARCHAR(40))")
    case.sql("INSERT INTO test.plugin_items VALUES (1, 'before-snapshot')")
    case.server()

    journal = case.work / "events.jsonl"
    case.call(case.binary, "cli", "changefeed", "create", "--server", SERVER,
              "--changefeed-id", FEED, "--filter", "test.plugin_items",
              "--snapshot", "1", "--sink-uri", f"audit-file://{journal}")
    case.wait_for(60, lambda: feed()["snapshot_done"], interval=1)
    assert feed()["sink_plugin"] == "audit-file"
    snapshot = [event for event in events(journal) if event["event"] == "snapshot"]
    assert [row for event in snapshot for row in event["rows"]] == [[1, "before-snapshot"]], snapshot

    with connect(case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"]) as source, source.cursor() as cursor:
        cursor.execute("ALTER TABLE test.plugin_items ADD COLUMN marker INT")
        first_commit = insert(cursor, 2, 7)
        case.wait_for(60, lambda: delivered(journal, first_commit), interval=1)
        ddl = [event for event in events(journal)
               if event["event"] == "ddl" and "marker" in event["sql"]]
        assert ddl and ddl[0]["ts"] < first_commit, ddl

        feed("/pause", "POST")
        stopped = feed()
        assert stopped["state"] == "stopped" and not stopped["draining"], stopped
        checkpoint = stopped["checkpoint_tso"]
        assert checkpoint >= first_commit, stopped
        before_restart = journal.read_bytes()
        paused_commit = insert(cursor, 3, 9)
        assert paused_commit > checkpoint

    case.call("cleanup_process", case.binary)
    case.server("--logsuffix", "-restarted", "--data-dir", case.work / "cdc_data")
    restored = feed()
    assert restored["state"] == "stopped" and restored["sink_plugin"] == "audit-file", restored
    assert restored["snapshot_done"] and restored["checkpoint_tso"] == checkpoint, restored
    assert journal.read_bytes() == before_restart

    feed("/resume", "POST")
    case.wait_for(60, lambda: delivered(journal, paused_commit), interval=1)
    assert [event for event in events(journal) if event["event"] == "snapshot"] == snapshot
    case.finish()
