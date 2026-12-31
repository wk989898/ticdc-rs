"""Resume a paused SQL feed through archive, checkpoint and destination changes."""
from contextlib import ExitStack

from harness import Case
from native_server import request
from sql import connect, rows


with Case(__file__) as case, ExitStack() as cleanup:
    case.call("start_tidb_cluster", "--workdir", case.work)
    case.env.update(UPSTREAM="mysql://root@127.0.0.1:1", STATUS="http://127.0.0.1:1")
    case.server()
    feeds = "http://127.0.0.1:8300/api/v2/changefeeds"
    feed = feeds + "/moving"
    first, second = case.work / "archive_a", case.work / "archive_b"
    request(feeds, "POST", {
        "changefeed_id": "moving", "sink_uri": case.env["DOWNSTREAM"] + "/",
        "replica_config": {"filter": {"rules": ["moving.*"]},
                           "consistent": {"level": "eventual", "storage": first.as_uri(),
                                          "flush_interval": 200}}})

    def pause():
        goal = int(case.timestamp())

        def caught_up():
            detail = request(feed)
            assert detail["state"] != "failed", detail
            return detail["checkpoint_ts"] >= goal

        case.wait_for(90, caught_up, interval=1)
        request(feed + "/pause", "POST", {})
        case.wait_for(30, lambda: request(feed)["state"] == "stopped", interval=1)
        return request(feed)["checkpoint_ts"]

    def change(**settings):
        before = request(feed)["checkpoint_ts"]
        request(feed, "PUT", {"replica_config": {"consistent": settings}})
        updated = request(feed)
        print("Redo transition checkpoint", sorted(settings), before, updated["checkpoint_ts"], flush=True)
        assert updated["checkpoint_ts"] == before, (before, updated)
        for key, value in settings.items():
            if key != "storage":  # Redacted on the public detail API. Check the files below.
                assert updated["config"]["consistent"][key] == value, updated
        request(feed + "/resume", "POST", {})

    case.sql("CREATE DATABASE moving; CREATE TABLE moving.t(id INT PRIMARY KEY); "
             "INSERT INTO moving.t VALUES(1)")
    pause()
    old = list(first.rglob("archive.sqlite"))
    assert old, list(first.rglob("*"))
    change(storage=second.as_uri(), flush_interval=350, flush_concurrency=2, compression="lz4")
    case.sql("INSERT INTO moving.t VALUES(2)")
    pause()
    assert all(path.exists() for path in old) and list(second.rglob("archive.sqlite"))
    change(level="none")
    case.sql("INSERT INTO moving.t VALUES(3)")
    pause()
    change(level="eventual", storage=second.as_uri())
    case.sql("INSERT INTO moving.t VALUES(4)")
    pause()
    case.sql("INSERT INTO moving.t VALUES(50)")
    checkpoint = int(case.timestamp())
    case.sql("INSERT INTO moving.t VALUES(51)")
    request(feed + "/resume", "POST", {"overwrite_checkpoint_ts": checkpoint})
    pause()

    server = case.spawn(("tidb-server", "-P", "3307", "--status", "10307", "--store", "unistore",
                         "--path", case.work / "replacement", "--socket", case.work / "replacement.sock",
                         "--log-file", case.work / "replacement.log"))
    cleanup.callback(server.wait)
    cleanup.callback(server.kill)
    case.call("check_tidb_health", "127.0.0.1", "3307", "60")
    with connect("127.0.0.1", 3306) as original, connect("127.0.0.1", 3307) as replacement:
        query = "SELECT id FROM moving.t ORDER BY id"
        baseline = ((1,), (2,), (3,), (4,), (51,))
        assert rows(original, query) == baseline, rows(original, query)
        with replacement.cursor() as cursor:
            cursor.execute("CREATE DATABASE moving")
            cursor.execute("CREATE TABLE moving.t(id INT PRIMARY KEY)")
            cursor.executemany("INSERT INTO moving.t VALUES (%s)", baseline)
        cp = request(feed)["checkpoint_ts"]
        request(feed, "PUT", {"sink_uri": "mysql://root@127.0.0.1:3307/"})
        case.call("cleanup_process", case.binary)
        case.server()
        assert request(feed)["checkpoint_ts"] == cp
        case.sql("INSERT INTO moving.t VALUES(52)")
        request(feed + "/resume", "POST", {})
        pause()
        assert rows(original, query) == baseline, rows(original, query)
        assert rows(replacement, query) == baseline + ((52,),), rows(replacement, query)
        print("Redo target rows", rows(original, query), rows(replacement, query), flush=True)
    case.finish()
