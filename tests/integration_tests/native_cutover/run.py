"""Real Classic Go new-architecture -> Rust handoff using a shared PD."""
from contextlib import ExitStack
import hashlib
import json
from urllib.error import HTTPError
from urllib.parse import urlencode

from harness import Case
from native_server import native_server, request, metadata
from sql import connect, rows
from storage_handoff import verify_csv


def verify_storage(case, server):
    local, mirror = case.work / "export", case.work / "s3-copy"
    mirror.mkdir()
    endpoint = case.env["S3_ENDPOINT"]
    # Exercise the query credential provider with the isolated MinIO test
    # account as well as the stock endpoint-only URI.
    options = urlencode({"provider": "minio", "access-key": case.env["MINIO_ACCESS_KEY"],
                         "secret-access-key": case.env["MINIO_SECRET_KEY"], "storage-class": "STANDARD"})
    outputs = {
        "handoff-csv": (local, f"{local.as_uri()}?protocol=csv&flush-interval=2s"),
        "handoff-s3": (mirror / "csv", f"s3://logbucket/csv?endpoint=http://{endpoint}/&protocol=csv&flush-interval=2s"),
        "handoff-br": (mirror / "br", f"s3://logbucket/br?endpoint=http://{endpoint}/&{options}&protocol=csv&flush-interval=2s"),
    }

    def sync():
        case.call("s3cmd", f"--access_key={case.env['MINIO_ACCESS_KEY']}",
                  f"--secret_key={case.env['MINIO_SECRET_KEY']}", f"--host={endpoint}",
                  f"--host-bucket={endpoint}", "--no-ssl", "sync", "--delete-removed",
                  "s3://logbucket/", f"{mirror}/", capture=True)

    verify_csv(case, server, outputs, sync)
    case.finish()


def verify_broker(case, server, feeds, caught_up):
    case.env.pop("DOWNSTREAM", None)
    case.sql("CREATE DATABASE handoff; CREATE TABLE handoff.events(id INT PRIMARY KEY)")
    start = int(case.timestamp())
    name = "handoff-events"
    config = {"filter": {"rules": ["handoff.*"]}, "performance_mode": "low-latency"}
    if case.sink == "pulsar":
        case.call("run_pulsar_cluster", case.work, "normal")
        case.sql("CREATE DATABASE handoff; CREATE TABLE handoff.events(id INT PRIMARY KEY)", "DOWN")
        uri = f"pulsar://127.0.0.1:6650/{name}?protocol=canal-json&enable-tidb-extension=true"
    else:
        uri = (f"kafka://127.0.0.1:9092/{name}?protocol=debezium&enable-tidb-extension=true"
               "&partition-num=1")
        config["sink"] = {"debezium": {"include_start_ts": True}}
    with native_server(case, server):
        request(feeds, "POST", {"changefeed_id": name, "start_ts": start, "sink_uri": uri,
                                "replica_config": config})
        if case.sink == "pulsar":
            case.start_consumer(uri)
        case.sql("INSERT INTO handoff.events VALUES (1)")
        goal = int(case.timestamp())
        case.wait_for(60, lambda: caught_up(name, goal), interval=1)
    saved = metadata(case, "status", name)["checkpoint-ts"]
    gid = metadata(case, "info", name)["id"]["id"]
    assert saved >= goal
    print("Go saved", name, saved, gid, flush=True)
    case.env.update(UPSTREAM="mysql://root@127.0.0.1:1", STATUS="http://127.0.0.1:1")
    for row in (2, 3):
        case.sql(f"INSERT INTO handoff.events VALUES ({row})")
        goal = int(case.timestamp())
        case.server()
        case.wait_for(90, lambda: caught_up(name, goal), interval=1)
        assert metadata(case, "info", name)["id"]["id"] == gid
        detail = request(f"{feeds}/{name}")
        assert detail["config"]["performance_mode"] == "low-latency", detail
        if case.sink == "kafka":
            assert detail["config"]["sink"]["debezium"]["include_start_ts"], detail
        if row == 2:
            case.call("cleanup_process", case.binary)
    case.sql("CREATE TABLE handoff.done(id INT PRIMARY KEY); INSERT INTO handoff.done VALUES (0)")
    if case.sink == "pulsar":
        case.downstream_table("handoff.done", "120")
        with connect("127.0.0.1", 3306) as down:
            received = rows(down, "SELECT * FROM handoff.events ORDER BY id")
            assert received == ((1,), (2,), (3,)), received
            print("Pulsar handoff verified", name, received, flush=True)
        case.finish()
        return
    dump = case.work / "records.jsonl"
    case.pipeline([(("kafka_dump", "--topic", name, "--timeout", "60s",
                     "--until-table", "done"), {"output": (dump, "wb")})])
    delivered = []
    for line in dump.read_text().splitlines():
        payload = json.loads(line).get("payload") or {}
        source = payload.get("source", {})
        if source.get("table") == "events" and payload.get("op") == "c":
            assert 0 < source["start_ts"] < source["commit_ts"]
            delivered.append(payload["after"]["id"])
    assert delivered == [1, 2, 3], delivered
    print("Kafka handoff verified", name, delivered, flush=True)
    case.finish()


def run(case, cleanup):
    case.call("start_tidb_cluster", "--workdir", case.work)
    server = "http://127.0.0.1:8300"
    feeds = server + "/api/v2/changefeeds"

    def caught_up(name, ts):
        detail = request(f"{feeds}/{name}")
        if detail["state"] == "failed":
            raise AssertionError(detail["error"])
        return detail["checkpoint_ts"] >= ts

    if case.sink == "storage":
        with case.minio():
            return verify_storage(case, server)
    if case.sink in ("kafka", "pulsar"):
        return verify_broker(case, server, feeds, caught_up)

    names = ["running", "paused", "archived"]
    case.sql("CREATE DATABASE handoff")
    case.sql("CREATE DATABASE handoff", "DOWN")
    for name in names:
        ddl = f"CREATE TABLE handoff.{name}(id INT PRIMARY KEY, v INT)"
        case.sql(ddl)
        case.sql(ddl, "DOWN")
    start = int(case.timestamp())

    with native_server(case, server):
        for name in names:
            config = {"performance_mode": "low-latency", "filter": {"rules": [f"handoff.{name}"]}}
            if name == "archived":
                config["consistent"] = {"level": "eventual", "storage": (case.work / "redo").as_uri(),
                                        "spool_disk_quota": 1 << 30}
            request(feeds, "POST", {"changefeed_id": name, "start_ts": start,
                                    "sink_uri": case.env["DOWNSTREAM"] + "/",
                                    "replica_config": config})
            case.sql(f"INSERT INTO handoff.{name} VALUES (1,10),(2,20)")
            goal = int(case.timestamp())
            case.wait_for(60, lambda: caught_up(name, goal), interval=1)
        request(feeds + "/paused/pause", "POST", {})
        case.wait_for(30, lambda: request(feeds + "/paused")["state"] == "stopped", interval=1)
    saved = {}
    for name in names:
        info = metadata(case, "info", name)
        cp = metadata(case, "status", name)["checkpoint-ts"]
        assert cp > start and info["id"]["display"]["name"] == name
        saved[name] = (cp, info["id"]["id"])
        print("Go saved", name, cp, saved[name][1], flush=True)
    # The Go archive remains an independently readable recovery source. Its
    # resolved timestamp is not the downstream delivery checkpoint.
    archive = case.work / "redo"
    meta = json.loads(case.call(case.binary, "redo", "meta", "--storage", archive.as_uri(),
                                "--format=json", capture=True))
    assert meta["capture"]["native"] and start <= meta["checkpoint"] <= meta["resolved"], meta
    originals = {path: hashlib.sha256(path.read_bytes()).digest()
                 for path in archive.rglob("*") if path.is_file()}
    assert originals
    print("Go redo read by Rust", meta["checkpoint"], meta["resolved"], len(originals), flush=True)
    # An isolated second TiDB holds a pre-seeded baseline for the paused feed.
    second = case.spawn(("tidb-server", "-P", "3307", "--status", "10307", "--store", "unistore",
                "--path", case.work / "replacement", "--socket", case.work / "replacement.sock",
                "--log-file", case.work / "replacement.log"))
    cleanup.callback(second.wait)
    cleanup.callback(second.kill)
    case.call("check_tidb_health", "127.0.0.1", "3307", "60")
    with connect("127.0.0.1", 3306) as down, connect("127.0.0.1", 3307) as replacement:
        targets = dict.fromkeys(names, down)

        def contents(name):
            return rows(targets[name], f"SELECT * FROM handoff.{name} ORDER BY id")

        for name in names:
            assert contents(name) == ((1, 10), (2, 20))
            # A sink-only marker detects a replay of the already acknowledged insert.
            case.sql(f"UPDATE handoff.{name} SET v=99 WHERE id=1", "DOWN")
            case.sql(f"ALTER TABLE handoff.{name} ADD COLUMN extra INT DEFAULT 7")
            case.sql(f"DELETE FROM handoff.{name} WHERE id=2")
            case.sql(f"INSERT INTO handoff.{name} VALUES (3,30,8)")
        goal = int(case.timestamp())
        case.env.update(UPSTREAM="mysql://root@127.0.0.1:1", STATUS="http://127.0.0.1:1")
        case.server()
        for name in names:
            cp, gid = saved[name]
            detail = request(f"{feeds}/{name}")
            assert detail["config"]["performance_mode"] == "low-latency", detail
            assert detail["start_ts"] == start and detail["checkpoint_ts"] >= cp, detail
            assert metadata(case, "info", name)["id"]["id"] == gid
        case.wait_for(60, lambda: caught_up("running", goal), interval=1)
        case.wait_for(60, lambda: caught_up("archived", goal), interval=1)
        assert request(feeds + "/paused")["state"] == "stopped"
        assert request(feeds + "/paused")["checkpoint_ts"] == saved["paused"][0]
        assert contents("paused") == ((1, 99), (2, 20))
        # A failed update must leave the old setting and checkpoint intact.
        for config in ({"performance_mode": "invalid"}, {"enable_active_active": True},
                       {"sink": {"mysql_config": {"async_ddl_timeout": 3}}}):
            try:
                request(feeds + "/paused", "PUT", {"replica_config": config})
            except HTTPError as error:
                assert error.code == 400, error.read()
            else:
                raise AssertionError(f"invalid replica_config accepted {config}")
            detail = request(feeds + "/paused")
            assert detail["checkpoint_ts"] == saved["paused"][0]
            assert detail["config"]["performance_mode"] == "low-latency"

        old_uri = detail["sink_uri"]
        try:
            request(feeds + "/paused", "PUT", {"sink_uri": "mysql://root@127.0.0.1:4000/"})
        except HTTPError as error:
            message = error.read().decode()
            assert error.code == 400 and "ErrSameUpstreamDownstream" in message, message
        else:
            raise AssertionError("accepted the upstream cluster as the replacement")
        unchanged = request(feeds + "/paused")
        assert unchanged["sink_uri"] == old_uri and unchanged["checkpoint_ts"] == saved["paused"][0]

        # The replacement starts at the same checkpoint, without any Rust metadata.
        with replacement.cursor() as cursor:
            cursor.execute("CREATE DATABASE handoff")
            cursor.execute("CREATE TABLE handoff.paused(id INT PRIMARY KEY, v INT)")
            cursor.executemany("INSERT INTO handoff.paused VALUES (%s,%s)", contents("paused"))
            cursor.execute("CREATE USER 'handoff_writer'@'%'")
            cursor.execute("GRANT ALL PRIVILEGES ON *.* TO 'handoff_writer'@'%'")
        targets["paused"] = replacement
        request(feeds + "/paused", "PUT", {
            "sink_uri": "mysql://handoff_writer@127.0.0.1:3307/",
            "replica_config": {"performance_mode": "throughput", "sink": {
                "advance_timeout_in_sec": 199, "mysql_config": {"async_ddl_timeout": "4m"}}}})
        detail = request(feeds + "/paused")
        assert "3307" in detail["sink_uri"], detail
        assert detail["config"]["performance_mode"] == "throughput"
        assert detail["config"]["sink"]["advance_timeout_in_sec"] == 199
        assert detail["config"]["sink"]["mysql_config"]["async_ddl_timeout"] == "4m"
        assert detail["checkpoint_ts"] == saved["paused"][0]
        request(feeds + "/paused/resume", "POST", {})
        case.wait_for(60, lambda: caught_up("paused", goal), interval=1)
        # The SQL worker and the independent DDL observer must both be
        # healthy without TiDB SQL/status access after the handoff.
        def trigger_caught_up():
            tasks = request(server + "/api/rust/maintainers")["items"]
            return any(task.get("feed", "").endswith(":running")
                       and (trigger := task.get("table_trigger"))
                       and trigger["state"] == "running"
                       and trigger.get("observed", 0) >= goal for task in tasks)

        case.wait_for(60, trigger_caught_up, interval=1)
        for name in names:
            assert contents(name) == ((1, 99, 7), (3, 30, 8)), contents(name)
            case.sql(f"UPDATE handoff.{name} SET v=11 WHERE id=1")
        goal = int(case.timestamp())
        for name in names:
            case.wait_for(60, lambda: caught_up(name, goal), interval=1)
            assert contents(name) == ((1, 11, 7), (3, 30, 8))
        case.call("cleanup_process", case.binary)
        for name in names:
            case.sql(f"INSERT INTO handoff.{name} VALUES (4,40,9)")
        goal = int(case.timestamp())
        case.server()
        for name in names:
            case.wait_for(60, lambda: caught_up(name, goal), interval=1)
            assert contents(name) == ((1, 11, 7), (3, 30, 8), (4, 40, 9))
            assert metadata(case, "info", name)["id"]["id"] == saved[name][1]
            config = request(f"{feeds}/{name}")["config"]
            assert config["performance_mode"] == ("throughput" if name == "paused" else "low-latency")
            if name == "paused":
                assert config["sink"]["advance_timeout_in_sec"] == 199
                assert config["sink"]["mysql_config"]["async_ddl_timeout"] == "4m"
            print("Rust restart verified", name, goal, contents(name), flush=True)
        assert rows(down, "SELECT * FROM handoff.paused ORDER BY id") == ((1, 99), (2, 20))
    for path, digest in originals.items():
        assert hashlib.sha256(path.read_bytes()).digest() == digest, path
    print("Go redo files retained unchanged", len(originals), flush=True)
    case.finish()


with Case(__file__) as case, ExitStack() as cleanup:
    run(case, cleanup)
