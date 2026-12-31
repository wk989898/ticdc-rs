"""Check the immutable CSV history and checkpoints shared by Go and Rust."""
import csv
import hashlib
import json

from native_server import metadata, native_server, request


def verify_csv(case, server, outputs, sync, *, migrate=None):
    feeds = server + "/api/v2/changefeeds"

    def caught_up(name, goal):
        detail = request(f"{feeds}/{name}")
        assert detail["state"] != "failed", detail.get("error")
        return detail["checkpoint_ts"] >= goal

    def visible(goal):
        sync()
        for root, _ in outputs.values():
            if not any(root.rglob("*.csv")) or not (root / "metadata").is_file():
                return False
            if json.loads((root / "metadata").read_text())["checkpoint-ts"] < goal:
                return False
        return True

    def files(root):
        return {path: hashlib.sha256(path.read_bytes()).digest() for pattern in ("*.csv", "schema_*.json")
                for path in root.rglob(pattern)}

    case.sql("CREATE DATABASE handoff; CREATE TABLE handoff.events(id INT PRIMARY KEY)")
    start = int(case.timestamp())
    with native_server(case, server):
        for name, (_, uri) in outputs.items():
            request(feeds, "POST", {
                "changefeed_id": name, "start_ts": start, "sink_uri": uri,
                "replica_config": {"filter": {"rules": ["handoff.*"]}}})
        case.sql("INSERT INTO handoff.events VALUES (1)")
        goal = int(case.timestamp())
        case.wait_for(60, lambda: all(caught_up(n, goal) for n in outputs), interval=1)
        case.wait_for(60, lambda: visible(goal), interval=1)
        if migrate:
            outputs, sync = migrate(feeds)
            case.sql("CREATE TABLE handoff.checkpoint_marker(id INT PRIMARY KEY)")
            goal = int(case.timestamp())
            case.wait_for(60, lambda: all(caught_up(n, goal) for n in outputs), interval=1)
            case.wait_for(60, lambda: visible(goal), interval=1)
            for root, _ in outputs.values():
                assert any((root / "handoff/checkpoint_marker").rglob("schema_*.json"))

    sync()
    original = {}
    gids = {}
    for name, (root, _) in outputs.items():
        original[name] = files(root)
        saved = metadata(case, "status", name)["checkpoint-ts"]
        gids[name] = metadata(case, "info", name)["id"]["id"]
        assert saved >= goal and original[name]
        print("Go saved", name, saved, gids[name], flush=True)
    case.env.pop("DOWNSTREAM", None)
    case.env.update(UPSTREAM="mysql://root@127.0.0.1:1", STATUS="http://127.0.0.1:1")
    for row in (2, 3):
        case.sql(f"INSERT INTO handoff.events VALUES ({row})")
        goal = int(case.timestamp())
        case.server()
        case.wait_for(90, lambda: all(caught_up(n, goal) for n in outputs), interval=1)
        case.wait_for(30, lambda: visible(goal), interval=1)
        for name, (root, _) in outputs.items():
            assert metadata(case, "info", name)["id"]["id"] == gids[name]
            current = files(root)
            assert original[name].items() <= current.items()
            original[name] = current
            ids = []
            for path in root.rglob("*.csv"):
                with path.open(newline="") as stream:
                    ids.extend(int(record[-1]) for record in csv.reader(stream) if record[0] == "I")
            assert sorted(ids) == list(range(1, row + 1)), (ids, current)
            print("Storage handoff verified", name, sorted(ids), flush=True)
        if row == 2:
            case.call("cleanup_process", case.binary)
