"""Check physical ID paths and schema files before and after rename."""
import csv
import json
from urllib.request import urlopen

from harness import Case
from native_server import request
from sql import connect, rows


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    case.env.pop("DOWNSTREAM", None)
    case.env.update(UPSTREAM="mysql://root@127.0.0.1:1", STATUS="http://127.0.0.1:1")
    case.server()
    root = case.work / "storage_test"
    uri = f"{root.as_uri()}?protocol=csv&use-table-id-as-path=true&flush-interval=200ms"
    case.call("cdc_cli_changefeed", "create", "-c", "id-path", "--sink-uri", uri)
    case.call("cdc_cli_changefeed", "create", "-c", "discard", "--sink-uri", "noop:///?protocol=csv")
    case.sql("CREATE DATABASE by_id; CREATE TABLE by_id.items(id INT PRIMARY KEY); "
             "INSERT INTO by_id.items VALUES (1)")
    with connect("127.0.0.1", 4000) as up:
        table_id = rows(up, "SELECT tidb_table_id FROM information_schema.tables "
                            "WHERE table_schema='by_id' AND table_name='items'")[0][0]
    path = root / str(table_id)
    case.wait_for(90, lambda: any(path.rglob("*.csv")), interval=1)
    case.sql("RENAME TABLE by_id.items TO by_id.renamed; INSERT INTO by_id.renamed VALUES (2)")
    case.wait_for(90, lambda: len(list(path.rglob("*.csv"))) >= 2, interval=1)
    files = list(path.rglob("*.csv"))
    assert all(f.relative_to(path).parts[0].isdecimal() for f in files), files
    assert len(list((path / "meta").glob("schema_*.json"))) >= 2
    endpoint = "http://127.0.0.1:8300/api/v2/changefeeds/id-path"
    request(endpoint + "/pause", "POST", {})
    case.wait_for(30, lambda: request(endpoint)["state"] == "stopped", interval=1)
    case.sql("INSERT INTO by_id.renamed VALUES (3)")
    point = int(case.timestamp())
    case.sql("INSERT INTO by_id.renamed VALUES (4)")
    request(endpoint + "/resume", "POST", {"overwrite_checkpoint_ts": point})
    goal = int(case.timestamp())
    case.wait_for(60, lambda: request(endpoint)["checkpoint_ts"] >= goal, interval=1)
    ids = []
    for output in path.rglob("*.csv"):
        with output.open(newline="") as stream:
            ids.extend(int(record[-1]) for record in csv.reader(stream) if record[0] == "I")
    assert sorted(ids) == [1, 2, 4], ids
    print("Storage explicit checkpoint verified", sorted(ids), flush=True)
    before = set((path / "meta").glob("schema_*.json"))
    case.sql("DROP TABLE by_id.renamed")
    case.wait_for(60, lambda: bool(set((path / "meta").glob("schema_*.json")) - before), interval=1)
    assert not (root / "0").exists()
    assert not (root / "by_id").exists()
    goal = int(case.timestamp())

    def current(feed):
        with urlopen(f"http://127.0.0.1:8300/api/v2/changefeeds/{feed}", timeout=10) as response:
            detail = json.load(response)
        assert detail["state"] != "failed", detail
        return detail["checkpoint_ts"] >= goal

    for feed in ("discard", "id-path"):
        case.wait_for(60, lambda: current(feed), interval=1)
    case.finish()
