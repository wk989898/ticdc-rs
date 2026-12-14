import re
import time

from harness import Case
from sql import connect
from sync_diff import rows


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    with connect(case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"]) as db:
        version = rows(db, "SELECT tidb_version()")[0][0]
    match = re.search(r"Release Version: v?(\d+)\.(\d+)\.(\d+)", version)
    if match and tuple(map(int, match.groups())) < (8, 5, 0):
        print(f"skip {case.name}: requires TiDB v8.5.0 or later")
        raise SystemExit(0)
    start = case.timestamp()
    case.server()
    mysql = "mysql://normal:123456@127.0.0.1:3306/"
    if case.sink == "pulsar":
        case.call("cdc_cli_changefeed", "create", f"--start-ts={start}", f"--sink-uri={mysql}")
    else:
        case.open_replication("vector", mysql, timestamp=start)
    case.sql_file("data/data.sql")
    time.sleep(3)
    case.downstream_table("test.finish_mark")
    case.compare("conf/diff_config.toml")
    case.finish()
