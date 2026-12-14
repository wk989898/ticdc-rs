from harness import Case
from sql import connect
from sync_diff import rows


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    start = case.timestamp()
    case.server()
    case.open_replication("ticdc-partial-index-test", "mysql://normal:123456@127.0.0.1:3306/", timestamp=start, max_bytes=None)
    case.sql_file("data/test.sql")
    for table in ("t1", "t2", "t3", "finish_mark"):
        case.downstream_table(f"partial_index.{table}")
    case.compare("conf/diff_config.toml")
    case.call("cleanup_process", case.binary)
    with connect(case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"]) as db:
        for table, index in (("t1", "idx_partial_create"), ("t2", "idx_partial_create_index"), ("t3", "idx_partial_alter")):
            definition = rows(db, f"SHOW CREATE TABLE partial_index.{table}")[0][1]
            if index not in definition or "`col2` > 100" not in definition:
                raise AssertionError(f"missing partial index {index} on {table}: {definition}")
    case.finish()
