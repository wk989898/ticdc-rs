from harness import Case
from sql import connect, rows


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    start = case.timestamp()
    case.server()
    case.open_replication("ticdc-conflict-key-generated-column-test", "mysql://normal:123456@127.0.0.1:3306/", timestamp=start,
                          consumer_config=case.directory / "conf/changefeed.toml", versioned=False)
    case.sql_file("data/test.sql")
    case.downstream_table("conflict_key_generated_column.t")
    # The inspector can count rows before the consumer finishes and compare
    # checksums afterwards. Wait for all 5,000 inserts and the delete of id 1.
    with connect(case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"]) as downstream:
        query = "SELECT COUNT(*), MIN(id) > 1 FROM conflict_key_generated_column.t"
        case.wait_for(60, lambda: rows(downstream, query)[0] == (4999, 1), interval=2)
    case.compare("conf/diff_config.toml")
    case.finish()
