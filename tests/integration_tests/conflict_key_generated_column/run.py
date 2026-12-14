from harness import Case


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    start = case.timestamp()
    case.server()
    case.open_replication("ticdc-conflict-key-generated-column-test", "mysql://normal:123456@127.0.0.1:3306/", timestamp=start,
                          consumer_config=case.directory / "conf/changefeed.toml", versioned=False)
    case.sql_file("data/test.sql")
    case.downstream_table("conflict_key_generated_column.t")
    case.compare("conf/diff_config.toml")
    case.finish()
