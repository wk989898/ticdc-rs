from harness import Case


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    start = case.timestamp()
    case.server()
    case.open_replication("ticdc-ddl-sequence-test", "mysql://normal:123456@127.0.0.1:3306/", timestamp=start, retry=True)
    case.sql_file("data/prepare.sql")
    case.downstream_table("ddl_sequence.finish_mark")
    case.compare("conf/diff_config.toml")
    case.finish()
