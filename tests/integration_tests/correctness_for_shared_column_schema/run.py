from harness import Case


with Case(__file__) as case:
    case.call("stop_tidb_cluster")
    case.call("start_tidb_cluster", "--workdir", case.work)
    case.sql_file("data/upstream_prepare.sql")
    case.sql_file("data/downstream_prepare.sql", "DOWN")
    start = case.timestamp()
    case.server()
    case.open_replication("shared-column-schema-test", "mysql://normal:123456@127.0.0.1:3306/", timestamp=start)
    case.sql_file("data/upstream_dml.sql")
    case.compare("conf/diff_config.toml", 300)
    case.finish()
