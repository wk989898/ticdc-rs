from harness import Case


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work, "--tidb-config", case.directory / "conf/tidb_config.toml")
    case.server()
    case.open_replication("ticdc-autorandom-test", "mysql://normal:123456@127.0.0.1:3306/")
    case.sql_file("data/test.sql")
    case.downstream_table("autorandom_test.table_a")
    case.compare("conf/diff_config.toml")
    case.finish()
