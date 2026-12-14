from harness import Case


case = Case(__file__)
if case.sink in {"mysql", "kafka"}:
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work, "--tidb-config", case.directory / "conf/tidb_config.toml")
        start = case.timestamp()
        case.server()
        case.open_replication("ticdc-new-ci-collation-test", "mysql://normal:123456@127.0.0.1:3306/?safe-mode=true",
                              timestamp=start)
        case.sql_file("data/test1.sql")
        for index in range(1, 6):
            case.downstream_table(f"new_ci_collation_test.t{index}")
        case.compare("conf/diff_config.toml")
        case.sql_file("data/test2.sql")
        case.compare("conf/diff_config.toml")
        case.finish()
