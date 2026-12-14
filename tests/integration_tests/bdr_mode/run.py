from harness import Case


case = Case(__file__)
if case.sink == "mysql":
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.server()
        case.server("--addr", "127.0.0.1:8400", "--pd", f"http://{case.env['DOWN_PD_HOST']}:{case.env['DOWN_PD_PORT']}",
                    "--logsuffix", "down")
        case.call("cdc_cli_changefeed", "create", "--sink-uri=mysql://root@127.0.0.1:3306", "-c", "test-1",
                  f"--config={case.directory / 'conf/up.toml'}")
        case.call("cdc_cli_changefeed", "create", "--sink-uri=mysql://root@127.0.0.1:4000", "-c", "test-2",
                  "--server=http://127.0.0.1:8400", f"--config={case.directory / 'conf/down.toml'}")
        case.sql_file("data/up.sql")
        case.sql_file("data/down.sql", "DOWN")
        case.sql_file("data/finished.sql")
        for table in ("tidb_cdc.syncpoint_v1", "bdr_mode.finish_mark"):
            case.call("check_table_exists", table, case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"], 60)
            case.downstream_table(table, 60)
        case.compare("conf/diff_config.toml")
        case.finish()
