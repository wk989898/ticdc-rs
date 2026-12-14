from harness import Case


case = Case(__file__)
if case.sink == "mysql":
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.sql("SET GLOBAL foreign_key_checks=0")
        start = case.timestamp()
        case.server()
        case.call("cdc_cli_changefeed", "create", f"--start-ts={start}", "--changefeed-id=test-1",
                  "--sink-uri=mysql://root@127.0.0.1:3306/?max-txn-row=1")
        case.sql_file("data/pre.sql")
        case.compare("conf/diff_config.toml")
        case.finish(check_logs=False)
