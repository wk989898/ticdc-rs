from harness import Case


case = Case(__file__)
if case.sink == "mysql":
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        start = case.timestamp()
        case.sql("CREATE DATABASE changefeed_dup_error_restart")
        for index in (1, 2):
            case.ycsb("load", "conf/workload", "changefeed_dup_error_restart")
            if index == 1:
                case.env["TICDC_RS_FAILPOINTS"] = "ticdc-rs/sql/MySQLDuplicateEntryError=5%return(true)"
                case.server()
                case.call("cdc_cli_changefeed", "create", f"--start-ts={start}",
                          "--sink-uri=mysql://normal:123456@127.0.0.1:3306/?max-txn-row=1")
            table = f"changefeed_dup_error_restart.finish_mark_{index}"
            case.sql(f"CREATE TABLE {table} (a INT PRIMARY KEY)")
            case.downstream_table(table, 300)
            case.compare("conf/diff_config.toml", 300)
        case.finish()
