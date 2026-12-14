from harness import Case


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    start = case.timestamp()
    case.env["TICDC_RS_FAILPOINTS"] = "ticdc-rs/event/InjectBatchDMLEventVersion=10%return(true)"
    case.server()
    case.open_replication("ticdc-savepoint-test", "mysql://normal:123456@127.0.0.1:3306/", timestamp=start)
    case.sql_file("data/prepare.sql")
    case.downstream_table("savepoint.finish_mark")
    case.compare("conf/diff_config.toml")
    case.finish()
