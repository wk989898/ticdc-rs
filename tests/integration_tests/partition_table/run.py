from harness import Case


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    case.sql("SET @@global.tidb_enable_exchange_partition=on", "DOWN")
    start = case.timestamp()
    case.server()
    case.open_replication("ticdc-partition-table-test", "mysql://normal:123456@127.0.0.1:3306/", timestamp=start)
    case.sql_file("data/prepare.sql")
    for table in ("t", "t1", "t2", "finish_mark"):
        case.downstream_table(f"partition_table.{table}")
    case.compare("conf/diff_config.toml")
    case.finish()
