from harness import Case


with Case(__file__) as case:
    case.call("stop_tidb_cluster")
    case.start_open_replication("ticdc-resolve-lock-test", "mysql://normal:123456@127.0.0.1:3306/?tidb-txn-mode=pessimistic")
    case.workload("resolve_lock.py", log="tester.log")
    case.downstream_table("test.t2")
    case.compare("diff_config.toml")
    case.finish()
