from harness import Case


case = Case(__file__)
if case.sink == "mysql":
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.sql("CREATE DATABASE complex_txn")
        case.sql("CREATE DATABASE complex_txn", "DOWN")
        case.server("--logsuffix", "cdc1")
        case.server("--logsuffix", "cdc2", "--addr", "127.0.0.1:8301")
        case.call("cdc_cli_changefeed", "create", "--sink-uri=mysql://root@127.0.0.1:3306/")
        case.workload("complex_transaction.py", log="tester.log")
        case.compare("diff_config.toml", 100)
        case.finish(check_logs=False)
