from harness import Case


case = Case(__file__)
if case.sink == "mysql":
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.sql("CREATE DATABASE bank")
        case.sql("CREATE DATABASE bank", "DOWN")
        case.server()
        case.call("cdc_cli_changefeed", "create", "--sink-uri=mysql://root@127.0.0.1:3306/")
        case.server("--addr", "127.0.0.1:8400", "--pd",
                    f"http://{case.env['DOWN_PD_HOST']}:{case.env['DOWN_PD_PORT']}", "--logsuffix", "down")
        case.call("cdc_cli_changefeed", "create", "--sink-uri=blackhole://", "-c", "changefeed-for-find-finished-ts",
                  "--server=http://127.0.0.1:8400")
        case.workload("bank.py", "--work", case.work, log="tester.log")
        case.finish(check_logs=False)
