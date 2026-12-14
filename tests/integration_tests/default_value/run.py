from harness import Case


case = Case(__file__)
if case.sink in {"mysql", "kafka"}:
    with case:
        case.call("stop_tidb_cluster")
        case.start_open_replication("ticdc-default-value-test", "mysql://normal:123456@127.0.0.1:3306/")
        case.workload("default_value.py", log="tester.log")
        for mark, attempts in (("_1", 300), ("_2", 300), ("_3", 600), ("", 300)):
            case.downstream_table(f"mark.finish_mark{mark}", attempts)
        case.compare("diff_config.toml", 300)
        case.finish()
