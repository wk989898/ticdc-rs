from harness import Case


case = Case(__file__)
if case.sink in {"mysql", "kafka"}:
    for fast_create in ("off", "on"):
        with case:
            case.call("stop_tidb_cluster")
            case.start_open_replication("ticdc-multi-source-test", "mysql://normal:123456@127.0.0.1:3306/")
            case.sql(f"SET GLOBAL tidb_enable_fast_create_table={fast_create}")
            case.workload("multi_source.py", log="tester.log")
            for suffix in [*(f"_{index}" for index in range(7)), ""]:
                case.downstream_table(f"mark.finish_mark{suffix}", 300)
            case.compare("diff_config.toml")
            case.finish()
