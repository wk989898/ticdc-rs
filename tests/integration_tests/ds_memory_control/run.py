import time

from harness import Case


case = Case(__file__)
if case.sink == "mysql":
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        start = case.timestamp()
        case.sql("CREATE DATABASE ds_memory_control")
        case.ycsb("load", "conf/workload", "ds_memory_control")
        for index, (point, retries) in enumerate((("PausePath", 180), ("PauseArea", 300)), 1):
            case.env["TICDC_RS_FAILPOINTS"] = f"ticdc-rs/collector/{point}=10%return(true)"
            case.server()
            if index == 1:
                case.call("cdc_cli_changefeed", "create", f"--start-ts={start}",
                          "--sink-uri=mysql://normal:123456@127.0.0.1:3306")
            else:
                case.ycsb("run", "conf/workload-2", "ds_memory_control")
            time.sleep(60)
            table = f"ds_memory_control.finish_mark_{index}"
            case.sql(f"CREATE TABLE {table} (a INT PRIMARY KEY)")
            case.downstream_table(table, retries)
            case.compare("conf/diff_config.toml", retries)
            if index == 1:
                case.call("cleanup_process", case.binary)
        case.finish()
else:
    print(f"skip sink_hang test for {case.sink}")
