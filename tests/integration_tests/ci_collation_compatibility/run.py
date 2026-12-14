import time

from harness import Case


case = Case(__file__)
if case.sink == "mysql":
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work, "--tidb-config", case.directory / "conf/tidb_config.toml")
        start = case.timestamp()
        case.server()
        case.call("cdc_cli_changefeed", "create", f"--start-ts={start}",
                  "--sink-uri=mysql://normal:123456@127.0.0.1:3306/?safe-mode=true")
        case.sql_file("data/test.sql")
        case.sql("CREATE TABLE ci_collation_compatibility.finish_mark_1 (a INT PRIMARY KEY)")
        time.sleep(30)
        case.downstream_table("ci_collation_compatibility.t")
        case.downstream_table("ci_collation_compatibility.finish_mark_1", 60)
        case.compare("conf/diff_config.toml")
        case.finish()
