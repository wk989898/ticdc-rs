import time

from harness import Case


case = Case(__file__)
if case.sink == "mysql":
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.sql_file("data/create_table.sql")
        case.sql_file("data/create_table.sql", "DOWN")
        case.sql_file("data/insert.sql")
        case.server()
        case.call("cdc_cli_changefeed", "create", "--sink-uri=mysql://normal:123456@127.0.0.1:3306/?safe-mode=true")
        time.sleep(10)
        case.sql_file("data/update.sql")
        case.sql("CREATE TABLE safe_mode.finish_mark (a INT PRIMARY KEY)")
        time.sleep(30)
        case.downstream_table("safe_mode.finish_mark", 60)
        case.compare("conf/diff_config.toml")
        case.finish()
