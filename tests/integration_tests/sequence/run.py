from pymysql import MySQLError

from harness import Case
from sql import connect
from sync_diff import rows


case = Case(__file__)
if case.sink == "mysql":
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        start = case.timestamp()
        case.server()
        case.call("cdc_cli_changefeed", "create", f"--start-ts={start}",
                  "--sink-uri=mysql://normal:123456@127.0.0.1:3306/", "--config", case.directory / "conf/force_replicate.toml")
        case.sql_file("data/test.sql")
        case.downstream_table("sequence_test.t1")
        print("check table exists success", flush=True)
        case.compare("conf/diff_config.toml", 60)
        with connect(case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"]) as db:
            try:
                rows(db, "SHOW CREATE SEQUENCE sequence_test.seq0")
            except MySQLError as error:
                if error.args[0] not in (1146, 4089):
                    raise
            else:
                raise AssertionError("sequence DDL unexpectedly reached the downstream")
        case.sql("DROP SEQUENCE sequence_test.seq0")
        case.sql("CREATE TABLE sequence_test.mark_table (id INT PRIMARY KEY)")
        case.downstream_table("sequence_test.mark_table", 90)
        case.finish()
