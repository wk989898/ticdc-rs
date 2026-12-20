# this test case is used to test whether we can successfully pause a changefeed when writing a long-time-cost ddl.

from harness import Case


def main():
    with Case(__file__) as case:

        # No need to test kafka and storage sink.
        if case.sink != "mysql":
            case.skip("unsupported configuration")
        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.env["TICDC_RS_FAILPOINTS"] = 'ticdc-rs/sql/MySQLSinkExecDDLDelay=return("3600")'
        case.server()
        sink_uri = "mysql://root:@127.0.0.1:3306/"
        case.call("cdc_cli_changefeed", "create", f"--sink-uri={sink_uri}", "-c", "test")
        case.sql("use test;create table t1 (a int primary key, b int, unique key uk(b));")
        # Pause only after the sink has actually entered the delayed DDL.
        case.wait_for(
            60, lambda: case.call("check_logs_contains", case.work, "inject MySQLSinkExecDDLDelay", check=False) == 0,
            interval=1,
        )
        case.call("cdc_cli_changefeed", "pause", "-c", "test")
        case.wait_for(
            10, lambda: case.call("check_logs_contains", case.work, "changefeed maintainer closed", check=False) == 0
        )
        case.call("check_table_not_exists", "test.t1", case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"])
        case.call("cdc_cli_changefeed", "resume", "-c", "test")
        case.call("cleanup_process", case.binary)
        case.env["TICDC_RS_FAILPOINTS"] = ""
        case.server()
        case.downstream_table("test.t1")
        case.call("cleanup_process", case.binary)
        case.call("stop_tidb_cluster")
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
