import time

from harness import Case


def main():
    with Case(__file__) as case:

        def run():
            # Validate sink type is mysql since this test is mysql specific
            if case.sink != "mysql":
                print(f"skip sink_hang test for {case.sink}", flush=True)
                return 0
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.sql_file("data/down_data.sql", "DOWN")
            start_ts = case.timestamp()
            case.sql_file("data/up_ddl.sql")
            case.sql("CREATE DATABASE sink_retry;")
            case.call(
                "python3",
                "-B",
                f"{case.directory}/../_utils/workloads/ycsb.py",
                "load",
                "-P",
                f"{case.directory}/conf/workload",
                "-p",
                f"mysql.host={case.env['UP_TIDB_HOST']}",
                "-p",
                f"mysql.port={case.env['UP_TIDB_PORT']}",
                "-p",
                "mysql.user=root",
                "-p",
                "mysql.db=sink_retry",
            )
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/sql/MySQLSinkTxnRandomError=25%return(true)"
            )
            case.server()
            sink_uri = "mysql://normal:123456@127.0.0.1:3306/?max-txn-row=1"
            case.call("cdc_cli_changefeed", "create", f"--start-ts={start_ts}", f"--sink-uri={sink_uri}")
            # Wait for the table subscription to start. Historical inserts use
            # REPLACE and cannot exercise the duplicate-key retry path.
            case.sql("CREATE TABLE sink_retry.ready_mark (a int primary key);")
            case.downstream_table("sink_retry.ready_mark", "60")
            case.sql_file("data/up_data.sql")
            case.sql("CREATE TABLE sink_retry.finish_mark_1 (a int primary key);")
            case.downstream_table("sink_retry.finish_mark_1", "60")
            case.compare("conf/diff_config.toml")
            case.call(
                "python3",
                "-B",
                f"{case.directory}/../_utils/workloads/ycsb.py",
                "load",
                "-P",
                f"{case.directory}/conf/workload",
                "-p",
                f"mysql.host={case.env['UP_TIDB_HOST']}",
                "-p",
                f"mysql.port={case.env['UP_TIDB_PORT']}",
                "-p",
                "mysql.user=root",
                "-p",
                "mysql.db=sink_retry",
            )
            time.sleep(10)
            case.sql("CREATE TABLE sink_retry.finish_mark_2 (a int primary key);")
            time.sleep(30)
            case.downstream_table("sink_retry.finish_mark_2", "60")
            case.compare("conf/diff_config.toml")
            case.call("check_logs_contains", case.work, "Meet Duplicate Entry Error, retry the dmls in safemode")
            # A second retry on a discarded connection can still leave both
            # tables equal. The injected failures use a different driver error.
            if b"MySQL socket was closed after timeout" in (case.work / "cdc.log").read_bytes():
                raise AssertionError("duplicate-key retry reused a closed SQL connection")
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
