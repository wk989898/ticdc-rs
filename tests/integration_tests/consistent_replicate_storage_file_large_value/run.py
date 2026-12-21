import time

from harness import Case


def main():
    with Case(__file__) as case:
        case.reset_workdir()
        case.work.mkdir(parents=True, exist_ok=True)

        def stop():
            # to distinguish whether the test failed in the DML synchronization phase or the DDL synchronization phase
            print(
                case.call(
                    "mysql",
                    f"-h{case.env['DOWN_TIDB_HOST']}",
                    f"-P{case.env['DOWN_TIDB_PORT']}",
                    "-uroot",
                    "-e",
                    "select count(*) from consistent_replicate_storage_file_large_value.usertable;",
                    capture=True, check=False,
                ),
                flush=True,
            )
            case.call("stop_test", case.work)

        def run():
            # we only support eventually consistent replication with MySQL sink
            if case.sink != "mysql":
                case.skip("unsupported configuration")
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.sql("set @@global.tidb_enable_exchange_partition=on", "DOWN")
            case.server()
            sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
            changefeed_id = case.pipeline(
                [
                    (
                        (
                            "cdc_cli_changefeed",
                            "create",
                            f"--sink-uri={sink_uri}",
                            f"--config={str(case.directory) + '/conf/changefeed.toml'}",
                        ),
                        {},
                    ),
                    (("grep", "^ID:"), {}),
                    (("head", "-n1"), {}),
                    (("awk", "{print $2}"), {}),
                ],
                capture=True,
            )
            case.sql("CREATE DATABASE consistent_replicate_storage_file_large_value;")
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
                "mysql.db=consistent_replicate_storage_file_large_value",
            )
            case.sql("CREATE table consistent_replicate_storage_file_large_value.check1(id int primary key);")
            case.sql_file("data/prepare.sql")
            case.downstream_table("consistent_replicate_storage_file_large_value.usertable")
            # The marker follows 100 rows of 15 MB each, including redo writes.
            case.downstream_table("consistent_replicate_storage_file_large_value.check1", "450")
            case.downstream_table("consistent_replicate_storage_file_large_value.t2", "120")
            case.compare("conf/diff_config.toml")
            # Inject the failpoint to prevent sink execution, but the global resolved can be moved forward.
            # Then we can apply redo log to reach an eventual consistent state in downstream.
            case.call("cleanup_process", case.binary)
            case.env["TICDC_RS_FAILPOINTS"] = "ticdc-rs/sql/MySQLSinkHangLongTime=return(true)"
            case.server()
            case.sql(
                "create table consistent_replicate_storage_file_large_value.usertable2 like consistent_replicate_storage_file_large_value.usertable"
            )
            case.sql(
                "ALTER TABLE consistent_replicate_storage_file_large_value.t1 EXCHANGE PARTITION p3 WITH TABLE consistent_replicate_storage_file_large_value.t2"
            )
            case.sql(
                "insert into consistent_replicate_storage_file_large_value.t2 values (100),(101),(102),(103),(104),(105);"
            )
            case.sql("insert into consistent_replicate_storage_file_large_value.t1 values (25),(29);")
            # Keep the 1.5 GB copy in one transaction. Limit concurrent 15 MB
            # prewrites so the primary lock heartbeat can run on the two-CPU cluster.
            case.sql("SET GLOBAL tidb_committer_concurrency = 4")
            copied = case.call(
                "mysql",
                f"-h{case.env['UP_TIDB_HOST']}",
                f"-P{case.env['UP_TIDB_PORT']}",
                "-uroot", "-N", "-B", "-D", case.name, "-e",
                "SET SESSION tidb_mem_quota_query = 8589934592; "
                "BEGIN OPTIMISTIC; INSERT INTO usertable2 SELECT * FROM usertable; COMMIT; "
                "SELECT COUNT(*) FROM usertable2;",
                capture=True,
            )
            if copied != "100":
                raise AssertionError(f"expected 100 large rows before redo replay, got {copied!r}")
            # to ensure row changed events have been replicated to ticdc-rs
            time.sleep(60)
            storage_path = f"file://{case.work}/redo"
            tmp_download_path = f"{case.work}/cdc_data/redo/{changefeed_id}"
            current_tso = case.timestamp()
            case.retry(
                20, "check_redo_resolved_ts", changefeed_id, current_tso, storage_path, f"{tmp_download_path}/meta"
            )
            case.call("cleanup_process", case.binary)
            case.env["TICDC_RS_FAILPOINTS"] = ""
            # This value is generated by:
            # echo -n '123456' | base64
            # MTIzNDU2
            # Use this value here to test redo apply function works well
            # when use base64 encoded password
            enpassword = "MTIzNDU2"
            case.pipeline(
                [
                    (
                        (
                            "cdc",
                            "redo",
                            "apply",
                            "--log-level",
                            "debug",
                            f"--tmp-dir={str(tmp_download_path) + '/apply'}",
                            f"--storage={storage_path}",
                            f"--sink-uri=mysql://normal:{enpassword}@127.0.0.1:3306/",
                        ),
                        {"output": (f"{case.work}/cdc_redo.log", "wb")},
                    )
                ]
            )
            case.compare("conf/diff_config.toml", "100")

        case.cleanup = stop
        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
