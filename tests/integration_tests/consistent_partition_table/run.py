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
                    "show databases;",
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
            case.server("--logsuffix", "partition_table.server1")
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
            case.sql_file("data/create.sql")
            case.downstream_table("partition_table2.t2", "120")
            time.sleep(5)
            case.call("cleanup_process", case.binary)
            # Inject the failpoint to prevent sink execution, but the global resolved can be moved forward.
            # Then we can apply redo log to reach an eventual consistent state in downstream.
            case.env["TICDC_RS_FAILPOINTS"] = (
                'ticdc-rs/sql/MySQLSinkHangLongTime=return(true);ticdc-rs/sql/MySQLSinkExecDDLDelay=return("3600")'
            )
            case.server("--logsuffix", "partition_table.server2")
            case.sql_file("data/prepare.sql")
            # to ensure row changed events have been replicated to ticdc-rs
            time.sleep(120)
            case.call("cleanup_process", case.binary)
            storage_path = f"file://{case.work}/redo"
            tmp_download_path = f"{case.work}/cdc_data/redo/{changefeed_id}"
            case.env["TICDC_RS_FAILPOINTS"] = ""
            rts = case.pipeline(
                [
                    (("cdc", "redo", "meta", f"--storage={storage_path}", f"--tmp-dir={tmp_download_path}"), {}),
                    (("grep", "-oE", "resolved-ts:[0-9]+"), {}),
                    (("awk", "-F:", "{print $2}"), {}),
                ],
                capture=True,
            )
            case.pipeline(
                [
                    (
                        ("sed", f"s/<placeholder>/{rts}/g", f"{case.directory}/conf/diff_config.toml"),
                        {"output": (f"{case.work}/diff_config.toml", "wb")},
                    )
                ]
            )
            case.call("cat", f"{case.work}/diff_config.toml")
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
                            "--sink-uri=mysql://normal:123456@127.0.0.1:3306/",
                        ),
                        {"output": (f"{case.work}/cdc_redo.log", "wb")},
                    )
                ]
            )
            case.compare(f"{case.work}/diff_config.toml", "100")

        case.cleanup = stop
        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
