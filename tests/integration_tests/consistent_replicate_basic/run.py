import time

from harness import Case


def main():
    with Case(__file__) as case:
        case.reset_workdir()
        case.work.mkdir(parents=True, exist_ok=True)

        def stop():
            # to distinguish whether the test failed in the DML synchronization phase or the DDL synchronization phase
            case.call("stop_test", case.work)

        def run():
            # we only support eventually consistent replication with MySQL sink
            if case.sink != "mysql":
                case.skip("unsupported configuration")
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.sql("set @@global.tidb_enable_exchange_partition=on", "DOWN")
            # Inject the failpoint to prevent sink execution, but the global resolved can be moved forward.
            # Then we can apply redo log to reach an eventual consistent state in downstream.
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/sql/MySQLSinkHangLongTime=return(true);ticdc-rs/sql/MySQLSinkExecDDLDelay=return(true)"
            )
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
            case.sql_file("data/data.sql")
            case.sql("CREATE TABLE test.finish_mark1 (a int primary key);")
            # to ensure row changed events have been replicated to ticdc-rs
            time.sleep(120)
            storage_path = f"file://{case.work}/redo"
            tmp_download_path = f"{case.work}/cdc_data/redo/{changefeed_id}"
            current_tso = case.timestamp()
            case.retry(
                100, "check_redo_resolved_ts", changefeed_id, current_tso, storage_path, f"{tmp_download_path}/meta"
            )
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.call("cleanup_process", case.binary)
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
            case.compare(f"{case.work}/diff_config.toml", "200")

        case.cleanup = stop
        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
