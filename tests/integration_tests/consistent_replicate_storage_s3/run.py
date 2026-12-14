import time

from harness import Case


def main():
    with Case(__file__) as case:
        # start the s3 server
        case.env["MINIO_ACCESS_KEY"] = "cdcs3accesskey"
        case.env["MINIO_SECRET_KEY"] = "cdcs3secretkey"
        case.env["MINIO_BROWSER"] = "off"
        case.env["AWS_ACCESS_KEY_ID"] = str(case.env["MINIO_ACCESS_KEY"])
        case.env["AWS_SECRET_ACCESS_KEY"] = str(case.env["MINIO_SECRET_KEY"])
        case.env["S3_ENDPOINT"] = "127.0.0.1:24927"
        case.reset_workdir()
        case.work.mkdir(parents=True, exist_ok=True)
        minio_pid = "0"

        def stop_minio():
            if int(minio_pid) != 0:
                case.call("kill", "-2", minio_pid, check=False)

        def stop():
            # to distinguish whether the test failed in the DML synchronization phase or the DDL synchronization phase
            print(
                case.call(
                    "mysql",
                    f"-h{case.env['DOWN_TIDB_HOST']}",
                    f"-P{case.env['DOWN_TIDB_PORT']}",
                    "-uroot",
                    "-e",
                    "select count(*) from consistent_replicate_storage_s3.usertable;",
                    capture=True, check=False,
                ),
                flush=True,
            )
            stop_minio()
            case.call("stop_test", case.work)

        def run():
            nonlocal minio_pid
            # we only support eventually consistent replication with MySQL sink
            if case.sink != "mysql":
                case.skip("unsupported configuration")
            case.call("start_tidb_cluster", "--workdir", case.work)
            last_process = case.spawn(
                ("bin/minio", "server", "--address", case.env["S3_ENDPOINT"], f"{case.work}/s3"), {}
            )
            minio_pid = last_process.pid
            i = "0"
            while not (
                case.call("curl", "-o", "/dev/null", "-v", "-s", f"http://{case.env['S3_ENDPOINT']}/", check=False) == 0
            ):
                i = int(i) + 1
                if int(i) > 30:
                    print("Failed to start minio", flush=True)
                    raise SystemExit(1)
                time.sleep(2)
            case.call(
                "s3cmd",
                f"--access_key={case.env['MINIO_ACCESS_KEY']}",
                f"--secret_key={case.env['MINIO_SECRET_KEY']}",
                f"--host={case.env['S3_ENDPOINT']}",
                f"--host-bucket={case.env['S3_ENDPOINT']}",
                "--no-ssl",
                "mb",
                "s3://logbucket",
            )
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
            case.sql("CREATE DATABASE consistent_replicate_storage_s3;")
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
                "mysql.db=consistent_replicate_storage_s3",
            )
            case.sql("CREATE table consistent_replicate_storage_s3.check1(id int primary key);")
            case.sql_file("data/prepare.sql")
            case.downstream_table("consistent_replicate_storage_s3.usertable")
            case.downstream_table("consistent_replicate_storage_s3.check1", "120")
            case.downstream_table("consistent_replicate_storage_s3.t2", "120")
            case.compare("conf/diff_config.toml")
            # Inject the failpoint to prevent sink execution, but the global resolved can be moved forward.
            # Then we can apply redo log to reach an eventual consistent state in downstream.
            case.call("cleanup_process", case.binary)
            case.env["TICDC_RS_FAILPOINTS"] = "ticdc-rs/sql/MySQLSinkHangLongTime=return(true)"
            case.server()
            case.sql(
                "create table consistent_replicate_storage_s3.usertable2 like consistent_replicate_storage_s3.usertable"
            )
            case.sql(
                "ALTER TABLE consistent_replicate_storage_s3.t1 EXCHANGE PARTITION p3 WITH TABLE consistent_replicate_storage_s3.t2"
            )
            case.sql("insert into consistent_replicate_storage_s3.t2 values (100),(101),(102),(103),(104),(105);")
            case.sql("insert into consistent_replicate_storage_s3.t1 values (25),(29);")
            case.sql(
                "insert into consistent_replicate_storage_s3.usertable2 select * from consistent_replicate_storage_s3.usertable"
            )
            # to ensure row changed events have been replicated to ticdc-rs
            time.sleep(60)
            storage_path = "s3://logbucket/test-changefeed?endpoint=http://127.0.0.1:24927/"
            tmp_download_path = f"{case.work}/cdc_data/redo/{changefeed_id}"
            current_tso = case.timestamp()
            case.retry(
                20, "check_redo_resolved_ts", changefeed_id, current_tso, storage_path, f"{tmp_download_path}/meta"
            )
            case.call("cleanup_process", case.binary)
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.env["AWS_ACCESS_KEY_ID"] = str(case.env["MINIO_ACCESS_KEY"])
            case.env["AWS_SECRET_ACCESS_KEY"] = str(case.env["MINIO_SECRET_KEY"])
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
