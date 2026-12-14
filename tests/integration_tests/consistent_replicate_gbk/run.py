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
            case.sql("CREATE DATABASE consistent_replicate_gbk;")
            case.sql(
                "CREATE TABLE consistent_replicate_gbk.GBKTABLE (id INT,name varchar(128),country char(32),city varchar(64),description text,image tinyblob,PRIMARY KEY (id)) ENGINE = InnoDB CHARSET = gbk;"
            )
            case.sql(
                "INSERT INTO consistent_replicate_gbk.GBKTABLE VALUES (1, '测试', '中国', '上海', '你好,世界', 0xC4E3BAC3CAC0BDE7);"
            )
            case.sql("CREATE table consistent_replicate_gbk.check1(id int primary key);")
            case.downstream_table("consistent_replicate_gbk.GBKTABLE")
            case.downstream_table("consistent_replicate_gbk.check1", "120")
            case.compare("conf/diff_config.toml")
            # Inject the failpoint to prevent sink execution, but the global resolved can be moved forward.
            # Then we can apply redo log to reach an eventual consistent state in downstream.
            case.call("cleanup_process", case.binary)
            case.env["TICDC_RS_FAILPOINTS"] = "ticdc-rs/sql/MySQLSinkHangLongTime=return(true)"
            case.server()
            case.sql("create table consistent_replicate_gbk.GBKTABLE2 like consistent_replicate_gbk.GBKTABLE")
            case.sql("insert into consistent_replicate_gbk.GBKTABLE2 select * from consistent_replicate_gbk.GBKTABLE")
            # to ensure row changed events have been replicated to ticdc-rs
            time.sleep(5)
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
            case.pipeline(
                [
                    (
                        (
                            "cdc",
                            "redo",
                            "apply",
                            "--log-level",
                            "debug",
                            f"--tmp-dir={str(case.work) + '/apply'}",
                            f"--storage={storage_path}",
                            "--sink-uri=mysql://normal:123456@127.0.0.1:3306/",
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
