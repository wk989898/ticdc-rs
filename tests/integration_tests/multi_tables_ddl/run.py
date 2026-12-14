import random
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
        case.call("pkill", "-9", "minio", check=False)
        last_process = case.spawn(("bin/minio", "server", "--address", case.env["S3_ENDPOINT"], f"{case.work}/s3"), {})
        minio_pid = last_process.pid
        case.call("check_minio", case.env["S3_ENDPOINT"])

        def stop_minio():
            if int(minio_pid) != 0:
                case.call("kill", "-2", minio_pid, check=False)

        def stop():
            stop_minio()
            case.call("stop_test", case.work)

        def run():
            nonlocal minio_pid
            if case.sink == "storage":
                case.skip("unsupported configuration")
            # TODO(dongmen): enable pulsar in the future.
            if case.sink == "pulsar":
                return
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
            # record tso before we create tables to skip the system table DDLs
            start_ts = case.timestamp()
            case.server()
            topic_name_1 = f"ticdc-multi-tables-ddl-test-normal-{random.randrange(32768)}"
            topic_name_2 = f"ticdc-multi-tables-ddl-test-error-1-{random.randrange(32768)}"
            topic_name_3 = f"ticdc-multi-tables-ddl-test-error-2-{random.randrange(32768)}"
            match str(case.sink):
                case _:
                    pass
            cf_normal = "test-normal"
            cf_err1 = "test-error-1"
            cf_err2 = "test-error-2"
            match str(case.sink):
                case "kafka":
                    sink_uri = f"kafka://127.0.0.1:9092/{topic_name_1}?protocol=open-protocol&partition-num=4&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760"
                    case.call(
                        "cdc_cli_changefeed",
                        "create",
                        f"-c={cf_normal}",
                        f"--start-ts={start_ts}",
                        f"--sink-uri={sink_uri}",
                        f"--config={str(case.directory) + '/conf/normal.toml'}",
                    )
                    sink_uri = f"kafka://127.0.0.1:9092/{topic_name_2}?protocol=open-protocol&partition-num=4&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760"
                    case.call(
                        "cdc_cli_changefeed",
                        "create",
                        f"-c={cf_err1}",
                        f"--start-ts={start_ts}",
                        f"--sink-uri={sink_uri}",
                        f"--config={str(case.directory) + '/conf/error-1.toml'}",
                    )
                    sink_uri = f"kafka://127.0.0.1:9092/{topic_name_3}?protocol=open-protocol&partition-num=4&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760"
                    case.call(
                        "cdc_cli_changefeed",
                        "create",
                        f"-c={cf_err2}",
                        f"--start-ts={start_ts}",
                        f"--sink-uri={sink_uri}",
                        f"--config={str(case.directory) + '/conf/error-2.toml'}",
                    )
                    case.call(
                        "run_kafka_consumer",
                        case.work,
                        f"kafka://127.0.0.1:9092/{topic_name_1}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760",
                        f"{case.directory}/conf/normal.toml",
                    )
                    case.call(
                        "run_kafka_consumer",
                        case.work,
                        f"kafka://127.0.0.1:9092/{topic_name_2}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760",
                        f"{case.directory}/conf/error-1.toml",
                    )
                    case.call(
                        "run_kafka_consumer",
                        case.work,
                        f"kafka://127.0.0.1:9092/{topic_name_3}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760",
                        f"{case.directory}/conf/error-2.toml",
                    )
                case _:
                    sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
                    case.call(
                        "cdc_cli_changefeed",
                        "create",
                        f"-c={cf_normal}",
                        f"--start-ts={start_ts}",
                        f"--sink-uri={sink_uri}",
                        f"--config={str(case.directory) + '/conf/normal.toml'}",
                    )
                    case.call(
                        "cdc_cli_changefeed",
                        "create",
                        f"-c={cf_err1}",
                        f"--start-ts={start_ts}",
                        f"--sink-uri={sink_uri}",
                        f"--config={str(case.directory) + '/conf/error-1.toml'}",
                    )
                    case.call(
                        "cdc_cli_changefeed",
                        "create",
                        f"-c={cf_err2}",
                        f"--start-ts={start_ts}",
                        f"--sink-uri={sink_uri}",
                        f"--config={str(case.directory) + '/conf/error-2.toml'}",
                    )
            case.sql_file("data/test.sql")
            case.downstream_table("multi_tables_ddl_test.t55")
            case.downstream_table("multi_tables_ddl_test.t66")
            case.downstream_table("multi_tables_ddl_test.t7")
            case.downstream_table("multi_tables_ddl_test.t88")
            case.downstream_table("multi_tables_ddl_test.rename_mix_normal_1_done")
            case.downstream_table("multi_tables_ddl_test.rename_mix_part_1_done")
            case.downstream_table("multi_tables_ddl_test.rename_mix_normal_2_done")
            case.downstream_table("multi_tables_ddl_test.rename_mix_part_2_done")
            # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
            case.downstream_table("multi_tables_ddl_test.finish_mark")
            print("check table exists success", flush=True)
            # changefeed test-error will not report an error, "multi_tables_ddl_test.t555 to multi_tables_ddl_test.t55" part will be skipped.
            case.sql(
                "rename table multi_tables_ddl_test.t7 to multi_tables_ddl_test.t77, multi_tables_ddl_test.t555 to multi_tables_ddl_test.t55;"
            )
            case.call(
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                cf_normal,
                "normal",
                "null",
                "",
            )
            case.call(
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                cf_err1,
                "normal",
                "null",
                "",
            )
            case.call(
                "do_retry",
                "10",
                "2",
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                cf_err2,
                "failed",
                "ErrSyncRenameTableFailed",
                "",
            )
            case.compare("conf/diff_config.toml", "60")
            case.call("cleanup_process", case.binary)

        case.cleanup = stop
        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
