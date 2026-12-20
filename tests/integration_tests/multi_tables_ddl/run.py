import random

from harness import Case


def main():
    with Case(__file__) as case:
        if case.sink not in {"mysql", "kafka"}:
            case.skip("unsupported configuration")
        case.call("start_tidb_cluster", "--workdir", case.work)
        with case.minio():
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

        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
