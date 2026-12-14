import random

from harness import Case


def main():
    with Case(__file__) as case:

        # Now, we run the storage tests in mysql sink tests.
        # It's a temporary solution, we will move it to a new test pipeline later.
        if case.sink != "storage":
            case.skip("unsupported configuration")
        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        # record tso before we create tables to skip the system table DDLs
        start_ts = case.timestamp()
        case.server()
        topic_name_1 = f"ticdc-multi-tables-ddl-test-normal-{random.randrange(32768)}"
        topic_name_2 = f"ticdc-multi-tables-ddl-test-error-1-{random.randrange(32768)}"
        topic_name_3 = f"ticdc-multi-tables-ddl-test-error-2-{random.randrange(32768)}"
        cf_normal = "test-normal"
        cf_err1 = "test-error-1"
        cf_err2 = "test-error-2"
        sink_uri1 = f"file://{case.work}/storage_test/{topic_name_1}?flush-interval=5s&protocol=csv"
        case.call(
            "cdc_cli_changefeed",
            "create",
            f"-c={cf_normal}",
            f"--start-ts={start_ts}",
            f"--sink-uri={sink_uri1}",
            f"--config={str(case.directory) + '/conf/normal.toml'}",
        )
        sink_uri2 = f"file://{case.work}/storage_test/{topic_name_2}?flush-interval=5s&protocol=csv"
        case.call(
            "cdc_cli_changefeed",
            "create",
            f"-c={cf_err1}",
            f"--start-ts={start_ts}",
            f"--sink-uri={sink_uri2}",
            f"--config={str(case.directory) + '/conf/error-1.toml'}",
        )
        sink_uri3 = f"file://{case.work}/storage_test/{topic_name_3}?flush-interval=5s&protocol=csv"
        case.call(
            "cdc_cli_changefeed",
            "create",
            f"-c={cf_err2}",
            f"--start-ts={start_ts}",
            f"--sink-uri={sink_uri3}",
            f"--config={str(case.directory) + '/conf/error-2.toml'}",
        )
        case.call("run_storage_consumer", case.work, sink_uri1, f"{case.directory}/conf/normal.toml", "1")
        case.call("run_storage_consumer", case.work, sink_uri2, f"{case.directory}/conf/error-1.toml", "2")
        case.call("run_storage_consumer", case.work, sink_uri3, f"{case.directory}/conf/error-2.toml", "3")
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
        # changefeed test-error will not report an error, "multi_tables_ddl_test.t555 to multi_tables_ddl_test.t55" patr will be skipped.
        case.sql(
            "rename table multi_tables_ddl_test.t7 to multi_tables_ddl_test.t77, multi_tables_ddl_test.t555 to multi_tables_ddl_test.t55;"
        )
        case.retry(
            20,
            "check_changefeed_state",
            f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
            cf_normal,
            "normal",
            "null",
            "",
        )
        case.retry(
            20,
            "check_changefeed_state",
            f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
            cf_err1,
            "normal",
            "null",
            "",
        )
        case.retry(
            20,
            "check_changefeed_state",
            f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
            cf_err2,
            "failed",
            "ErrSyncRenameTableFailed",
            "",
        )
        case.compare("conf/diff_config.toml", "100")
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
