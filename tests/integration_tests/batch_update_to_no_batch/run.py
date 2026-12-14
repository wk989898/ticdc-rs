import time

from harness import Case


def main():
    with Case(__file__) as case:
        # This integration test is used to test the following scenario:
        # 1. cdc works well in batch mode
        # 2. cdc works well in no-batch mode
        # 3. cdc can switch from batch mode to no-batch mode and vice versa and works well

        # batch mode only supports mysql sink
        if case.sink != "mysql":
            case.skip("unsupported configuration")
        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.sql("set global tidb_enable_change_multi_schema = on")
        # This must be set before cdc server starts
        case.sql("set global tidb_enable_change_multi_schema = on", "DOWN")
        # TiDB global variables cache 2 seconds at most
        time.sleep(2)
        case.server()
        # this test contains `recover table`, which requires super privilege, so we
        # can't use the normal user
        sink_uri = "mysql://root@127.0.0.1:3306/?batch-dml-enable=true"
        changefeed_id = "test"
        case.call("cdc_cli_changefeed", "create", f"--sink-uri={sink_uri}", "-c", changefeed_id)
        case.sql_file("data/test.sql")
        # pause changefeed
        case.call("cdc_cli_changefeed", "pause", "-c", changefeed_id)
        # update changefeed to no batch dml mode
        case.call(
            "cdc_cli_changefeed",
            "update",
            "-c",
            changefeed_id,
            "--sink-uri=mysql://root@127.0.0.1:3306/?batch-dml-enable=false",
            "--no-confirm",
        )
        # resume changefeed
        case.call("cdc_cli_changefeed", "resume", "-c", changefeed_id)
        case.sql_file("data/test_v5.sql")
        # pause changefeed
        case.call("cdc_cli_changefeed", "pause", "-c", changefeed_id)
        # update changefeed to no batch dml mode
        case.call(
            "cdc_cli_changefeed",
            "update",
            "-c",
            changefeed_id,
            "--sink-uri=mysql://root@127.0.0.1:3306/?batch-dml-enable=true",
            "--no-confirm",
        )
        # resume changefeed
        case.call("cdc_cli_changefeed", "resume", "-c", changefeed_id)
        case.sql_file("data/test_finish.sql")
        # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
        case.downstream_table("batch_update_to_no_batch.v1")
        case.downstream_table("batch_update_to_no_batch.recover_and_insert")
        case.downstream_table("batch_update_to_no_batch.finish_mark")
        case.compare("conf/diff_config.toml")
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
