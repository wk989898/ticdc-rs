import time

from harness import Case
from sql import connect, endpoint, rows


TABLE = "batch_update_to_no_batch.composite_key_nul"
MODES = ("batch", "no_batch", "safe_mode")


def composite_keys(case, mode):
    # Each pair would collide if its components were joined by a NUL byte.
    # Run separate autocommit statements so a later batch cannot repair a loss.
    workload = case.work / f"composite-{mode}.sql"
    with workload.open("w") as output:
        for i in range(1, 1001):
            prefix = f"{mode}-{i}"
            output.write(f"INSERT INTO {TABLE} VALUES (CONCAT('{prefix}', 0x61), 0x620063);\n"
                         f"INSERT INTO {TABLE} VALUES (CONCAT('{prefix}', 0x610062), 0x63);\n"
                         f"DELETE FROM {TABLE} WHERE a = CONCAT('{prefix}', 0x61) AND b = 0x620063;\n")
    case.sql_file(workload)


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
        composite_keys(case, "batch")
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
        composite_keys(case, "no_batch")
        # pause changefeed
        case.call("cdc_cli_changefeed", "pause", "-c", changefeed_id)
        # Re-enable batching in safe mode.
        case.call(
            "cdc_cli_changefeed",
            "update",
            "-c",
            changefeed_id,
            "--sink-uri=mysql://root@127.0.0.1:3306/?batch-dml-enable=true&safe-mode=true",
            "--no-confirm",
        )
        # resume changefeed
        case.call("cdc_cli_changefeed", "resume", "-c", changefeed_id)
        composite_keys(case, "safe_mode")
        case.sql_file("data/test_finish.sql")
        # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
        case.downstream_table("batch_update_to_no_batch.v1")
        case.downstream_table("batch_update_to_no_batch.recover_and_insert")
        case.downstream_table("batch_update_to_no_batch.finish_mark")
        case.compare("conf/diff_config.toml")
        expected = {(f"{mode}-{i}a\x00b".encode(), b"c") for mode in MODES for i in range(1, 1001)}
        with connect(*endpoint("DOWN")) as db:
            actual = set(rows(db, f"SELECT a, b FROM {TABLE}"))
        if actual != expected:
            raise AssertionError(f"composite keys missing {len(expected - actual)}, extra {len(actual - expected)}")
        print("Verified 3000 distinct composite keys across batch, non-batch and safe modes")
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
