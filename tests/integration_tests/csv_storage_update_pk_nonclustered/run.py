import time

from harness import Case


def check_changefeed(case, name, timestamp, expected_splits, expect_equal):
    config = case.directory / f"conf/{name}.toml"
    path = case.work / "storage_test" / name
    uri = f"{path.as_uri()}?flush-interval=5s"
    case.call("cdc_cli_changefeed", "create", f"--start-ts={timestamp}", f"--sink-uri={uri}",
              f"--config={config}", "-c", name)
    case.call("run_storage_consumer", case.work, uri, config, name)
    time.sleep(8)
    diff = case.work / "diff_config.toml"
    diff.write_text((case.directory / "conf/diff_config.toml").read_text().replace("<suffix>", name))
    result = case.call("check_sync_diff", case.work, diff, 100 if expect_equal else 30, check=False)
    if (result == 0) != expect_equal:
        raise AssertionError(f"{name}: expected row equality {expect_equal}, diff exited with {result}")
    if result != 0:
        print(f"check_sync_diff failed as expected for {name}", flush=True)
    with (case.work / "cdc.log").open(errors="replace") as stream:
        splits = sum("split update event" in line for line in stream)
    if splits != expected_splits:
        raise AssertionError(f"{name}: expected {expected_splits} update splits, received {splits}")
    case.sql("DROP DATABASE IF EXISTS test", "DOWN")


def main():
    with Case(__file__) as case:
        if case.sink != "storage":
            case.skip("requires the storage sink")
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.server()
        timestamp = case.timestamp()
        case.sql_file("data/prepare.sql")
        case.sql_file("data/run.sql")
        for index, (expected, equal) in enumerate(((10, True), (10, False), (10, False), (20, True)), 1):
            check_changefeed(case, f"changefeed{index}", timestamp, expected, equal)
        case.finish()


if __name__ == "__main__":
    main()
