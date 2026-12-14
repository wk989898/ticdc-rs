from datetime import date, timedelta
import time

from harness import Case


def historical_files(work):
    yesterday = (date.today() - timedelta(days=1)).isoformat()
    stale = (date.today() - timedelta(days=2)).isoformat()
    fixtures = (
        ("storage_test/test/multi_data_type", yesterday, False),
        ("storage_test/test/multi_charset", stale, True),
        ("storage_test/test/binary_columns", stale, True),
        ("storage_test/test/multi_data_type_dummy", stale, True),
        ("storage_test/test/multi_charset_dummy", stale, True),
        ("storage_test/test/binary_columns_dummy", yesterday, False),
        ("storage_test/test2/multi_data_type", stale, True),
        ("storage_test/test2/multi_charset", stale, True),
        ("storage_test/test2/binary_columns", yesterday, False),
        ("storage_test_default/test/multi_data_type", "2022-01-01", False),
        ("storage_test_default/test/multi_charset", "2022-01-02", False),
        ("storage_test_default/test/binary_columns", "2022-01-03", False),
    )
    files = {}
    for prefix, day, expired in fixtures:
        directory = work / prefix / day
        (directory / "meta").mkdir(parents=True)
        (directory / "meta/CDC.index").touch()
        for index in range(1, 11):
            path = directory / f"{index}.data"
            path.touch()
            files[path] = expired
    return files


def assert_files(files, cleanup):
    for path, expired in files.items():
        expected = not (expired and cleanup)
        if path.is_file() != expected:
            raise AssertionError(f"expected file {path} existence: {expected}")


def main():
    with Case(__file__) as case:
        if case.sink != "storage":
            case.skip("requires the storage sink")
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.server()
        files = historical_files(case.work)
        default = case.work / "storage_test_default"
        case.call("cdc_cli_changefeed", "create", f"--sink-uri={default.as_uri()}?flush-interval=5s",
                  "-c", "default-config-test", f"--config={case.directory / 'conf/changefeed-default.toml'}")
        time.sleep(20)
        assert_files(files, cleanup=False)
        config = case.directory / "conf/changefeed.toml"
        uri = f"{(case.work / 'storage_test').as_uri()}?flush-interval=5s"
        case.call("cdc_cli_changefeed", "create", f"--sink-uri={uri}", f"--config={config}")
        time.sleep(20)
        assert_files(files, cleanup=True)
        case.sql_file("data/schema.sql")
        case.sql_file("data/data.sql")
        case.start_consumer(uri, config=config)
        time.sleep(8)
        case.compare("conf/diff_config.toml", 100)
        case.finish()


if __name__ == "__main__":
    main()
