from collections import Counter
import csv
import time

from harness import Case


def main():
    with Case(__file__) as case:
        if case.sink != "storage":
            case.skip("requires the storage sink")
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.server()
        storage = case.work / "storage_test"
        uri = f"{storage.as_uri()}?flush-interval=5s&enable-tidb-extension=true"
        config = case.directory / "conf/changefeed.toml"
        case.call("cdc_cli_changefeed", "create", f"--sink-uri={uri}", f"--config={config}")
        case.sql_file("data/schema.sql")
        case.sql_file("data/update.sql")
        time.sleep(30)
        table = storage / "test/test_update"
        case.wait_for(50, lambda: any(table.glob("*/*/*.csv")))
        counts = Counter()
        for file in sorted(table.glob("*/*/*.csv")):
            with file.open(newline="") as stream:
                counts.update(row[0] for row in csv.reader(stream) if row and row[0] in {"D", "I", "U"})
        if counts != {"U": 1, "I": 7, "D": 3}:
            raise AssertionError(f"unexpected CSV operation counts: {counts}")
        case.sql_file("data/data.sql")
        case.start_consumer(uri, config=config)
        time.sleep(8)
        case.compare("conf/diff_config.toml", 100)
        case.finish()


if __name__ == "__main__":
    main()
