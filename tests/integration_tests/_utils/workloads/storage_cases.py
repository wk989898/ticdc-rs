"""Fixture setup shared by local storage and partition replay tests."""

import time


def basic(case, *, extension=False, partitioned=False, csv=False):
    if case.sink != "storage":
        return
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        if partitioned:
            case.sql("SET @@global.tidb_enable_exchange_partition=on", "DOWN")
            for index in range(3):
                case.server("--addr", f"127.0.0.1:{8300 + index}", "--logsuffix", index)
        else:
            case.server()
        root = case.work / "storage_test"
        uri = f"{root.as_uri()}?flush-interval=5s"
        if extension:
            uri += "&enable-tidb-extension=true"
        config = case.directory / "conf/changefeed.toml"
        case.call("cdc_cli_changefeed", "create", f"--sink-uri={uri}", f"--config={config}")
        if partitioned:
            if csv:
                time.sleep(20)
            case.sql_file("data/prepare.sql")
        else:
            case.sql_file("data/schema.sql")
            case.sql_file("data/data.sql")
        case.start_consumer(uri, config=config)
        time.sleep(20 if partitioned and csv else 8)
        if partitioned:
            for table in ("partition_table.t", "partition_table.t1", "partition_table.finish_mark"):
                case.downstream_table(table)
            case.compare("conf/diff_config.toml")
        else:
            case.compare("conf/diff_config.toml", 100)
            if extension:
                for file in root.rglob("*.csv"):
                    with file.open("rb") as data:
                        if not data.readline().startswith(b"ticdc-meta"):
                            raise AssertionError(f"missing CSV header in {file}")
        case.finish()
