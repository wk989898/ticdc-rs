import uuid

from harness import Case


case = Case(__file__)
if case.sink == "kafka":
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.server()
        version = case.env["KAFKA_VERSION"]
        for codec in ("gzip", "snappy", "lz4", "zstd"):
            start = case.timestamp()
            topic = f"ticdc-kafka-compression-{codec}-{uuid.uuid4().hex[:8]}"
            uri = f"kafka://127.0.0.1:9092/{topic}?protocol=canal-json&enable-tidb-extension=true"
            case.call("cdc_cli_changefeed", "create", f"--start-ts={start}", "-c", codec,
                      f"--sink-uri={uri}&kafka-version={version}&compression={codec}")
            case.start_consumer(f"{uri}&version={version}")
            case.sql_file(f"data/{codec}_data.sql")
            case.downstream_table(f"test.{codec}_finish_mark", 200)
            case.compare("conf/diff_config.toml")
            case.call("cdc_cli_changefeed", "pause", "-c", codec)
            case.call("cdc_cli_changefeed", "remove", "-c", codec)
        case.finish()
