from harness import Case
from kafka_selection import registry


case = Case(__file__)
if case.sink == "kafka":
    with case:
        address = registry(case)
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.sql("SET GLOBAL tidb_enable_row_level_checksum=true")
        start = case.timestamp()
        case.server()
        uri = ("kafka://127.0.0.1:9092/ticdc-avro-test?protocol=avro&enable-tidb-extension=true"
               "&avro-enable-watermark=true&avro-decimal-handling-mode=string&avro-bigint-unsigned-handling-mode=string")
        config = case.directory / "conf/changefeed.toml"
        case.call("cdc_cli_changefeed", "create", f"--start-ts={start}", f"--sink-uri={uri}",
                  f"--config={config}", f"--schema-registry={address}")
        case.start_consumer(uri, config=config, schema_registry=address)
        case.sql_file("data/data.sql")
        case.downstream_table("test.finish_mark", 200)
        case.compare("conf/diff_config.toml")
        case.finish()
