from harness import Case


with Case(__file__) as case:
    if case.sink == "kafka":
        case.call("stop_tidb_cluster")
        case.call("curl", "--fail-with-body", "-i", "-X", "POST",
                  "-H", "Accept: application/json", "-H", "Content-Type: application/json",
                  "http://127.0.0.1:8083/connectors/", "--data-binary", f"@{case.directory / 'connector.json'}")
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.server()
        case.call("cdc_cli_changefeed", "create", "-c", "test",
                  "--sink-uri=kafka://127.0.0.1:9092/output_ticdc?protocol=debezium&kafka-version=2.4.0",
                  f"--config={case.directory / 'changefeed.toml'}")
        case.workload("debezium.py", "--dir", case.directory / "sql")
        case.finish(check_logs=False)
