import uuid

from harness import Case


case = Case(__file__)
if case.sink == "kafka":
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        start = case.timestamp()
        case.server()
        version = case.env["KAFKA_VERSION"]
        uri = f"kafka://127.0.0.1:9092/big-message-test-{uuid.uuid4().hex[:8]}?protocol=open-protocol&partition-num=1"
        case.call("cdc_cli_changefeed", "create", f"--start-ts={start}",
                  f"--sink-uri={uri}&kafka-version={version}&max-message-bytes=12582912")
        case.start_consumer(f"{uri}&version={version}")
        data = case.work / "test.sql"
        case.workload("kafka_big_messages.py", "--row-count=15", f"--sql-file-path={data}")
        case.sql_file(data)
        case.downstream_table("kafka_big_messages.test")
        case.compare("conf/diff_config.toml")
        case.finish()
