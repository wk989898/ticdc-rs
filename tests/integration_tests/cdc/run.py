from harness import Case
import uuid


case = Case(__file__)
if case.sink in {"mysql", "kafka"}:
    with case:
        case.call("stop_tidb_cluster")
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.server()
        topic = f"ticdc-cdc-test-{uuid.uuid4().hex[:8]}"
        kafka = f"kafka://127.0.0.1:9092/{topic}?protocol=open-protocol&partition-num=4&max-message-bytes=10485760"
        uri = kafka if case.sink == "kafka" else "mysql://normal:123456@127.0.0.1:3306/"
        case.call("cdc_cli_changefeed", "create", f"--sink-uri={uri}")
        if case.sink == "kafka":
            case.call("run_kafka_consumer", case.work, kafka)
        case.workload("daily_cdc.py", log="tester.log")
        case.finish()
