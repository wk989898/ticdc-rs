import random

from harness import Case


def main():
    with Case(__file__) as case:
        start_ts = ""
        stdout_file = f"{case.work}/stdout.log"

        def prepare_tidb_cluster():
            nonlocal start_ts
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            # record tso before we create tables to skip the system table DDLs
            start_ts = case.timestamp()
            case.sql("CREATE table test.simple1(id int primary key, val int);")

        def start_replication():
            case.server()
            topic_name = f"ticdc-server-tips-test-{random.randrange(32768)}"
            match str(case.sink):
                case "kafka":
                    sink_uri = f"kafka+ssl://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&kafka-client-id=cdc_server_tips&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760"
                case "storage":
                    sink_uri = (
                        f"file://{case.work}/storage_test/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                    )
                case "pulsar":
                    case.call("run_pulsar_cluster", case.work, "normal")
                    sink_uri = f"pulsar://127.0.0.1:6650/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                case _:
                    sink_uri = "mysql+ssl://normal:123456@127.0.0.1:3306/"
            case.call("cdc_cli_changefeed", "create", f"--start-ts={start_ts}", f"--sink-uri={sink_uri}")
            match str(case.sink):
                case "kafka":
                    case.call(
                        "run_kafka_consumer",
                        case.work,
                        f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760",
                    )
                case "storage":
                    case.call("run_storage_consumer", case.work, sink_uri, "", "")
                case "pulsar":
                    case.call("run_pulsar_consumer", "--upstream-uri", sink_uri)
            print("Succeed to create a changefeed, no usage tips should be printed", flush=True)

        prepare_tidb_cluster()
        start_replication()
        cdc_pid = case.call("get_cdc_pid", case.env["CDC_HOST"], case.env["CDC_PORT"], capture=True)
        case.call("kill_cdc_pid", cdc_pid)
        case.call("check_usage_tips", stdout_file, "true")

        # Invalid options must cause the server to exit and print usage.
        case.server("--supposed-to-fail", "true", "--pd", "None", "--logsuffix", "_invalid")
        case.call("check_usage_tips", case.work / "stdout_invalid.log", "false")
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
