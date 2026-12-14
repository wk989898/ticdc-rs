import random

from harness import Case


def main():
    with Case(__file__) as case:

        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        # record tso before we create tables to skip the system table DDLs
        start_ts = case.timestamp()
        case.server()
        topic_name = f"ticdc-charset-gbk-{random.randrange(32768)}"
        match str(case.sink):
            case "kafka":
                sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760"
            case "storage":
                sink_uri = (
                    f"file://{case.work}/storage_test/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                )
            case "pulsar":
                case.call("run_pulsar_cluster", case.work, "mtls")
                sink_uri = f"pulsar+ssl://127.0.0.1:6651/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
            case _:
                sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
        sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
        print("==================== create gbk changefeed ====================", flush=True)
        # sleep 100000000
        case.call("which", "cdc")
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
        case.sql_file("data/test.sql")
        # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
        case.downstream_table("charset_gbk_test0.t0")
        case.downstream_table("charset_gbk_test0.t1")
        case.downstream_table("charset_gbk_test1.t0")
        case.downstream_table("charset_gbk_test1.t1")
        case.downstream_table("test.finish_mark")
        print("check table exists success", flush=True)
        case.compare("conf/diff_config.toml", "60")
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
