import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        max_retries = "10"

        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
        topic_name = f"ticdc-changefeed-pause-resume-{random.randrange(32768)}"
        match str(case.sink):
            case "kafka":
                sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760"
            case "storage":
                sink_uri = (
                    f"file://{case.work}/storage_test/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                )
            case "pulsar":
                case.call("run_pulsar_cluster", case.work, "normal")
                sink_uri = f"pulsar://127.0.0.1:6650/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
            case _:
                sink_uri = "mysql://normal:123456@127.0.0.1:3306/?max-txn-row=1"
        case.server("--addr", "127.0.0.1:8300", "--pd", pd_addr)
        now = case.timestamp()
        # 90s after now
        target_ts = int(now) + ((90 * (10**3)) * (2**18))
        changefeed_id = case.pipeline(
            [
                (
                    ("cdc_cli_changefeed", "create", f"--sink-uri={sink_uri}", f"--target-ts={target_ts}"),
                    {"stderr": -2},
                ),
                (("grep", "^ID:"), {}),
                (("head", "-n1"), {}),
                (("awk", "-F", " ", "{print $2}"), {}),
            ],
            capture=True,
        )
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
        case.sql("CREATE DATABASE changefeed_finish;")
        case.sql(
            "CREATE table changefeed_finish.t (id int primary key auto_increment, t datetime DEFAULT CURRENT_TIMESTAMP)"
        )
        for i in range(1, 10 + 1):
            case.sql("insert into changefeed_finish.t values (),(),(),()")
        case.compare("conf/diff_config.toml")
        time.sleep(90)
        case.retry(int(max_retries), "check_changefeed_state", pd_addr, changefeed_id, "finished", "null", "")
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
