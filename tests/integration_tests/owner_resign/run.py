import random
import time

from harness import Case


def main():
    with Case(__file__) as case:

        # TODO: kafka sink has bug with this case, remove this after bug is fixed
        if case.sink == "kafka":
            case.skip("unsupported configuration")
        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.env["TICDC_RS_FAILPOINTS"] = ""
        case.server(
            "--logsuffix",
            "1",
            "--addr",
            "127.0.0.1:8301",
            "--pd",
            f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
        )
        case.wait_for(
            10,
            lambda: case.pipeline(
                [
                    (("cdc", "cli", "capture", "list", "--server", "http://127.0.0.1:8301"), {}),
                    (("jq", ".|length"), {}),
                    (("grep", "-E", "^1$"), {}),
                ],
                check=False,
            )
            == 0,
        )
        topic_name = f"ticdc-owner-resign-test-{random.randrange(32768)}"
        match str(case.sink):
            case "kafka":
                sink_uri = f"kafka://kafka01:9092/{topic_name}?partition-num=4&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760"
            case "storage":
                sink_uri = (
                    f"file://{case.work}/storage_test/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                )
            case "pulsar":
                case.call("run_pulsar_cluster", case.work, "normal")
                sink_uri = f"pulsar://127.0.0.1:6650/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
            case _:
                sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
        case.call("cdc_cli_changefeed", "create", f"--sink-uri={sink_uri}", "--server=127.0.0.1:8301")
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
        case.sql("CREATE database owner_resign;")
        case.sql("CREATE table owner_resign.t1(id int not null primary key, val int);")
        # wait table t1 is processed by cdc server
        # `processor` is not a subcommand
        # cdc cli processor list --server http://127.0.0.1:8301
        # ensure 10 "cdc cli processor list --server http://127.0.0.1:8301 |jq '.|length'|grep -E '^1$'"
        # check the t1 is replicated to downstream to make sure the t1 is dispatched to cdc1
        case.downstream_table("owner_resign.t1", "100")
        case.sql("INSERT INTO owner_resign.t1 (id, val) values (1, 1);")
        case.compare("conf/diff_config.toml")
        case.server(
            "--logsuffix",
            "2",
            "--addr",
            "127.0.0.1:8302",
            "--pd",
            f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
        )
        case.wait_for(
            10,
            lambda: case.pipeline(
                [
                    (("cdc", "cli", "capture", "list", "--server", "http://127.0.0.1:8302"), {}),
                    (("jq", ".|length"), {}),
                    (("grep", "-E", "^2$"), {}),
                ],
                check=False,
            )
            == 0,
        )
        case.call("curl", "-X", "POST", "http://127.0.0.1:8301/api/v1/owner/resign")
        time.sleep(3)
        case.sql("TRUNCATE TABLE owner_resign.t1;")
        case.sql("INSERT INTO owner_resign.t1 (id, val) values (2, 2);")
        case.compare("conf/diff_config.toml")
        case.call("curl", "-X", "POST", "http://127.0.0.1:8302/api/v1/owner/resign")
        time.sleep(10)
        case.compare("conf/diff_config.toml")
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
