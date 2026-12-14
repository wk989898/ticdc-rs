from pathlib import Path
import random

from harness import Case


def main():
    with Case(__file__) as case:

        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        # record tso before we create tables to skip the system table DDLs
        start_ts = case.timestamp()
        case.sql_file("data/prepare.sql")
        case.server()
        topic_name = f"ticdc-split-region-test-{random.randrange(32768)}"
        match str(case.sink):
            case "kafka":
                sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760"
            case "storage":
                sink_uri = (
                    f"file://{case.work}/storage_test/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                )
            case "pulsar":
                case.call("run_pulsar_cluster", case.work, "oauth")
                sink_uri = f"pulsar://127.0.0.1:6650/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
            case _:
                sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
        if case.sink == "pulsar":
            with Path(f"{case.work}/pulsar_test.toml").open("a") as stream:
                stream.write(
                    f'[sink.pulsar-config.oauth2]\n            oauth2-issuer-url="http://localhost:9096"\n            oauth2-audience="cdc-api-uri"\n            oauth2-client-id="1234"\n            oauth2-private-key="{case.work}/credential.json"\n'
                )
        else:
            case.pipeline([(("echo", ""), {"output": (f"{case.work}/pulsar_test.toml", "wb")})])
        case.call(
            "cdc_cli_changefeed",
            "create",
            f"--start-ts={start_ts}",
            f"--sink-uri={sink_uri}",
            "--config",
            f"{case.work}/pulsar_test.toml",
        )
        match str(case.sink):
            case "kafka":
                case.call(
                    "run_kafka_consumer",
                    case.work,
                    f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760",
                    f"{case.work}/pulsar_test.toml",
                )
            case "storage":
                case.call("run_storage_consumer", case.work, sink_uri, f"{case.work}/pulsar_test.toml", "")
            case "pulsar":
                case.call(
                    "run_pulsar_consumer",
                    "--upstream-uri",
                    sink_uri,
                    "--config",
                    f"{case.work}/pulsar_test.toml",
                    "--oauth2-private-key",
                    f"{case.work}/credential.json",
                    "--oauth2-issuer-url",
                    "http://localhost:9096",
                    "--oauth2-client-id",
                    "1234",
                )
        # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
        case.downstream_table("split_region.test1")
        case.downstream_table("split_region.test2")
        case.compare("conf/diff_config.toml")
        # split table into 5 regions, run some other DMLs and check data is synchronized to downstream
        case.sql("split table split_region.test1 between (1) and (100000) regions 50;")
        case.sql("split table split_region.test2 between (1) and (100000) regions 50;")
        case.sql_file("data/increment.sql")
        case.compare("conf/diff_config.toml")
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
