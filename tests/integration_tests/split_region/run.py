import json
from pathlib import Path
import random
import subprocess

from cdc_api import Client
from harness import Case


FEED = "split-region"


def update_pulsar_config(case):
    # The CLI update and a subsequent write of the public configuration
    # must both retain the private OAuth setting.
    api = Client()
    path = f"/changefeeds/{FEED}"
    keyspace = case.env["KEYSPACE_NAME"]
    case.call("cdc_cli_changefeed", "pause", "-c", FEED)
    current = api.request("GET", path, keyspace=keyspace)
    config = current["config"]
    assert config["memory_quota"] == 2097152
    assert "oauth2-private-key" not in config["sink"]["pulsar_config"]["oauth2"]
    config["memory_quota"] = 3145728
    updated = api.request("PUT", path, {"replica_config": config}, keyspace=keyspace)
    case.call("cdc_cli_changefeed", "resume", "-c", FEED)
    case.sql("INSERT INTO split_region.test1(id, val) VALUES (1073747000, 42)")
    case.compare("conf/diff_config.toml")
    saved = api.request("GET", path, keyspace=keyspace)
    assert saved["config"]["memory_quota"] == 3145728
    private_path = str(case.work / "credential.json")
    if private_path in json.dumps([current, updated, saved]):
        raise AssertionError("Pulsar private key path present in API response")
    for name in ["create-output.txt", "update-output.txt", "cdc.log", "stdout.log"]:
        if private_path in (case.work / name).read_text(errors="replace"):
            raise AssertionError(f"Pulsar private key path present in {name}")
    print("Verified Pulsar OAuth retained and redacted through CLI and API updates")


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
        create = ("cdc_cli_changefeed", "create", "-c", FEED, f"--start-ts={start_ts}",
                  f"--sink-uri={sink_uri}", "--config", case.work / "pulsar_test.toml")
        if case.sink == "pulsar":
            case.pipeline([(create, {"output": (case.work / "create-output.txt", "wb"), "stderr": subprocess.STDOUT})])
        else:
            case.call(*create)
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
        if case.sink == "pulsar":
            case.call("cdc_cli_changefeed", "pause", "-c", FEED)
            update = case.work / "update.toml"
            update.write_text("memory-quota = 2097152\n")
            args = ("cdc_cli_changefeed", "update", "-c", FEED, "--config", update, "--no-confirm")
            case.pipeline([(args, {"output": (case.work / "update-output.txt", "wb"), "stderr": subprocess.STDOUT})])
            case.call("cdc_cli_changefeed", "resume", "-c", FEED)
        # split table into 5 regions, run some other DMLs and check data is synchronized to downstream
        case.sql("split table split_region.test1 between (1) and (100000) regions 50;")
        case.sql("split table split_region.test2 between (1) and (100000) regions 50;")
        case.sql_file("data/increment.sql")
        case.compare("conf/diff_config.toml")
        if case.sink == "pulsar":
            update_pulsar_config(case)
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
