from pathlib import Path
import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        i = ""
        table_count = "10"
        failpoint_api_test_name = "ticdc-rs/collector/FailpointAPITestValue"
        failpoint_api_test_value = "kv_client_stream_reconnect"

        def check_failpoint_log_value(value):
            nonlocal i

            log_file = f"{case.work}/cdc.log"
            for i in range(0, 60):
                if (
                    (Path(log_file).is_file())
                    and (case.call("grep", "-q", "failpoint api test value", log_file, check=False) == 0)
                ) and (case.call("grep", "-q", value, log_file, check=False) == 0):
                    return 0
                time.sleep(1)
            print(f"failpoint log value not found: {value}", flush=True)
            if Path(log_file).is_file():
                case.call("tail", "-n", "200", log_file)
            return 1

        # This test mainly verifies kv client force reconnect can work
        # Trigger force reconnect by failpoint injection

        def run():
            nonlocal i
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
            topic_name = f"kv-client-stream-reconnect-{random.randrange(32768)}"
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
                    sink_uri = "mysql://normal:123456@127.0.0.1:3306/?max-txn-row=1"
            # this will be triggered every 5s in logpuller
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/capture/InjectForceReconnect=return(true)"
            )
            case.server("--addr", "127.0.0.1:8300", "--pd", pd_addr)
            case.call(
                "enable_failpoint", "--name", failpoint_api_test_name, "--expr", f'return("{failpoint_api_test_value}")'
            )
            if case.sink == "pulsar":
                with Path(f"{case.work}/pulsar_test.toml").open("a") as stream:
                    stream.write(
                        f'[sink.pulsar-config.oauth2]\n          oauth2-issuer-url="http://localhost:9096"\n          oauth2-audience="cdc-api-uri"\n          oauth2-client-id="1234"\n          oauth2-private-key="{case.work}/credential.json"\n'
                    )
            else:
                case.pipeline([(("echo", ""), {"output": (f"{case.work}/pulsar_test.toml", "wb")})])
            changefeed_id = case.pipeline(
                [
                    (
                        (
                            "cdc_cli_changefeed",
                            "create",
                            f"--pd={pd_addr}",
                            f"--sink-uri={sink_uri}",
                            "--config",
                            f"{case.work}/pulsar_test.toml",
                        ),
                        {},
                    ),
                    (("grep", "^ID:"), {}),
                    (("head", "-n1"), {}),
                    (("awk", "{print $2}"), {}),
                ],
                capture=True,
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
            case.sql("CREATE DATABASE kv_client_stream_reconnect;")
            for i in range(1, int(table_count) + 1):
                case.sql(
                    f"create table kv_client_stream_reconnect.t{i} (id int primary key auto_increment, a int default 10);"
                )
            for i in range(1, 60 + 1):
                tbl = f"t{1 + int(random.randrange(32768)) % int(table_count)}"
                case.sql(f"insert into kv_client_stream_reconnect.{tbl} values (),(),();")
                time.sleep(1)
            check_failpoint_log_value(failpoint_api_test_value)
            case.call("disable_failpoint", "--name", failpoint_api_test_name)
            case.retry(20, "check_changefeed_state", pd_addr, changefeed_id, "normal", "null", "")
            case.compare("conf/diff_config.toml")
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
