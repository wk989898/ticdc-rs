from pathlib import Path
import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        pd_addr = ""
        tls_dir = str(Path(f"{case.directory}/../_certificates").resolve())
        case.env["TICDC_RS_USER"] = "ticdc"
        case.env["TICDC_RS_PASSWORD"] = "ticdc_secret"

        def check_changefeed_count(*args):
            nonlocal pd_addr
            pd_addr = args[0]
            expected = args[1]
            feed_count = case.pipeline(
                [
                    (("cdc_cli_changefeed", "list", f"--pd={pd_addr}"), {}),
                    (("jq", ".|length"), {}),
                ],
                capture=True,
            )
            if feed_count != expected:
                print(
                    f"[{time.strftime('%c')}] <<<<< unexpect changefeed count! expect {expected} got {feed_count} >>>>>",
                    flush=True,
                )
                raise SystemExit(1)
            print(f"changefeed count {feed_count} check pass, pd_addr: {pd_addr}", flush=True)

        def run():
            nonlocal pd_addr
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work, "--multiple-upstream-pd", "true")
            case.sql("CREATE USER 'ticdc'@'%' IDENTIFIED BY 'ticdc_secret';")
            pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
            # record tso before we create tables to skip the system table DDLs
            start_ts = case.timestamp()
            case.sql("CREATE table test.simple(id int primary key, val int);")
            case.sql("CREATE table test.`simple-dash`(id int primary key, val int);")
            case.pipeline(
                [
                    (
                        ("echo", '   [security]   client-user-required = true   client-allowed-user = ["ticdc"]'),
                        {"output": (f"{case.work}/server.toml", "wb")},
                    )
                ]
            )
            case.server("--config", f"{case.work}/server.toml")
            cdc_pid = case.call("get_cdc_pid", case.env["CDC_HOST"], case.env["CDC_PORT"], capture=True)
            topic_name = f"ticdc-cli-test-{random.randrange(32768)}"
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
                    sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
            uuid = "custom-changefeed-name"
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--start-ts={start_ts}",
                f"--sink-uri={sink_uri}",
                "--tz=Asia/Shanghai",
                f"-c={uuid}",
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
            # Make sure changefeed is created.
            case.downstream_table("test.simple")
            case.downstream_table("test.`simple-dash`")
            case.call(
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                uuid,
                "normal",
                "null",
                "",
            )
            check_changefeed_count(f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}", "1")
            check_changefeed_count(f"http://{case.env['UP_PD_HOST_2']}:{case.env['UP_PD_PORT_2']}", "1")
            check_changefeed_count(f"http://{case.env['UP_PD_HOST_3']}:{case.env['UP_PD_PORT_3']}", "1")
            check_changefeed_count(
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']},http://{case.env['UP_PD_HOST_2']}:{case.env['UP_PD_PORT_2']},http://{case.env['UP_PD_HOST_3']}:{case.env['UP_PD_PORT_3']}",
                "1",
            )
            # Make sure changefeed can not be created if the name is already exists.
            exists = case.pipeline(
                [
                    (
                        (
                            "cdc_cli_changefeed",
                            "create",
                            f"--start-ts={start_ts}",
                            f"--sink-uri={sink_uri}",
                            f"--changefeed-id={uuid}",
                        ),
                        {"stderr": -2},
                    ),
                    (("grep", "-oE", "already exists"), {}),
                ],
                capture=True,
                check=False,
            )
            if not exists:
                print(f"[{time.strftime('%c')}] <<<<< unexpect output got {exists} >>>>>", flush=True)
                raise SystemExit(1)
            # Update changefeed failed because changefeed is running
            Path(f"{case.work}/changefeed.toml").write_text(
                "case-sensitive = true\n[scheduler]\nenable-table-across-nodes = true\n"
            )
            update_result = case.pipeline(
                [
                    (
                        (
                            "cdc_cli_changefeed",
                            "update",
                            f"--pd={pd_addr}",
                            f"--config={str(case.work) + '/changefeed.toml'}",
                            "--no-confirm",
                            "--changefeed-id",
                            uuid,
                        ),
                        {},
                    )
                ],
                capture=True,
                check=False,
            )
            if "can only update changefeed config when it is stopped" not in str(update_result):
                print(
                    f"update changefeed config should fail when changefeed is running, got {update_result}", flush=True
                )
            # Pause changefeed
            if case.call("cdc_cli_changefeed", "--changefeed-id", uuid, "pause", check=False) == 0:
                time.sleep(3)
            case.call(
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                uuid,
                "stopped",
                "null",
                "",
            )
            # Update changefeed
            case.call(
                "cdc_cli_changefeed",
                "update",
                f"--pd={pd_addr}",
                f"--config={str(case.work) + '/changefeed.toml'}",
                "--no-confirm",
                "--changefeed-id",
                uuid,
            )
            changefeed_info = case.pipeline(
                [
                    (
                        (
                            "curl",
                            "-s",
                            "-X",
                            "GET",
                            f"http://127.0.0.1:8300/api/v2/changefeeds/{uuid}?keyspace={case.env['KEYSPACE_NAME']}",
                        ),
                        {"stderr": -2},
                    )
                ],
                capture=True,
            )
            if '"case_sensitive":true' not in str(changefeed_info):
                print(
                    f"[{time.strftime('%c')}] <<<<< changefeed info is not updated as expected {changefeed_info} >>>>>",
                    flush=True,
                )
                raise SystemExit(1)
            if '"enable_table_across_nodes":true' not in str(changefeed_info):
                print(
                    f"[{time.strftime('%c')}] <<<<< changefeed info is not updated as expected {changefeed_info} >>>>>",
                    flush=True,
                )
                raise SystemExit(1)
            # Resume changefeed
            if case.call("cdc_cli_changefeed", "--changefeed-id", uuid, "resume", check=False) == 0:
                time.sleep(3)
            case.call(
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                uuid,
                "normal",
                "null",
                "",
            )
            # Remove changefeed
            if case.call("cdc_cli_changefeed", "--changefeed-id", uuid, "remove", check=False) == 0:
                time.sleep(3)
            check_changefeed_count(f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}", "0")
            if (
                case.call(
                    "cdc_cli_changefeed",
                    "create",
                    f"--sink-uri={sink_uri}",
                    "--tz=Asia/Shanghai",
                    f"-c={uuid}",
                    check=False,
                )
                == 0
            ):
                time.sleep(3)
            case.call(
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                uuid,
                "normal",
                "null",
                "",
            )
            # Make sure bad sink url fails at creating changefeed.
            badsink = case.pipeline(
                [
                    (
                        ("cdc_cli_changefeed", "create", f"--start-ts={start_ts}", "--sink-uri=mysql://badsink"),
                        {"stderr": -2},
                    ),
                    (("grep", "-oE", "fail"), {}),
                ],
                capture=True,
            )
            if not badsink:
                print(f"[{time.strftime('%c')}] <<<<< unexpect output got {badsink} >>>>>", flush=True)
                raise SystemExit(1)
            # Test Kafka SSL connection.
            if case.sink == "kafka":
                ssl_topic_name = f"ticdc-cli-test-ssl-{random.randrange(32768)}"
                sink_uri = f"kafka://127.0.0.1:9093/{ssl_topic_name}?protocol=open-protocol&ca={tls_dir}/ca.pem&cert={tls_dir}/client.pem&key={tls_dir}/client-key.pem&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760&insecure-skip-verify=true"
                case.call(
                    "cdc_cli_changefeed",
                    "create",
                    f"--start-ts={start_ts}",
                    f"--sink-uri={sink_uri}",
                    "--tz=Asia/Shanghai",
                )
            # Test unsafe commands
            print("Start delete service gc safepoint", flush=True)
            case.pipeline(
                [
                    (("echo", "y"), {}),
                    (("run_cdc_cli", "unsafe", "delete-service-gc-safepoint", "-k", case.env["KEYSPACE_NAME"]), {}),
                ]
            )
            print("Pass delete service gc safepoint", flush=True)
            print("Start reset", flush=True)
            case.call("run_cdc_cli", "unsafe", "reset", "--no-confirm", f"--pd={pd_addr}")
            print("Pass reset", flush=True)
            # ensure server exit
            # ensure 30 "! ps -p $cdc_pid > /dev/null 2>&1"
            case.wait_for(
                30,
                lambda: case.pipeline(
                    [(("kill", "-0", cdc_pid), {"output": ("/dev/null", "wb"), "stderr": -2})], check=False
                )
                != 0,
            )
            # restart server
            case.server(
                "--logsuffix",
                f"_{case.name}_restart",
                "--addr",
                "127.0.0.1:8300",
                "--config",
                f"{case.work}/server.toml",
            )
            # Check if the coordinator is online
            owner_online = "0"
            for i in range(1, 101):
                if (
                    case.pipeline(
                        [
                            (("curl", "-s", "-X", "GET", "http://127.0.0.1:8300/api/v2/captures"), {}),
                            (("grep", "-q", '"is_owner":true'), {}),
                        ],
                        check=False,
                    )
                    == 0
                ):
                    owner_online = "1"
                    break
                print(f"owner is not online, retry again, this is the {i} time", flush=True)
                time.sleep(1)
            if int(owner_online) != 1:
                print(f"[{time.strftime('%c')}] <<<<< coordinator is not online >>>>>", flush=True)
                case.call("run_cdc_cli", "capture", "list")
                raise SystemExit(1)
            ts = case.timestamp()
            if case.env["NEXT_GEN"] == "1":
                keyspace_id = case.pipeline(
                    [
                        (("pd-ctl", f"-u={pd_addr}", "keyspace", "show", "name", case.env["KEYSPACE_NAME"]), {}),
                        (("jq", "-r", ".id"), {}),
                    ],
                    capture=True,
                )
                region_id = case.pipeline(
                    [
                        (("pd-ctl", "region", "keyspace", "id", keyspace_id), {}),
                        (("jq", '.regions[] | select(.start_key | startswith("78")) | .id'), {}),
                        (("head", "-n", "1"), {}),
                    ],
                    capture=True,
                )
                case.call(
                    "run_cdc_cli", "unsafe", "resolve-lock", "-k", case.env["KEYSPACE_NAME"], f"--region={region_id}"
                )
                case.call(
                    "run_cdc_cli",
                    "unsafe",
                    "resolve-lock",
                    "-k",
                    case.env["KEYSPACE_NAME"],
                    f"--region={region_id}",
                    f"--ts={ts}",
                )
            else:
                region_id = case.pipeline(
                    [(("pd-ctl", f"-u={pd_addr}", "region"), {}), (("jq", ".regions[0].id"), {})], capture=True
                )
                case.call("run_cdc_cli", "unsafe", "resolve-lock", f"--region={region_id}")
                case.call("run_cdc_cli", "unsafe", "resolve-lock", f"--region={region_id}", f"--ts={ts}")
            time.sleep(3)
            # make sure ticdc-rs does not panic
            case.call("curl", "http://127.0.0.1:8300/status")
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
