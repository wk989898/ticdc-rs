import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        max_retries = "20"
        mock_schema_registry_port = case.env.get("MOCK_SCHEMA_REGISTRY_PORT", "") or "18088"
        mock_schema_registry_pid = ""

        def start_mock_schema_registry():
            nonlocal mock_schema_registry_pid
            last_process = case.spawn(
                ("python3", "-u", f"{case.directory}/mock_schema_registry.py", mock_schema_registry_port),
                {"output": (f"{case.work}/mock_schema_registry.log", "wb"), "stderr": -2},
            )
            mock_schema_registry_pid = last_process.pid
            i = "0"
            while not (
                case.call(
                    "curl", "-o", "/dev/null", "-fsS", f"http://127.0.0.1:{mock_schema_registry_port}", check=False
                )
                == 0
            ):
                i = int(i) + 1
                if int(i) > 30:
                    print("failed to start mock schema registry", flush=True)
                    raise SystemExit(1)
                time.sleep(1)

        def create_changefeed(protocol, changefeed_id, topic_name, start_ts):

            sink_uri = ""
            match str(protocol):
                case "avro":
                    sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=avro&enable-tidb-extension=true&avro-enable-watermark=true&partition-num=1&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760&avro-decimal-handling-mode=string&avro-bigint-unsigned-handling-mode=string"
                case _:
                    print(f"unsupported protocol: {protocol}", flush=True)
                    raise SystemExit(1)
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--start-ts={start_ts}",
                f"--sink-uri={sink_uri}",
                "-c",
                changefeed_id,
                f"--schema-registry=http://127.0.0.1:{mock_schema_registry_port}",
            )
            case.wait_for(
                int(max_retries),
                lambda: case.call("check_changefeed_status", "127.0.0.1:8300", changefeed_id, "normal", check=False)
                == 0,
            )

        def run():
            if case.sink != "kafka":
                case.skip("unsupported configuration")
            case.reset_workdir()
            start_mock_schema_registry()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.sql("CREATE DATABASE avro_schema_registry_error;")
            case.sql("CREATE TABLE avro_schema_registry_error.t1(id INT PRIMARY KEY, v VARCHAR(32));")
            start_ts = case.timestamp()
            case.server()
            avro_changefeed_id = f"avro-schema-registry-error-{random.randrange(32768)}"
            create_changefeed(
                "avro", avro_changefeed_id, f"ticdc-avro-schema-registry-error-{random.randrange(32768)}", start_ts
            )
            case.sql("INSERT INTO avro_schema_registry_error.t1 VALUES (1, 'trigger schema register');")
            case.wait_for(
                int(max_retries),
                lambda: case.call(
                    "check_changefeed_status",
                    "127.0.0.1:8300",
                    avro_changefeed_id,
                    "warning",
                    "last_warning",
                    "register schema failed with status 500",
                    check=False,
                )
                == 0,
            )
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
