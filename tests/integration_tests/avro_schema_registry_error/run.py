from concurrent.futures import ThreadPoolExecutor
import json
import random

from harness import Case


def check_registry_update(case, feed, registry):
    api = f"http://127.0.0.1:8300/api/v2/changefeeds/{feed}?keyspace={case.env['KEYSPACE_NAME']}"
    marker = "registry-test-marker"
    candidate = registry.replace("http://", f"http://mock:{marker}@")

    def check_output(text):
        if marker in text or "unexpected-registry-reply" in text:
            raise AssertionError("product output exposed the registry URL or response body")

    def config():
        response = case.call("curl", "-fsS", "--max-time", 10, api, capture=True)
        check_output(response)
        cfg = json.loads(response)["config"]
        if "schema_registry" in cfg["sink"]:
            raise AssertionError("changefeed query exposed the schema registry URL")
        return cfg

    def update(replica, expected):
        response = case.call(
            "curl", "-sS", "--max-time", 30, "-X", "PUT", "-H", "Content-Type: application/json",
            "--data-binary", json.dumps({"replica_config": replica}), "-w", "\\n%{http_code}", api, capture=True,
        )
        check_output(response)
        status = response.splitlines()[-1]
        if int(status) != expected:
            raise AssertionError(f"registry update returned HTTP {status}, expected {expected}")

    case.call("cdc_cli_changefeed", "pause", "-c", feed)
    original = config()
    for path in ("denied", "unexpected"):
        update({"memory_quota": 7 << 20, "sink": {"schema_registry": f"{candidate}/{path}"}}, 400)
        if config() != original:
            raise AssertionError(f"rejected registry update changed the config for {path}")
        print(f"registry {path} rejected, config unchanged", flush=True)

    # Hold the registry response until a separate request reads the paused feed.
    with ThreadPoolExecutor(max_workers=1) as pool:
        for result, quota in ((200, 8 << 20), (401, 9 << 20)):
            before = config()
            gate = case.work / f"pending-{result}"
            proposed = {"memory_quota": quota, "sink": {"schema_registry": f"{candidate}/{gate.name}"}}
            pending = pool.submit(update, proposed, 200 if result == 200 else 400)
            try:
                case.wait_for(100, gate.with_suffix(".entered").exists, interval=0.1)
                if config() != before or pending.done():
                    raise AssertionError(f"update finished before registry HTTP {result}")
            finally:
                gate.with_suffix(".release").touch()
            pending.result()
            after = config()
            if result == 200 and after["memory_quota"] != quota:
                raise AssertionError("approved registry update did not publish its memory quota")
            if result == 401 and after != before:
                raise AssertionError("denied registry update changed the config")
            print(f"registry HTTP {result} kept prior config while pending, final quota {after['memory_quota']}",
                  flush=True)

    # The display form omits the registry, so restore the original endpoint explicitly.
    original["sink"]["schema_registry"] = registry
    update(original, 200)
    check_output(case.call("cdc_cli_changefeed", "resume", "-c", feed, capture=True))
    for pattern in ("cdc*.log", "stdout*.log"):
        for path in case.work.glob(pattern):
            check_output(path.read_text(errors="replace"))
    print("registry validation output redacted", flush=True)


def main():
    with Case(__file__) as case:
        if case.sink != "kafka":
            case.skip("unsupported configuration")
        port = case.env.get("MOCK_SCHEMA_REGISTRY_PORT") or "18088"
        registry = f"http://127.0.0.1:{port}"
        case.spawn(
            ("python3", "-u", str(case.directory / "mock_schema_registry.py"), port, str(case.work)),
            {"output": (case.work / "mock_schema_registry.log", "wb"), "stderr": -2},
        )
        case.wait_for(30, lambda: case.call("curl", "-fsS", "-o", "/dev/null", registry, check=False) == 0,
                      interval=1)
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.sql("CREATE DATABASE avro_schema_registry_error;")
        case.sql("CREATE TABLE avro_schema_registry_error.t1(id INT PRIMARY KEY, v VARCHAR(32));")
        start_ts = case.timestamp()
        case.server()
        feeds = {}
        for protocol in ("avro", "debezium-avro"):
            feed = f"{protocol}-schema-registry-error-{random.randrange(32768)}"
            feeds[protocol] = feed
            decimal = "precise" if protocol == "debezium-avro" else "string"
            sink = (f"kafka://127.0.0.1:9092/ticdc-{feed}?protocol={protocol}&enable-tidb-extension=true"
                    f"&avro-enable-watermark=true&partition-num=1&kafka-version={case.env['KAFKA_VERSION']}"
                    f"&max-message-bytes=10485760&avro-decimal-handling-mode={decimal}"
                    "&avro-bigint-unsigned-handling-mode=string")
            case.call("cdc_cli_changefeed", "create", f"--start-ts={start_ts}", f"--sink-uri={sink}",
                      "-c", feed, f"--schema-registry={registry}")
            case.retry(20, "check_changefeed_status", "127.0.0.1:8300", feed, "normal")

        check_registry_update(case, feeds["avro"], registry)
        case.sql("INSERT INTO avro_schema_registry_error.t1 VALUES (1, 'trigger schema register');")
        for protocol, feed in feeds.items():
            case.retry(20, "check_changefeed_status", "127.0.0.1:8300", feed, "warning", "last_warning",
                       "register schema failed with status 500")
            print(f"{protocol} reported registry HTTP 500", flush=True)
        case.finish()


if __name__ == "__main__":
    main()
