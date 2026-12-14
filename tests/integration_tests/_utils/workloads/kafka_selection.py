"""Shared projected-row assertions for column selection fixtures."""

from contextlib import ExitStack
import subprocess
import sys
import time
from urllib.error import URLError
from urllib.request import Request, urlopen
import uuid


def registry(case):
    from harness import WORKLOADS

    logfile = case.work / "schema-registry.log"
    case.spawn((sys.executable, "-B", WORKLOADS / "schema_registry.py"),
               {"output": (logfile, "wb"), "stderr": subprocess.STDOUT})
    base = "http://127.0.0.1:8088"
    for _ in range(30):
        try:
            with urlopen(base, timeout=5):
                break
        except URLError:
            time.sleep(2)
    else:
        raise TimeoutError("schema registry did not start")
    config = Request(base + "/config", method="PUT", data=b'{"compatibility":"NONE"}',
                     headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})
    with urlopen(config, timeout=5) as response:
        if response.status != 200:
            raise AssertionError(f"schema registry returned HTTP {response.status}")
    return base


def compare(case, config, databases):
    endpoints = []
    for direction, name in (("UP", "upstream"), ("DOWN", "downstream")):
        endpoints.extend((f"--{name}-host", case.env[f"{direction}_TIDB_HOST"],
                          f"--{name}-port", case.env[f"{direction}_TIDB_PORT"]))
    case.workload("checksum.py", *endpoints, "--databases", databases, "--config", config)


def selector(case, protocol):
    if case.sink != "kafka":
        return
    with case, ExitStack() as stack:
        avro = protocol == "avro"
        address = registry(case) if avro else None
        case.call("start_tidb_cluster", "--workdir", case.work)
        start = case.timestamp()
        case.server()
        topic = f"column-selector-{protocol}-{uuid.uuid4().hex[:8]}"
        uri = f"kafka://127.0.0.1:9092/{topic}?protocol={protocol}&enable-tidb-extension=true"
        uri += "&avro-enable-watermark=true" if avro else "&partition-num=1"
        config = case.directory / "conf/changefeed.toml"
        flags = [f"--schema-registry={address}"] if avro else []
        case.call("cdc_cli_changefeed", "create", f"--start-ts={start}", f"--sink-uri={uri}", "-c", "test",
                  f"--config={config}", *flags)
        if avro:
            case.start_consumer(uri, config=config, schema_registry=address)
        else:
            output = stack.enter_context((case.work / "cdc_kafka_consumer_stdout.log").open("w"))
            source = f"root@tcp({case.env['UP_TIDB_HOST']}:{case.env['UP_TIDB_PORT']})/?"
            process = subprocess.Popen(["cdc_kafka_consumer", "--upstream-uri", uri,
                                        "--downstream-uri=mysql://root@127.0.0.1:3306/?safe-mode=true&batch-dml-enable=false&enable-ddl-ts=false",
                                        f"--upstream-tidb-dsn={source}", f"--config={config}",
                                        "--log-file", str(case.work / "cdc_kafka_consumer.log")],
                                       env=case.env, stdout=output, stderr=output)

            def stop():
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
            stack.callback(stop)
        case.sql_file("data/data.sql")
        if avro:
            time.sleep(10)
        case.downstream_table("test.finishmark" if avro else "test1.finishmark")
        compare(case, config, "test" if avro else "test,test1")
        case.finish()


def storage_selector(case, protocol):
    if case.sink != "storage":
        raise ValueError(f"unsupported sink for storage column selection: {case.sink}")
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        start = case.timestamp()
        case.server()
        uri = (case.work / "storage_test").as_uri() + f"?flush-interval=5s&protocol={protocol}"
        if protocol == "canal-json":
            uri += "&enable-tidb-extension=true"
        config = case.directory / "conf/changefeed.toml"
        case.call("cdc_cli_changefeed", "create", f"--start-ts={start}", f"--sink-uri={uri}",
                  "-c", "test", f"--config={config}")
        case.sql_file("data/data.sql")
        case.start_consumer(uri, config=config)
        case.downstream_table("test1.finishmark")
        compare(case, config, "test,test1")
        case.finish()
