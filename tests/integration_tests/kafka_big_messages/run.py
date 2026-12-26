"""Recover oversized Kafka rows by increasing only the topic limit."""

import subprocess
import time
import uuid

from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

from harness import Case
from kafka_selection import registry


SMALL = 512 << 10
LARGE = 2 << 20
PROTOCOLS = (
    ("canal_json", "canal-json", "&enable-tidb-extension=true"),
    ("open_protocol", "open-protocol", ""),
    ("async_error", "open-protocol", "&max-retry=0"),
    ("simple_json", "simple", ""),
    ("simple_avro", "simple", "&encoding-format=avro"),
    ("avro", "avro", "&enable-tidb-extension=true&avro-enable-watermark=true"
                     "&avro-decimal-handling-mode=string&avro-bigint-unsigned-handling-mode=string"),
)


def set_limit(admin, topic, limit, *, create=False):
    config = {"max.message.bytes": str(limit)}
    resource = ConfigResource(ConfigResource.Type.TOPIC, topic)
    if create:
        request = NewTopic(topic, num_partitions=1, replication_factor=1, config=config)
        admin.create_topics([request], request_timeout=15)[topic].result()
    else:
        resource.set_config("max.message.bytes", str(limit))
        # Every topic here is fresh and has only this one non-default setting.
        admin.alter_configs([resource], request_timeout=15)[resource].result()
    for _ in range(50):
        actual = admin.describe_configs([resource], request_timeout=10)[resource].result()
        if actual["max.message.bytes"].value == str(limit):
            return
        time.sleep(0.2)
    raise AssertionError(f"{topic} did not adopt max.message.bytes={limit}")


def check_recovery(case, admin, address, name, protocol, options):
    asynchronous = name == "async_error"
    database = f"kafka_big_messages_{name}"
    topic = "big-message-" + name.replace("_", "-")
    set_limit(admin, topic, LARGE if asynchronous else SMALL, create=True)
    uri = (f"kafka://127.0.0.1:9092/{topic}?protocol={protocol}&partition-num=1"
           f"&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=262144{options}")
    extra = ["--schema-registry", address] if protocol == "avro" else []
    case.call("cdc_cli_changefeed", "create", "-c", topic, f"--start-ts={case.timestamp()}",
              "--sink-uri", uri, *extra)
    args = ["cdc_consumer", "--addr", "127.0.0.1:0", "--upstream-uri", uri,
            "--consumer-id", topic, "--log-file", case.work / f"{topic}.log",
            "--downstream-uri", "mysql://root@127.0.0.1:3306/?enable-ddl-ts=false"]
    if protocol == "avro":
        args.extend(["--schema-registry-uri", address])
    if protocol == "simple":
        args.extend(["--upstream-tidb-dsn", "root@tcp(127.0.0.1:4000)/?"])
    consumer = case.spawn(args, {"output": (case.work / f"{topic}.stdout", "wb"), "stderr": subprocess.STDOUT})

    def wait_state(expected, error=None):
        def reached():
            if consumer.poll() is not None:
                raise AssertionError(f"{topic} consumer exited with status {consumer.returncode}")
            status = case.cdc_json("cdc_cli_changefeed", "query", "-c", topic, "-s")
            if status["state"] == "failed":
                raise AssertionError(f"{topic} became terminal: {status.get('error')}")
            if status["state"] != expected:
                return False
            if error is None:
                return status.get("error") is None
            return error in (status.get("error") or {}).get("message", "")

        case.wait_for(60, reached, interval=1)

    try:
        wait_state("normal")
        workload = case.work / f"{name}.sql"
        case.workload("kafka_big_messages.py", "--row-count=1", "--row-bytes=1048576",
                      f"--database-name={database}", f"--sql-file-path={workload}")
        if asynchronous:
            # Each new dispatcher fetches current topic metadata. Block only
            # the oversized record between successful encoding and delivery.
            point = "ticdc-rs/kafka/BeforeSendLargeRecord"
            case.call("enable_failpoint", "--name", point, "--expr", "pause")
            try:
                case.sql_file(workload)
                log = case.work / "cdc.log"
                case.wait_for(60, lambda: "inject BeforeSendLargeRecord pause" in
                              log.read_text(errors="replace"), interval=1)
                set_limit(admin, topic, SMALL)
            finally:
                case.call("disable_failpoint", "--name", point)
        else:
            case.sql_file(workload)
        error = "ErrKafkaSendMessage" if asynchronous else "ErrMessageTooLarge"
        wait_state("warning", error)
        print(f"{name} observed {error}", flush=True)
        set_limit(admin, topic, LARGE)
        wait_state("normal")
        case.sql(f"CREATE TABLE {database}.finish_mark(id INT PRIMARY KEY)")
        case.downstream_table(f"{database}.finish_mark", 30)
        diff = case.work / f"diff-{name}.toml"
        diff.write_text((case.directory / "conf/diff_config.toml").read_text()
                        .replace("kafka_big_messages.*", f"{database}.*").replace("/output", f"/output-{name}"))
        case.compare(diff)
        wait_state("normal")
        print(f"{name} recovered after increasing only max.message.bytes", flush=True)
    finally:
        consumer.terminate()
        consumer.wait(timeout=20)
    case.call("cdc_cli_changefeed", "remove", "-c", topic)


with Case(__file__) as case:
    if case.sink != "kafka":
        case.skip("requires Kafka")
    address = registry(case)
    case.call("start_tidb_cluster", "--workdir", case.work)
    case.server()
    admin = AdminClient({"bootstrap.servers": "127.0.0.1:9092"})
    for entry in PROTOCOLS:
        check_recovery(case, admin, address, *entry)

    # Keep the original positive case with 15 wide rows.
    start = case.timestamp()
    version = case.env["KAFKA_VERSION"]
    uri = f"kafka://127.0.0.1:9092/big-message-test-{uuid.uuid4().hex[:8]}?protocol=open-protocol&partition-num=1"
    case.call("cdc_cli_changefeed", "create", f"--start-ts={start}",
              f"--sink-uri={uri}&kafka-version={version}&max-message-bytes=12582912")
    case.start_consumer(f"{uri}&version={version}")
    data = case.work / "test.sql"
    case.workload("kafka_big_messages.py", "--row-count=15", f"--sql-file-path={data}")
    case.sql_file(data)
    case.downstream_table("kafka_big_messages.test")
    case.compare("conf/diff_config.toml")
    case.finish()
