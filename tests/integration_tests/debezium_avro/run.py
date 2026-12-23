"""Check Debezium Avro producer compatibility against TiCDC's standalone consumer."""

from contextlib import contextmanager
import subprocess
from threading import Thread

from harness import Case
from schema_registry import Registry


REGISTRY = "http://127.0.0.1:8088"


@contextmanager
def replication(case, topic, options, config=None, start=None):
    uri = (f"kafka://127.0.0.1:9092/{topic}?protocol=debezium-avro&enable-tidb-extension=true"
           f"&avro-enable-watermark=true&partition-num=1{options}")
    args = ["--config", config] if config else []
    ts = [f"--start-ts={start}"] if start else []
    case.call("cdc_cli_changefeed", "create", "-c", topic, "--sink-uri", uri, "--schema-registry",
              REGISTRY, *ts, *args)
    # The repository's decode-avro command handles plain Avro, not Debezium envelopes.
    consumer = case.spawn(("cdc_consumer", "--addr", "127.0.0.1:0", "--upstream-uri", uri,
                           "--downstream-uri", "mysql://root@127.0.0.1:3306/?enable-ddl-ts=false",
                           "--consumer-id", topic, "--log-file", case.work / f"{topic}.log",
                           "--schema-registry-uri", REGISTRY, *args),
                          {"output": (case.work / f"{topic}.stdout", "wb"), "stderr": subprocess.STDOUT})
    try:
        yield
        if consumer.poll() is not None:
            raise AssertionError(f"{topic}: consumer exited early with status {consumer.returncode}")
    finally:
        consumer.terminate()
        consumer.wait(timeout=20)
    case.call("cdc_cli_changefeed", "remove", "-c", topic)


def check_mode(case, mode):
    database = f"debezium_avro_{mode}"
    topic = f"debezium-avro-{mode}"
    config = case.work / f"{mode}.toml"
    settings = f"[filter]\nrules = ['{database}.*']\n"
    if mode != "default":
        unsigned = "long" if mode == "string" else "string"
        settings += ('[sink.kafka-config.codec-config]\navro-decimal-handling-mode = "precise"\n'
                     f'avro-bigint-unsigned-handling-mode = "{unsigned}"\n')
    config.write_text(settings)
    options = "&avro-decimal-handling-mode=string&avro-bigint-unsigned-handling-mode=string" if mode == "string" else ""
    sql = (case.directory / "data/handling_modes.sql").read_text().replace("debezium_avro_modes", database)
    if mode == "default":
        sql = sql.replace("18446744073709551615", "9223372036854775807").replace("9223372036854775808", "9007199254740993")
    workload = case.work / f"{mode}.sql"
    workload.write_text(sql)
    with replication(case, topic, options, config):
        case.sql_file(workload)
        dump = case.work / f"{mode}.jsonl"
        case.pipeline([(("kafka_dump", "--topic", topic, "--schema-registry-uri", REGISTRY,
                         "--timeout", "90s", "--until-table", "handling_modes", "--until-count", "6"),
                        {"output": (dump, "wb")})])
        case.call("python3", "-B", case.directory / "check_handling_modes.py", dump, mode)
        case.downstream_table(f"{database}.handling_modes", 200)
        diff = case.work / f"diff-{mode}.toml"
        diff.write_text((case.directory / "conf/diff_config.toml").read_text()
                        .replace("test.?*", f"{database}.*").replace("/output", f"/output-{mode}"))
        case.compare(diff)


with Case(__file__) as case, Registry() as registry:
    thread = Thread(target=registry.serve_forever, daemon=True)
    thread.start()
    try:
        case.call("start_tidb_cluster", "--workdir", case.work)
        for side in ("UP", "DOWN"):
            case.sql_file("data/prepare.sql", side)
        start = case.timestamp()
        case.server()
        topic = "debezium-avro"
        options = ("&max-message-bytes=10485760&avro-decimal-handling-mode=precise"
                   "&avro-bigint-unsigned-handling-mode=string")
        with replication(case, topic, options, start=start):
            for file in ("workload", "ddl", "post_ddl_workload"):
                case.sql_file(f"data/{file}.sql")
            case.compare("conf/diff_config.toml", 120)
            with registry.lock:
                for suffix, record in [("key", "tp_accountKey"), ("value", "tp_accountEnvelope")]:
                    ids = registry.subjects.get(f"{topic}-{suffix}", [])
                    if not any(record in registry.by_id[i] for i in ids):
                        raise AssertionError(f"missing {record} in {topic}-{suffix}")
        for mode in ("default", "precise", "string"):
            check_mode(case, mode)
        case.finish()
    finally:
        registry.shutdown()
        thread.join()
