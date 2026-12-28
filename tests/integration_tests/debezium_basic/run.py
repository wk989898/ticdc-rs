import subprocess
import time
import uuid

from harness import Case
from kafka_selection import compare


def check_mode(case, mode):
    database = f"debezium_{mode.replace('-', '_')}"
    topic = f"debezium-handling-{mode}"
    uri = (f"kafka://127.0.0.1:9092/{topic}?protocol=debezium&enable-tidb-extension=true"
           "&partition-num=1")
    config = case.work / f"{mode}.toml"
    decimal, unsigned = ("double", "long") if mode == "hex" else ("string", "string")
    settings = (f"[filter]\nrules = ['{database}.*']\n[sink.debezium]\n"
                f'decimal-handling-mode = "{decimal}"\nbigint-unsigned-handling-mode = "{unsigned}"\n')
    if mode != "default":
        settings += 'binary-handling-mode = "base64"\n'
    if mode not in ("default", "base64"):
        uri += f"&debezium-binary-handling-mode={mode}"
    if mode == "hex":
        # The URI takes precedence over both numeric TOML options.
        uri += "&debezium-decimal-handling-mode=string&debezium-bigint-unsigned-handling-mode=string"
    config.write_text(settings)
    case.call("cdc_cli_changefeed", "create", "-c", topic, "--sink-uri", uri, "--config", config)
    consumer = case.spawn(("cdc_consumer", "--addr", "127.0.0.1:0", "--upstream-uri", uri,
                           "--downstream-uri", "mysql://root@127.0.0.1:3306/?enable-ddl-ts=false",
                           "--consumer-id", topic, "--log-file", case.work / f"{topic}.log", "--config", config),
                          {"output": (case.work / f"{topic}.stdout", "wb"), "stderr": subprocess.STDOUT})
    try:
        workload = case.work / f"{mode}.sql"
        workload.write_text((case.directory / "data/handling_modes.sql").read_text()
                            .replace("debezium_modes", database))
        case.sql_file(workload)
        dump = case.work / f"{mode}.jsonl"
        case.pipeline([(("kafka_dump", "--topic", topic, "--timeout", "90s",
                         "--until-table", "handling_modes", "--until-count", "6"), {"output": (dump, "wb")})])
        case.call("python3", "-B", case.directory / "check_handling_modes.py", dump, mode)
        case.downstream_table(f"{database}.handling_modes", 200)
        diff = case.work / f"diff-{mode}.toml"
        diff.write_text((case.directory / "conf/diff_config.toml").read_text()
                        .replace("test.?*", f"{database}.*").replace("/output", f"/output-{mode}"))
        case.compare(diff)
        if consumer.poll() is not None:
            raise AssertionError(f"{topic} consumer exited with status {consumer.returncode}")
    finally:
        consumer.terminate()
        consumer.wait(timeout=20)
    case.call("cdc_cli_changefeed", "remove", "-c", topic)


case = Case(__file__)
if case.sink == "kafka":
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.server()
        for mode in ("default", "base64", "bytes", "base64-url-safe", "hex"):
            check_mode(case, mode)

        topic = f"ticdc-debezium-basic-{uuid.uuid4().hex[:8]}"
        uri = f"kafka://127.0.0.1:9092/{topic}?protocol=debezium&enable-tidb-extension=true"
        config = case.directory / "conf/changefeed.toml"
        case.call("cdc_cli_changefeed", "create", f"--sink-uri={uri}", f"--config={config}")
        time.sleep(5)
        case.start_consumer(uri, config=config)
        for index, name in enumerate(("data.sql", "data_gbk.sql", "test.sql"), 1):
            case.sql_file(f"data/{name}")
            if index == 3:
                time.sleep(10)
            table = f"test.finish_mark{index}"
            case.sql(f"CREATE TABLE {table} (a INT PRIMARY KEY)")
            if index < 3:
                case.downstream_table(table, 200)
                case.compare("conf/diff_config.toml")
            else:
                case.downstream_table(table)
                compare(case, config, "test")
        case.finish()
