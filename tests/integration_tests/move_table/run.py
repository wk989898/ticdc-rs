import time
import uuid

from harness import Case


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    start = case.timestamp()
    case.sql("CREATE DATABASE move_table")
    case.ycsb("load", "conf/workload", "move_table")
    case.server("--loglevel", "debug", "--logsuffix", "1", "--addr", "127.0.0.1:8300")
    topic = f"ticdc-move-table-test-{uuid.uuid4().hex[:8]}"
    canal = f"{topic}?protocol=canal-json&enable-tidb-extension=true"
    uri = {"mysql": "mysql://normal:123456@127.0.0.1:3306/?max-txn-row=1",
           "kafka": f"kafka://127.0.0.1:9092/{topic}?protocol=open-protocol",
           "pulsar": f"pulsar://127.0.0.1:6650/{canal}",
           "storage": f"file://{case.work}/storage_test/{canal}"}[case.sink]
    if case.sink == "pulsar":
        case.call("run_pulsar_cluster", case.work, "normal")
    case.call("cdc_cli_changefeed", "create", f"--start-ts={start}", f"--sink-uri={uri}")
    case.start_consumer(uri)
    for index in (2, 3):
        case.server("--loglevel", "debug", "--logsuffix", index, "--addr", f"127.0.0.1:{8299 + index}")
    time.sleep(15)
    case.sql("CREATE TABLE move_table.check1 (id INT PRIMARY KEY)")
    case.downstream_table("move_table.usertable")
    case.workload("move_table.py", log="tester.log")
    case.downstream_table("move_table.check1", 300)
    case.compare("conf/diff_config.toml")
    case.sql("TRUNCATE TABLE move_table.usertable")
    case.workload("move_table.py", log="tester.log")
    case.compare("conf/diff_config.toml")
    case.sql("CREATE TABLE move_table.check2 (id INT PRIMARY KEY)")
    case.downstream_table("move_table.check2", 300)
    case.compare("conf/diff_config.toml")
    case.finish()
