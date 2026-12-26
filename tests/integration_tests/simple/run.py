import json
import time
from urllib.request import urlopen
import uuid

from harness import Case
from sql import cdc_tables, connect


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    start = case.timestamp()
    tables = ("test.simple1", "test.simple2")
    for table in tables:
        case.sql(f"CREATE TABLE {table} (id INT PRIMARY KEY,val INT)")
    case.server()
    topic = f"ticdc-simple-test-{uuid.uuid4().hex[:8]}"
    version = case.env["KAFKA_VERSION"]
    kafka = f"127.0.0.1:9092/{topic}?protocol=open-protocol&partition-num=4&max-message-bytes=10485760"
    canal = f"{topic}?protocol=canal-json&enable-tidb-extension=true"
    uri = {"mysql": "mysql+ssl://normal:123456@127.0.0.1:3306/",
           "kafka": f"kafka+ssl://{kafka}&kafka-client-id=cdc_test_simple&kafka-version={version}",
           "pulsar": f"pulsar://127.0.0.1:6650/{canal}", "storage": f"file://{case.work}/storage_test/{canal}"}[case.sink]
    if case.sink == "pulsar":
        case.call("run_pulsar_cluster", case.work, "normal")
    case.call("cdc_cli_changefeed", "create", f"--start-ts={start}", f"--sink-uri={uri}")
    case.start_consumer(uri, kafka_uri=f"kafka://{kafka}&version={version}")
    for _ in range(6):
        with urlopen("http://127.0.0.1:2379/pd/api/v1/config/region-label/rules", timeout=5) as response:
            if "meta" in json.dumps(json.load(response)):
                break
        time.sleep(1)
    else:
        raise AssertionError("no metadata label rule on the source PD")
    for table in tables:
        for row in (1, 2, 3):
            case.sql(f"INSERT INTO {table} VALUES ({row},{row})")
        case.sql(f"UPDATE {table} SET val=22 WHERE id=2")
        case.sql(f"DELETE FROM {table} WHERE id=3")
        case.downstream_table(table)
    with connect(case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"]) as downstream, downstream.cursor() as cursor:
        for _ in range(50):
            seen = []
            for table in tables:
                cursor.execute(f"SELECT id,val FROM {table} ORDER BY id")
                seen.append(cursor.fetchall())
            if seen == [((1, 1), (2, 22))] * 2:
                break
            time.sleep(2)
        else:
            raise AssertionError(f"unexpected replicated rows: {seen}")
        if case.sink == "mysql":
            metadata = cdc_tables(downstream)
            if metadata != {"ddl_ts_v1"}:
                raise AssertionError(f"unexpected downstream metadata tables: {metadata}")
    print("check data successfully", flush=True)
    case.compare("conf/diff_config.toml")
    case.finish()
