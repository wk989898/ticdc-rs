import time
import uuid

from harness import Case
from kafka_selection import compare


case = Case(__file__)
if case.sink == "kafka":
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.server()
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
