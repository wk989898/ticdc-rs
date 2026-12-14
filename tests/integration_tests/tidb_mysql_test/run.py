from cdc_api import Client
from harness import Case
from mysql_test import run


case = Case(__file__)
if case.sink == "mysql":
    with case:
        case.call("stop_tidb_cluster")
        case.call("start_tidb_cluster", "--workdir", case.work)
        start = int(case.timestamp())
        case.server()
        Client().request("POST", "/changefeeds", keyspace=case.env["KEYSPACE_NAME"],
                         body={"replica_config": {"force_replicate": True}, "changefeed_id": "tidb-mysql-test",
                               "sink_uri": "mysql://normal:123456@127.0.0.1:3306/", "start_ts": start})
        run(case.directory, case.work / "mysql-test-results")
        case.sql("CREATE TABLE test.finish_mark (id INT PRIMARY KEY)")
        case.downstream_table("test.finish_mark", 300)
        case.compare("diff_config.toml")
        case.finish()
