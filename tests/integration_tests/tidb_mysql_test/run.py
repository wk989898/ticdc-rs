from cdc_api import Client
from harness import Case
from mysql_test import connection, run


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
        # TiDB's own mysql-test setup needs literal keys in duplicate errors.
        # This variable is global-only. Limit the change to this case's private
        # upstream and restore its prior value even on a golden file mismatch.
        with connection("test") as db, db.cursor() as cursor:
            cursor.execute("SELECT @@global.tidb_redact_log")
            previous = cursor.fetchone()[0]
            try:
                cursor.execute("SET GLOBAL tidb_redact_log=OFF")
                run(case.directory, case.work / "mysql-test-results")
            finally:
                cursor.execute("SET GLOBAL tidb_redact_log=%s", (previous,))
        case.sql("CREATE TABLE test.finish_mark (id INT PRIMARY KEY)")
        case.downstream_table("test.finish_mark", 300)
        case.compare("diff_config.toml")
        case.finish()
