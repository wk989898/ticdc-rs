"""Split large transactions and reset the dispatcher during batch delivery."""

from harness import Case
from sql import connect, endpoint, rows


def insert_batch(db, table, values):
    db.begin()
    with db.cursor() as cursor:
        cursor.executemany(f"INSERT INTO {table} VALUES (%s, %s, %s)", values)
    db.commit()


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    for side in ("UP", "DOWN"):
        case.sql("CREATE DATABASE large_txn_split", side)
    case.server("--config", case.directory / "conf/server.toml", "--failpoint",
                "ticdc-rs/eventcollector/InjectResetDispatcherAfterBatchDataEvents=3*return(true)")
    case.call("cdc_cli_changefeed", "create", "--sink-uri=mysql://root@127.0.0.1:3306/?transaction-atomicity=none")
    with connect(*endpoint("UP"), database=case.name) as db:
        rows(db, "CREATE TABLE large_txn_table (id INT AUTO_INCREMENT PRIMARY KEY, batch_id INT, data LONGTEXT)")
        rows(db, "CREATE TABLE large_txn_uk_update_table (id INT PRIMARY KEY, uk INT NOT NULL UNIQUE, data LONGTEXT)")
        insert_batch(db, "large_txn_table", [(None, 0, "a" * 1024)] * 2048)
        rows(db, "UPDATE large_txn_table SET data=REPEAT('b',1024) WHERE batch_id=0")
        rows(db, "DELETE FROM large_txn_table WHERE batch_id=0")
        rows(db, "TRUNCATE TABLE large_txn_table")
        insert_batch(db, "large_txn_table", [(None, 1, "c" * 1024)] * 2048)
        insert_batch(db, "large_txn_uk_update_table", [(i, i, "u" * 1024) for i in range(1, 2049)])
        rows(db, "UPDATE large_txn_uk_update_table SET uk=uk+1000000, data=REPEAT('v',1024)")
    case.compare("conf/diff_config.toml", 200, 3)
    case.call("check_logs_contains", case.work, "inject InjectResetDispatcherAfterBatchDataEvents")
    case.finish()
