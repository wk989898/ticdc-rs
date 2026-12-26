import time

from harness import Case
from sql import connect, rows


case = Case(__file__)
if case.sink == "mysql":
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.server()
        case.workload("ddl_wait.py")
        case.call("cdc_cli_changefeed", "create", "-c=ddl-wait",
                  "--sink-uri=mysql://root@127.0.0.1:3306/?read-timeout=300ms")
        for statement in ("UPDATE test.t SET col=11 WHERE id=1", "ALTER TABLE test.t MODIFY COLUMN col DECIMAL(30,10)",
                          "UPDATE test.t SET col=22 WHERE id=2", "ALTER TABLE test.t ADD INDEX idx_col (col)"):
            case.sql(statement)
        with connect(case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"]) as db:
            for _ in range(120):
                jobs = rows(db, "SELECT JOB_ID FROM information_schema.ddl_jobs WHERE DB_NAME='test' AND TABLE_NAME='t' "
                               "AND JOB_TYPE LIKE 'add index%' AND STATE IN ('running','queueing') LIMIT 1")
                if jobs:
                    print(f"observed downstream add-index JOB_ID: {jobs[0][0]}", flush=True)
                    break
                time.sleep(0.5)
            else:
                raise AssertionError("did not observe a running or queueing downstream add-index job")
        for statement in ("UPDATE test.t SET col=33 WHERE id=3", "CREATE TABLE test.t_like LIKE test.t",
                          "UPDATE test.t SET col=44 WHERE id=4", "CREATE TABLE test.finish_mark (a INT PRIMARY KEY)"):
            case.sql(statement)
        case.downstream_table("test.finish_mark", 300)
        case.downstream_table("test.t_like", 300)
        with connect(case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"]) as db:
            if not rows(db, "SHOW INDEX FROM test.t_like WHERE Key_name='idx_col'"):
                raise AssertionError("CREATE TABLE LIKE lost index idx_col")
        case.compare("conf/diff_config.toml", 300)
        # The 300ms socket timeout can expire while TiDB is still applying
        # the ALTER. Repeating a successful MODIFY yields the same rows.
        with connect(case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"]) as db:
            jobs = rows(db, "SELECT JOB_ID, STATE FROM information_schema.ddl_jobs "
                           "WHERE DB_NAME='test' AND TABLE_NAME='t' AND JOB_TYPE='modify column'")
            if len(jobs) != 1 or jobs[0][1] != "synced":
                raise AssertionError(f"expected one synced downstream MODIFY COLUMN job, got {jobs!r}")
            print(f"verified a single synced downstream MODIFY COLUMN job: {jobs[0][0]}", flush=True)
        for _ in range(10):
            if case.call("check_logs_contains", case.work, "DDL replicate success", check=False) == 0:
                break
            time.sleep(1)
        else:
            raise AssertionError("missing successful DDL replication witness")

        for value, identifier in ((55, 5), (66, 6), (77, 7)):
            case.sql(f"UPDATE test.t SET col={value} WHERE id={identifier}")
            if identifier != 7:
                case.sql("ALTER TABLE test.t ADD INDEX (col)")
        time.sleep(10)
        case.call("cleanup_process", case.binary)
        case.server()
        case.compare("conf/diff_config.toml", 300)

        case.sql("CREATE TABLE test.t_anon_idx (id INT PRIMARY KEY,a INT,b INT,c INT)")
        case.sql("INSERT INTO test.t_anon_idx VALUES (1,10,20,30),(2,11,21,31),(3,12,22,32)")
        for operation in ("ADD INDEX (a)", "ADD INDEX idx_b (b), ADD INDEX (a)", "ADD INDEX (a), ADD UNIQUE (b,c)",
                          "ADD INDEX (a), ADD COLUMN d INT", "ADD COLUMN e INT, ADD INDEX (a)",
                          "DROP COLUMN d, DROP COLUMN e", "ADD INDEX a_7(a)", *("ADD INDEX (a)",) * 3):
            case.sql(f"ALTER TABLE test.t_anon_idx {operation}")
        case.sql("CREATE TABLE test.t_anon_idx_like LIKE test.t_anon_idx")
        case.sql("INSERT INTO test.t_anon_idx VALUES (4,13,23,33)")
        with (connect(case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"]) as up,
              connect(case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"]) as down):
            # CREATE TABLE LIKE follows every ALTER. Wait for it before reading
            # the original table, which may exist while indexes are still queued.
            for table in ("t_anon_idx_like", "t_anon_idx"):
                case.downstream_table(f"test.{table}", 300)
                query = """SELECT INDEX_NAME, NON_UNIQUE, INDEX_TYPE, SEQ_IN_INDEX, COLUMN_NAME,
                                  COLLATION, SUB_PART, NULLABLE FROM information_schema.statistics
                           WHERE TABLE_SCHEMA='test' AND TABLE_NAME=%s ORDER BY INDEX_NAME, SEQ_IN_INDEX"""
                source, target = rows(up, query, (table,)), rows(down, query, (table,))
                if not source or source != target:
                    raise AssertionError(f"index metadata mismatch for test.{table}: {source!r} versus {target!r}")
        case.compare("conf/diff_config.toml", 300)
        case.finish()
