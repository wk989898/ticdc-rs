"""Shared two-capture setup and downstream SQL checks for DDL failover cases."""

import shutil
import time


def prepare(case, scenario):
    if case.work.exists():
        shutil.rmtree(case.work)
    case.work.mkdir(parents=True)
    case.call("start_tidb_cluster", "--workdir", case.work)
    start = case.timestamp()
    case.server("--logsuffix", "0", "--addr", "127.0.0.1:8300")
    case.open_replication(f"ticdc-failover-ddl-test-two-node-{scenario}", "mysql://normal:123456@127.0.0.1:3306/",
                          timestamp=start, retry=True, feed_id="test")
    for statement in ("DROP DATABASE IF EXISTS fail_over_ddl_test", "DROP DATABASE IF EXISTS fail_over_ddl_test2",
                      "CREATE DATABASE fail_over_ddl_test",
                      "CREATE TABLE fail_over_ddl_test.test1 (id INT PRIMARY KEY,val INT)",
                      "CREATE TABLE fail_over_ddl_test.test2 (id INT PRIMARY KEY,val INT)"):
        case.sql(statement)
    case.downstream_table("fail_over_ddl_test.test2")


def wait_sql(case, statement, *, contains=(), excludes=(), attempts=30):
    log = case.work / f"sql_res.{case.name}.log"
    for trial in range(1, attempts + 1):
        case.sql(statement, "DOWN")
        output = log.read_text(errors="replace")
        if all(value in output for value in contains) and not any(value in output for value in excludes):
            return
        if trial < attempts:
            time.sleep(2 * trial)
    raise AssertionError(f"SQL result for {statement!r} did not contain {contains!r} or exclude {excludes!r}:\n{output}")
