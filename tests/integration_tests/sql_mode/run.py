"""Replicate SQL affected by NO_BACKSLASH_ESCAPES and ANSI_QUOTES."""

import time

from ddl_failover import wait_sql
from harness import Case


def main():
    with Case(__file__) as case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        for side in ("UP", "DOWN"):
            case.sql("SET GLOBAL sql_mode='NO_BACKSLASH_ESCAPES'", side)
        timestamp = case.timestamp()
        case.server()
        case.call("cdc_cli_changefeed", "create", f"--start-ts={timestamp}",
                  "--sink-uri=mysql://root@127.0.0.1:3306/?max-txn-row=1", "--changefeed-id=test-1")
        case.sql("use test; create table t1(id bigint primary key, a text, b text as ((regexp_replace(a, '^[1-9]\\d{9,29}$', 'aaaaa'))), c text); insert into t1 (id, a, c) values(1,123456, 'ab\\\\\\\\c'); insert into t1 (id, a, c) values(2,1234567890123, 'ab\\\\c');")
        if case.sink == "mysql":
            case.downstream_table("test.t1")
            time.sleep(10)
            wait_sql(case, "SELECT * FROM test.t1",
                     contains=('b: 123456', 'b: aaaaa', 'c: ab\\\\\\\\c', 'c: ab\\\\c'), attempts=1)

        for side in ("UP", "DOWN"):
            case.sql("SET GLOBAL sql_mode='ANSI_QUOTES'", side)
        case.sql("use test; create table t2(id bigint primary key, a date); insert into t2 values(1, '2023-02-08');")
        if case.sink == "mysql":
            case.downstream_table("test.t2")
            time.sleep(10)
            wait_sql(case, "SELECT * FROM test.t2", contains=("a: 2023-02-08",), attempts=1)
        case.finish()


if __name__ == "__main__":
    main()
