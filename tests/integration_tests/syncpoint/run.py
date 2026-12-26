"""Compare source and target at recorded syncpoint snapshots."""

import json
import time
from urllib.request import urlopen

from harness import Case
from sql import cdc_tables, connect, endpoint, rows


def workload(case):
    case.ycsb("load", case.directory / "conf/workload", "testSync")
    time.sleep(2)
    for table in ("simple1", "simple2"):
        case.sql(f"DROP TABLE IF EXISTS testSync.{table}")
        time.sleep(2)
    for table in ("simple1", "simple2"):
        case.sql(f"CREATE TABLE testSync.{table}(id INT PRIMARY KEY, val INT)")
        time.sleep(2)
        for row in range(1, 7):
            case.sql(f"INSERT INTO testSync.{table}(id, val) VALUES ({row}, {row})")
            time.sleep(2)
    for table in ("simple1", "simple2"):
        case.sql(f"CREATE INDEX {table}_val ON testSync.{table}(val)")
        time.sleep(2)
    for row in (1, 2):
        for table in ("simple1", "simple2"):
            case.sql(f"DELETE FROM testSync.{table} WHERE id={row}")
            time.sleep(2)
    for table in ("simple1", "simple2"):
        case.sql(f"DROP INDEX {table}_val ON testSync.{table}")
        time.sleep(2)
    time.sleep(2)


def ddl_history(case):
    address = f"{case.env['UP_TIDB_HOST']}:{case.env['UP_TIDB_STATUS']}"
    with urlopen(f"http://{address}/ddl/history", timeout=20) as response:
        history = json.load(response)
    boundaries = []
    creates = []
    for job in history:
        begin = job.get("real_start_ts")
        # TiDB 8.5 returns HistoryInfo under "binlog". During an online
        # index change intermediate schema versions can precede FinishedTS.
        finish = (job.get("binlog") or job.get("binlog_info") or {}).get("FinishedTS")
        if begin and finish:
            boundaries.append((int(begin), int(finish)))
        if begin and "create table testsync." in job.get("query", "").casefold():
            creates.append(int(begin))
    if not creates:
        raise AssertionError("upstream DDL history contains no syncpoint fixture tables")
    return min(creates), boundaries


def check_snapshots(case):
    with connect(*endpoint("DOWN")) as downstream:
        metadata = cdc_tables(downstream)
        if metadata != {"ddl_ts_v1", "syncpoint_v1"}:
            raise AssertionError(f"unexpected downstream metadata tables: {metadata}")
        syncpoints = rows(downstream, "SELECT primary_ts, secondary_ts FROM tidb_cdc.syncpoint_v1 ORDER BY primary_ts")
    first_ddl, boundaries = ddl_history(case)
    first = (case.directory / "conf/diff_config_part1.toml").read_text()
    second = (case.directory / "conf/diff_config_part2.toml").read_text()
    snapshots = case.work / "syncpoint-diff.toml"
    compared = 0
    for primary, secondary in syncpoints:
        primary, secondary = int(primary), int(secondary)
        if primary < first_ddl:
            print(f"skip invalid syncpoint primary_ts: {primary}, first_ddl_ts: {first_ddl}", flush=True)
            continue
        if any(start < primary < finish for start, finish in boundaries):
            print(f"syncpoint {primary} {secondary} is recorded in a DDL event", flush=True)
            continue
        print(f"check syncpoint primary_ts: {primary}, secondary_ts: {secondary}", flush=True)
        snapshots.write_text(f'{first.rstrip()}\nsnapshot = "{primary}"\n{second.rstrip()}\nsnapshot = "{secondary}"\n')
        case.compare(snapshots)
        compared += 1
    if not compared:
        raise AssertionError("no valid syncpoint snapshot was compared")


def main():
    with Case(__file__) as case:
        if case.sink != "mysql":
            case.skip("requires downstream syncpoint support")
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.sql("SET GLOBAL tidb_enable_external_ts_read = on", "DOWN")
        for side in ("UP", "DOWN"):
            case.sql("CREATE DATABASE testSync", side)
        case.env["TICDC_RS_FAILPOINTS"] = "ticdc-rs/collector/InjectDeadlock=10%return(true)"
        start = case.timestamp()
        case.server()
        case.call("cdc_cli_changefeed", "create", f"--start-ts={start}",
                  "--sink-uri=mysql://root@127.0.0.1:3306/?max-txn-row=1",
                  f"--config={case.directory / 'conf/changefeed.toml'}")
        for _ in range(3):
            workload(case)
        for table in ("usertable", "simple1", "simple2"):
            case.downstream_table(f"testSync.{table}")
        case.sql("SET GLOBAL tidb_enable_external_ts_read = off", "DOWN")
        time.sleep(90)
        check_snapshots(case)
        case.compare("conf/diff_config_final.toml")
        case.finish()


if __name__ == "__main__":
    main()
