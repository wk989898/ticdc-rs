"""Verify DDL replay after rewinding each changefeed checkpoint."""

import json
import re

from harness import Case
from sql import connect, endpoint, rows


def checkpoint(case, feed):
    info = case.cdc_json("cdc_cli_changefeed", "query", "-c", feed)
    return int(info.get("checkpoint_tso") or 0)


def wait_past(case, feed, target):
    current = 0

    def advanced():
        nonlocal current
        current = checkpoint(case, feed)
        return current > target

    case.wait_for(150, advanced, interval=2)
    print(f"Verified checkpoint {current} past {target}", flush=True)
    return current


def check_sentinel(t3, t4):
    with connect(*endpoint("DOWN"), database="ddl_reentrant") as db:
        actual = tuple(rows(db, f"SELECT COUNT(*) FROM {table} WHERE a=1 AND b=100")[0][0]
                       for table in ("t3", "t4"))
    if actual != (t3, t4):
        raise AssertionError(f"expected sentinel counts {(t3, t4)}, got {actual}")
    print(f"Verified sentinel counts t3={t3} t4={t4}", flush=True)


def matching_events(log, restored):
    pattern = re.compile(r"Execute DDL (succeeded|failed, but error can be ignored) commitTs=(\d+)")
    with log.open(errors="replace") as stream:
        return [(match[1] == "succeeded", int(match[2]), line.rstrip())
                for line in stream if restored in line and (match := pattern.search(line))]


def check_ddl(case, feed, ddl, *, exchange=False):
    log = case.work / "cdc.log"
    restored = ddl["restored"]
    print(f"test ddl {ddl['sql']}, is_reentrant: {ddl['reentrant']} restored_sql: {restored}", flush=True)
    start = checkpoint(case, feed)
    assert start > 0
    case.sql(ddl["sql"])
    target = int(case.timestamp())
    initial = wait_past(case, feed, target)
    if exchange:
        check_sentinel(0, 1)
    case.wait_for(10, lambda: len(matching_events(log, restored)) == 1)
    (succeeded, timestamp, line), = matching_events(log, restored)
    if not succeeded:
        raise AssertionError(f"initial DDL at {timestamp} failed: {line}")
    print(line, flush=True)
    case.call("cdc_cli_changefeed", "pause", "-c", feed)
    case.call("cdc_cli_changefeed", "resume", "--no-confirm", "-c", feed,
              f"--overwrite-checkpoint-ts={start}")
    print(f"resume changefeed {feed} from {start}", flush=True)
    replayed = wait_past(case, feed, target)
    case.wait_for(50, lambda: len(matching_events(log, restored)) >= 2)
    first, second = matching_events(log, restored)
    if second[:2] != (ddl["reentrant"], timestamp):
        raise AssertionError(f"unexpected DDL replay result at {timestamp}: {second[2]}")
    print(second[2], flush=True)
    print(f"Verified DDL replay from={start} commit={timestamp} target={target} "
          f"initial={initial} replayed={replayed}", flush=True)


def main():
    with Case(__file__) as case:
        if case.sink != "mysql":
            case.skip("requires the SQL sink")
        case.call("start_tidb_cluster", "--workdir", case.work, "--tidb-config",
                  case.directory / "conf/tidb_config.toml")
        case.server()
        feed = "ddl-reentrant"
        case.call("cdc_cli_changefeed", "create", "--sink-uri=mysql://root@127.0.0.1:3306/", "-c", feed)
        case.wait_for(30, lambda: checkpoint(case, feed) > 0, interval=1)
        *creates, exchange = json.loads((case.directory / "data/ddl.json").read_text())
        for ddl in creates:
            check_ddl(case, feed, ddl)
        with connect(*endpoint("DOWN"), database="ddl_reentrant") as db:
            ddl = rows(db, "SHOW CREATE TABLE t3")[0][1]
            assert "PARTITION `p0` VALUES LESS THAN (1000)" in ddl, ddl
            assert "PARTITION `p1` VALUES LESS THAN (2000)" in ddl, ddl
            assert "PRIMARY KEY (`a`)" in rows(db, "SHOW CREATE TABLE t4")[0][1]
        case.sql("INSERT INTO ddl_reentrant.t3 VALUES (1,100)")
        wait_past(case, feed, int(case.timestamp()))
        check_sentinel(1, 0)
        check_ddl(case, feed, exchange, exchange=True)
        check_sentinel(1, 0)
        case.finish()


if __name__ == "__main__":
    main()
