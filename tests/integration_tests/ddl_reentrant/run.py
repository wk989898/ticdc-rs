"""Verify DDL replay after rewinding each changefeed checkpoint."""

import json
import re
import time

from harness import Case


def progress(case, feed):
    def timestamps():
        result = case.cdc_json("cdc_cli_changefeed", "query", "-c", feed)
        return result.get("resolved_ts"), result.get("checkpoint_tso")

    before = timestamps()
    time.sleep(1)
    after = timestamps()
    if not before[0] or before == after:
        return False
    print(f"changefeed is working normally rts: {before[0]}->{after[0]} checkpoint: {before[1]}->{after[1]}",
          flush=True)
    return True


def matching_events(log, restored):
    pattern = re.compile(r"Execute DDL (succeeded|failed, but error can be ignored) commitTs=(\d+)")
    with log.open(errors="replace") as stream:
        return [(match[1] == "succeeded", int(match[2]), line.rstrip())
                for line in stream if restored in line and (match := pattern.search(line))]


def check_ddl(case, feed, ddl):
    log = case.work / "cdc.log"
    restored = ddl["restored"]
    print(f"test ddl {ddl['sql']}, is_reentrant: {ddl['reentrant']} restored_sql: {restored}", flush=True)
    case.sql(ddl["sql"])
    case.wait_for(10, lambda: progress(case, feed))
    case.wait_for(10, lambda: len(matching_events(log, restored)) == 1)
    (succeeded, timestamp, line), = matching_events(log, restored)
    if not succeeded:
        raise AssertionError(f"initial DDL at {timestamp} failed: {line}")
    print(line, flush=True)
    case.call("cdc_cli_changefeed", "pause", "-c", feed)
    case.call("cdc_cli_changefeed", "resume", "--no-confirm", "-c", feed,
              f"--overwrite-checkpoint-ts={timestamp - 1}")
    print(f"resume changefeed {feed} from {timestamp}", flush=True)
    case.wait_for(10, lambda: progress(case, feed))
    case.wait_for(50, lambda: len(matching_events(log, restored)) >= 2)
    first, second = matching_events(log, restored)
    if second[:2] != (ddl["reentrant"], timestamp):
        raise AssertionError(f"unexpected DDL replay result at {timestamp}: {second[2]}")
    print(second[2], flush=True)


def main():
    with Case(__file__) as case:
        if case.sink != "mysql":
            case.skip("requires the SQL sink")
        case.call("start_tidb_cluster", "--workdir", case.work, "--tidb-config",
                  case.directory / "conf/tidb_config.toml")
        case.server()
        feed = "ddl-reentrant"
        case.call("cdc_cli_changefeed", "create", "--sink-uri=mysql://root@127.0.0.1:3306/", "-c", feed)
        for ddl in json.loads((case.directory / "data/ddl.json").read_text()):
            check_ddl(case, feed, ddl)
        case.finish()


if __name__ == "__main__":
    main()
