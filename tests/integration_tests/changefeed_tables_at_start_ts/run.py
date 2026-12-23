"""Check physical dispatcher IDs at DDL commit timestamps and after restart."""

import time

from harness import Case
from sql import connect, endpoint, rows


def physical_ids(db, *, force=False, eligible=False, filtered=False):
    names = ["pt_0000"] if filtered else [name for name, in rows(db, """
        SELECT table_name FROM information_schema.tables
        WHERE table_schema='changefeed_tables_at_start_ts' AND table_name REGEXP '^pt_[0-9]+$'""")]
    if force or eligible:
        names.append("eligibility_partition_table")
    if force:
        names.append("no_pk_partition_table")
    ids = [0]  # DDL trigger
    ids.extend(row[0] for row in rows(db, """
        SELECT tidb_partition_id FROM information_schema.partitions
        WHERE table_schema='changefeed_tables_at_start_ts' AND table_name IN %s
        AND tidb_partition_id IS NOT NULL""", (names,)))
    if not filtered:
        ids.extend(row[0] for row in rows(db, """
            SELECT tidb_table_id FROM information_schema.tables
            WHERE table_schema='changefeed_tables_at_start_ts' AND table_name='exchange_0004'"""))
    if len(ids) <= 1:
        raise AssertionError("TiDB did not report any physical tables")
    return sorted(ids)


def validate(case, name, ts, expected, config=None):
    feed = name.replace("_", "-")
    options = ["--config", case.directory / "conf" / config] if config else []
    case.call("cdc_cli_changefeed", "create", "-c", feed, f"--start-ts={ts}", "--sink-uri=blackhole://",
              "--no-confirm", *options)
    case.call("query_dispatcher_count", "127.0.0.1:8300", feed, len(expected), 300, "eq")
    url = f"http://127.0.0.1:8300/api/v2/changefeeds/{feed}/tables?keyspace={case.env['KEYSPACE_NAME']}"

    def matches():
        result = case.cdc_json("curl", "-fsS", url)
        actual = sorted(int(t) for item in result["items"] for t in item["table_ids"])
        if actual != expected:
            print(f"{name}: expected {len(expected)} IDs, got {len(actual)}, "
                  f"difference {set(expected) ^ set(actual)}", flush=True)
        return actual == expected

    case.wait_for(120, matches, interval=2)
    case.call("cdc_cli_changefeed", "remove", "-c", feed)
    print(f"validated {name} at {ts}, {len(expected)} dispatchers", flush=True)


def ddl_ts(case, table, marker):
    def latest():
        history = case.cdc_json("curl", "-fsS", f"http://127.0.0.1:{case.env['UP_TIDB_STATUS']}/ddl/history")
        return max((entry["binlog"]["FinishedTS"] for entry in history
                    if table in entry["query"].lower() and marker in entry["query"].lower()), default=0)

    for _ in range(30):
        ts = latest()
        if ts:
            return ts
        time.sleep(1)
    raise AssertionError(f"missing DDL history for {table} {marker}")


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    case.sql("SET GLOBAL tidb_enable_exchange_partition = ON")
    case.server()
    case.sql_file("data/prepare.sql")
    ts = int(case.timestamp())
    with connect(*endpoint("UP")) as db:
        validate(case, "baseline", ts, physical_ids(db))
        validate(case, "force_replicate_baseline", ts, physical_ids(db, force=True), "force_replicate.toml")
        eligible = False
        for name, table in [("add_partition", "pt_0000"), ("drop_partition", "pt_0001"),
                            ("truncate_partition", "pt_0002"), ("reorganize_partition", "pt_0003"),
                            ("add_primary_key", "eligibility_partition_table"), ("exchange_partition", "pt_0004")]:
            if name == "add_primary_key":
                case.sql("SET GLOBAL tidb_enable_dist_task = OFF")
                case.sql("SET GLOBAL tidb_ddl_enable_fast_reorg = OFF")
                eligible = True
            case.sql_file(f"data/{name}.sql")
            new_ts = ddl_ts(case, table, name.replace("_", " "))
            if new_ts <= ts:
                raise AssertionError(f"non-increasing DDL TSO {new_ts} after {ts}")
            ts = new_ts
            expected = physical_ids(db, eligible=eligible)
            validate(case, name, ts, expected)
            if name == "add_partition":
                validate(case, "filtered_partition", ts, physical_ids(db, filtered=True), "filter.toml")
    case.call("cleanup_process", case.binary)
    case.server()
    validate(case, "restart_final", ts, expected)
    case.finish()
