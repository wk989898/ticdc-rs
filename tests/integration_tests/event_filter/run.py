from concurrent.futures import ThreadPoolExecutor
import re
import random
import time

from harness import Case


def check_sql_filters(case):
    def query(sql, side="DOWN"):
        return case.call("mysql", "-uroot", "-NB", "-h", case.env[f"{side}_TIDB_HOST"],
                         "-P", case.env[f"{side}_TIDB_PORT"], "-e", sql, capture=True)

    def verify(sql, expected):
        actual = query(sql)
        if actual != expected:
            raise AssertionError(f"{sql} returned {actual!r}, expected {expected!r}")

    def barrier(marker):
        target = int(case.timestamp())
        feed = {}

        def passed():
            nonlocal feed
            feed = case.cdc_json("cdc_cli_changefeed", "query", "-c", "event-filter")
            if feed.get("state") == "failed":
                raise RuntimeError(f"event-filter failed at barrier {marker}: {feed.get('error')}")
            return int(feed.get("checkpoint_tso") or 0) > target

        # Up to 23 serial DDLs, each with its own MySQL schema check.
        try:
            case.wait_for(240, passed, interval=1)
        except AssertionError as exc:
            raise AssertionError(f"barrier {marker} needs checkpoint > {target}, "
                                 f"got {feed.get('checkpoint_tso')} ({feed.get('state')})") from exc
        case.sql(f"INSERT INTO event_filter.sql_query_barrier VALUES ({marker})")
        case.wait_for(90, lambda: query("SELECT COUNT(*) FROM event_filter.sql_query_barrier "
                                       f"WHERE id = {marker}") == "1", interval=1)
        if case.sink == "storage":
            # The file listing precedes reading metadata. Wait for another scan
            # after observing a checkpoint past the DDL, including other tables.
            log = case.work / "cdc_storage_consumer.log"

            def scanned():
                scans = re.findall(r"storage scan done checkpoint=(\d+)", log.read_text(errors="replace"))
                return len(scans) >= 2 and int(scans[-2]) > target

            case.wait_for(90, scanned, interval=1)
        print(f"ignore-sql barrier {marker} passed {target}", flush=True)

    case.sql_file("data/test_ignore_sql.sql")
    case.wait_for(90, lambda: query("SELECT COUNT(*) FROM information_schema.statistics "
                                   "WHERE table_schema='event_filter' AND index_name='ignore_sql_done'") == "4",
                  interval=1)
    verify("SELECT GROUP_CONCAT(table_name ORDER BY table_name) FROM information_schema.columns "
           "WHERE table_schema='event_filter' AND table_name LIKE 't_ignore_sql_%' AND column_name='c'",
           "t_ignore_sql_keyword,t_ignore_sql_quoted,t_ignore_sql_whitespace")

    case.sql_file("data/prepare_ignore_sql_rewrite.sql")
    barrier(0)
    case.sql_file("data/test_ignore_sql_rewrite.sql")
    barrier(1)
    expected = {"sql_rename_raw", "sql_alter_rename_raw", "sql_view_rename_raw",
                "sql_multi_ignored", "sql_drop_ignored", "sql_drop_view_ignored",
                "sql_rename_restored_done", "sql_alter_rename_restored_done",
                "sql_view_rename_restored_done", "sql_multi_kept_done"}
    verify("SELECT GROUP_CONCAT(table_name ORDER BY table_name) FROM information_schema.tables "
           "WHERE table_schema='event_filter' AND table_name REGEXP '^sql_(alter_|view_)?(rename|multi|drop)_'",
           ",".join(sorted(expected)))
    verify("SELECT (SELECT id FROM event_filter.sql_exchange_ignored), "
           "(SELECT id FROM event_filter.sql_exchange_ignored_normal), "
           "(SELECT id FROM event_filter.sql_exchange_kept), "
           "(SELECT id FROM event_filter.sql_exchange_kept_normal)", "1\t2\t2\t1")
    verify("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='filter' "
           "AND table_name IN ('sql_like_ignored','sql_view_ignored')", "0")
    case.downstream_table("filter.sql_like_kept")
    verify("SELECT (SELECT id FROM filter.sql_view_kept), (SELECT id FROM filter.sql_view_replace_ignored), "
           "(SELECT id FROM filter.sql_view_replace_kept)", "7\t7\t17")

    if case.sink == "mysql":
        # The first rename was filtered. A later delivered rename must use
        # the view that actually exists on the downstream.
        case.sql("RENAME TABLE event_filter.sql_view_rename_raw_done "
                 "TO event_filter.sql_view_rename_final")

    def create(table):
        query(f"USE event_filter; CREATE TABLE {table} (id INT PRIMARY KEY)", "UP")

    kinds = ["ignored", "kept"]
    tables = [f"sql_batch_{kind}_{i}" for i in range(1, 9) for kind in kinds]
    initial = query("SELECT @@global.tidb_enable_fast_create_table", "UP")
    try:
        case.sql("SET GLOBAL tidb_enable_fast_create_table=ON")
        with ThreadPoolExecutor(max_workers=len(tables)) as pool:
            list(pool.map(create, tables))
    finally:
        case.sql(f"SET GLOBAL tidb_enable_fast_create_table={initial}")
    barrier(2)
    if case.sink == "mysql":
        verify("SELECT GROUP_CONCAT(table_name) FROM information_schema.views "
               "WHERE table_schema='event_filter' AND table_name IN "
               "('sql_view_rename_raw','sql_view_rename_raw_done','sql_view_rename_final')",
               "sql_view_rename_final")
        verify("SELECT id FROM event_filter.sql_view_rename_final", "7")
        print("verified delivered view rename after a filtered rename", flush=True)
    verify("SELECT GROUP_CONCAT(table_name ORDER BY table_name) FROM information_schema.tables "
           "WHERE table_schema='event_filter' AND table_name LIKE 'sql_batch_%'",
           ",".join(name for name in tables if "_kept_" in name))
    print("ignore-sql verified original and rewritten DDL and 16 concurrent creates", flush=True)


def main():
    with Case(__file__) as case:

        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.env["TICDC_RS_FAILPOINTS"] = ""
        case.server("--addr", "127.0.0.1:8300", "--pd", f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}")
        topic_name = f"ticdc-event-filter-{random.randrange(32768)}"
        match str(case.sink):
            case "kafka":
                sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760"
            case "storage":
                sink_uri = (
                    f"file://{case.work}/storage_test/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                )
            case "pulsar":
                case.call("run_pulsar_cluster", case.work, "normal")
                sink_uri = f"pulsar://127.0.0.1:6650/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
            case _:
                sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
        # create changefeed
        case.call(
            "cdc_cli_changefeed",
            "create",
            f"--sink-uri={sink_uri}",
            "--server=127.0.0.1:8300",
            "-c", "event-filter",
            f"--config={case.directory}/conf/cf.toml",
        )
        match str(case.sink):
            case "kafka":
                case.call(
                    "run_kafka_consumer",
                    case.work,
                    f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760",
                    f"{case.directory}/conf/cf.toml",
                )
            case "storage":
                case.call("run_storage_consumer", case.work, sink_uri, f"{case.directory}/conf/cf.toml", "")
            case "pulsar":
                case.call(
                    "run_pulsar_consumer", "--upstream-uri", sink_uri, "--config", f"{case.directory}/conf/cf.toml"
                )
        # CDC forwards CREATE TABLE ... LIKE ... as-is, so the downstream must have the
        # referenced table available for the DDL to succeed.
        case.sql("CREATE DATABASE IF NOT EXISTS filtered_like_src;", "DOWN")
        case.sql("CREATE TABLE IF NOT EXISTS filtered_like_src.t_src_like (id INT PRIMARY KEY, val INT);", "DOWN")
        case.sql_file("data/test.sql")
        # make suer table t1 is deleted in upstream and exists in downstream
        case.call("check_table_not_exists", "event_filter.t1", case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"])
        case.downstream_table("event_filter.t1")
        case.downstream_table("event_filter.t_normal")
        case.downstream_table("event_filter.t_truncate")
        case.downstream_table("event_filter.t_alter")
        case.downstream_table("event_filter.t_name")
        case.downstream_table("event_filter.t_name1")
        case.downstream_table("event_filter.t_name2")
        case.downstream_table("event_filter.t_name3")
        case.downstream_table("event_filter.t_virtual")
        case.downstream_table("event_filter.t_like_from_filtered")
        time.sleep(20)
        # check those rows that are not filtered are synced to downstream
        case.sql("select count(1) from event_filter.t1;", "DOWN")
        case.call("check_contains", "count(1): 2")
        case.sql("select count(2) from event_filter.t1 where id=1;", "DOWN")
        case.call("check_contains", "count(2): 1")
        case.sql("select count(3) from event_filter.t1 where id=2;", "DOWN")
        case.call("check_contains", "count(3): 0")
        case.sql("select count(4) from event_filter.t1 where id=3;", "DOWN")
        case.call("check_contains", "count(4): 0")
        case.sql("select count(5) from event_filter.t1 where id=4;", "DOWN")
        case.call("check_contains", "count(5): 1")
        # Add these checks after the existing checks for t_virtual
        # check virtual column table filtering with virtual column condition
        case.sql("select count(1) from event_filter.t_virtual;", "DOWN")
        case.call("check_contains", "count(1): 3")
        # Only 3 rows should pass the filter
        case.sql("select count(1) from event_filter.t_virtual where id=1;", "DOWN")
        case.call("check_contains", "count(1): 1")
        case.sql("select count(1) from event_filter.t_virtual where id=2;", "DOWN")
        case.call("check_contains", "count(1): 0")
        # filtered by id=2
        case.sql("select count(1) from event_filter.t_virtual where id=3;", "DOWN")
        case.call("check_contains", "count(1): 0")
        # filtered by category and is_discounted
        case.sql("select count(1) from event_filter.t_virtual where id=4;", "DOWN")
        case.call("check_contains", "count(1): 1")
        case.sql("select count(1) from event_filter.t_virtual where id=5;", "DOWN")
        case.call("check_contains", "count(1): 0")
        # filtered by is_discounted
        case.sql("select count(1) from event_filter.t_virtual where id=6;", "DOWN")
        case.call("check_contains", "count(1): 0")
        # filtered by is_discounted
        case.sql("select count(1) from event_filter.t_virtual where id=7;", "DOWN")
        case.call("check_contains", "count(1): 1")
        # Verify that rows with is_discounted=true are filtered
        case.sql("select count(1) from event_filter.t_virtual where quantity > 10;", "DOWN")
        case.call("check_contains", "count(1): 0")
        # All discounted items should be filtered
        case.sql("select count(1) from event_filter.t_like_from_filtered;", "DOWN")
        case.call("check_contains", "count(1): 1")
        case.sql("select count(1) from event_filter.t_like_from_filtered where id=1 and val=200;", "DOWN")
        case.call("check_contains", "count(1): 1")
        case.sql("TRUNCATE TABLE event_filter.t_truncate;", "DOWN")
        case.sql_file("data/test_truncate.sql")
        case.sql("ALTER TABLE event_filter.t_alter MODIFY t_bigint BIGINT;", "DOWN")
        case.sql_file("data/test_alter.sql")
        case.sql("RENAME TABLE event_filter.t_name TO event_filter.t_rename;", "DOWN")
        case.sql("RENAME TABLE event_filter.t_name1 TO event_filter.t_rename1;", "DOWN")
        case.sql("RENAME TABLE event_filter.t_name2 TO event_filter.t_rename2;", "DOWN")
        case.sql("RENAME TABLE event_filter.t_name3 TO event_filter.t_rename3;", "DOWN")
        case.sql("RENAME TABLE event_filter.t_rename4 TO event_filter.t_rename5;", "DOWN")
        case.downstream_table("event_filter.t_rename")
        case.downstream_table("event_filter.t_rename1")
        case.downstream_table("event_filter.t_rename2")
        case.downstream_table("event_filter.t_rename3")
        case.downstream_table("event_filter.t_rename5")
        case.sql_file("data/test_rename.sql")
        case.sql_file("data/test_create.sql")
        case.sql("CREATE TABLE event_filter.t_create (id INT PRIMARY KEY, val INT);", "DOWN")
        case.downstream_table("event_filter.t_create")
        case.sql("create table event_filter.finish_mark(id int primary key);", "DOWN")
        case.downstream_table("event_filter.finish_mark")
        # check table t_normal is replicated
        time.sleep(10)
        case.compare("conf/diff_config.toml")
        case.sql("create database foo;")
        case.call("check_db_exists", "foo", case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"])
        time.sleep(10)
        case.call("check_db_not_exists", "foo", case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"])
        # only capture table filter.t1, so filter.t2 should not be replicated
        case.sql("create database if not exists filter;")
        case.sql("create database if not exists filter;", "DOWN")
        case.sql("create table filter.t1 (id int primary key);")
        case.downstream_table("filter.t1")
        case.sql("create table filter.t2 (id int primary key);")
        case.call("check_table_exists", "filter.t2", case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"])
        time.sleep(10)
        case.call("check_table_not_exists", "filter.t2", case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"])
        check_sql_filters(case)
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
