"""Filtered multi-object DDL, including views that never own row dispatchers."""

import json
import time
from urllib.request import urlopen
import uuid

import pymysql

from harness import Case
from sql import connect, endpoint, rows


SNAPSHOT = """
CREATE DATABASE view_ddl_test;
CREATE TABLE view_ddl_test.base(id INT PRIMARY KEY, val INT);
INSERT INTO view_ddl_test.base VALUES (1, 10);
CREATE VIEW view_ddl_test.snapshot_drop AS SELECT id, val FROM view_ddl_test.base;
CREATE VIEW view_ddl_test.snapshot_replace AS SELECT id, val FROM view_ddl_test.base;
CREATE VIEW view_ddl_test.snapshot_rename AS SELECT id, val FROM view_ddl_test.base;
"""


def start_feed(case, name, start, config, suffix=""):
    topic = f"ticdc-{name}-{uuid.uuid4().hex[:8]}"
    uri = {
        "mysql": f"mysql://root@127.0.0.1:{case.env['DOWN_TIDB_PORT']}/",
        "kafka": (f"kafka://127.0.0.1:9092/{topic}?protocol=open-protocol&partition-num=4"
                  f"&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760"),
        "storage": f"file://{case.work}/storage_test/{topic}?flush-interval=5s&protocol=csv",
        "pulsar": f"pulsar://127.0.0.1:6650/{topic}?protocol=canal-json&enable-tidb-extension=true",
    }[case.sink]
    path = case.directory / f"conf/{config}.toml"
    case.call("cdc_cli_changefeed", "create", "-c", name, f"--start-ts={start}",
              f"--sink-uri={uri}", f"--config={path}")
    if not suffix:
        return
    if case.sink == "kafka":
        case.call("run_kafka_consumer", case.work, uri, path, "", suffix)
    elif case.sink == "storage":
        case.call("run_storage_consumer", case.work, uri, path, suffix)
    elif case.sink == "pulsar":
        case.env["log_suffix"] = suffix
        case.start_consumer(uri, config=path)
        del case.env["log_suffix"]


def state(case, name, *, failed=False):
    pd = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
    if failed:
        case.call("do_retry", 60, 2, "check_changefeed_state", pd, name, "failed", "ErrSyncRenameTableFailed", "")
    else:
        case.call("check_changefeed_state", pd, name, "normal", "null", "")


def expect(db, query, expected, timeout=120):
    deadline = time.monotonic() + timeout
    while True:
        try:
            actual = rows(db, query)
            if actual == ((expected,),):
                return
        except pymysql.MySQLError as error:
            # Missing objects are transient until the corresponding DDL arrives.
            if error.args[0] not in (1049, 1146):
                raise
            actual = error
        if time.monotonic() >= deadline:
            raise AssertionError(f"{query}: expected {expected}, got {actual!r}")
        time.sleep(1)


def absent(db, *names):
    literals = ",".join(f"'{name}'" for name in names)
    expect(db, "SELECT COUNT(*) FROM information_schema.tables "
           f"WHERE table_schema='view_ddl_test' AND table_name IN ({literals})", 0)


def check_system_rename(case, db):
    for marker, kind in enumerate(("single", "multiple"), 1):
        name = f"system-rename-{kind}"
        start_feed(case, name, case.timestamp(), "system-rename")
        case.sql(f"CREATE TABLE mysql.ticdc_system_{kind}_a (id INT PRIMARY KEY);")
        if kind == "single":
            case.sql("RENAME TABLE mysql.ticdc_system_single_a TO system_schema_rename.selected_single;")
        else:
            case.sql("""
                CREATE TABLE mysql.ticdc_system_multiple_b (id INT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 2;
                RENAME TABLE mysql.ticdc_system_multiple_a TO system_schema_rename.selected_multiple_a,
                    mysql.ticdc_system_multiple_b TO system_schema_rename.selected_multiple_b;
            """)
        state(case, name, failed=True)
        case.call("cdc_cli_changefeed", "remove", "-c", name)
        case.sql(f"INSERT INTO multi_tables_ddl_test.finish_mark VALUES ({marker});")
        expect(db, f"SELECT id FROM multi_tables_ddl_test.finish_mark WHERE id={marker}", marker)
        state(case, "test-normal")
        state(case, "test-error-1")
        print(f"system rename {kind} rejected only by the feed selecting its destination", flush=True)
        case.sql("""DROP TABLE IF EXISTS system_schema_rename.selected_single,
                    system_schema_rename.selected_multiple_a, system_schema_rename.selected_multiple_b;""")


def check_views(case, db):
    expect(db, "SELECT id FROM view_ddl_test.finish_mark WHERE id=100", 100)
    renamed = ["single"] + [f"mixed_{n}" for n in (1, 2, 3, 4)]
    for suffix in [f"{name}_done" for name in renamed] + ["ignored_view_5", "ignored_view_6"]:
        expect(db, f"SELECT id FROM view_ddl_test.rename_view_{suffix} WHERE id=7", 7)
    for n in (1, 2, 5, 6):
        expect(db, f"SELECT COUNT(*) FROM view_ddl_test.rename_view_table_{n}_done WHERE id IN (1,2)", 2)
    for n in (3, 4):
        expect(db, f"SELECT id FROM view_ddl_test.rename_view_ignored_table_{n} WHERE id=1", 1)
    stale = renamed + [f"table_{n}" for n in (1, 2, 5, 6)]
    stale += ["ignored_table_3_done", "ignored_table_4_done", "ignored_view_5_done", "ignored_view_6_done"]
    absent(db, *(f"rename_view_{name}" for name in stale))
    expect(db, "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='unselected_db'", 0)
    case.sql("DROP VIEW view_ddl_test.rename_view_single_done; INSERT INTO view_ddl_test.finish_mark VALUES (101);")
    expect(db, "SELECT id FROM view_ddl_test.finish_mark WHERE id=101", 101)
    absent(db, "rename_view_single_done")

    case.sql("""
        DROP VIEW view_ddl_test.snapshot_drop;
        CREATE TABLE view_ddl_test.snapshot_drop(id INT PRIMARY KEY);
        INSERT INTO view_ddl_test.snapshot_drop VALUES (1);
        CREATE TABLE view_ddl_test.snapshot_copy LIKE view_ddl_test.snapshot_drop;
        INSERT INTO view_ddl_test.snapshot_copy VALUES (2);
        CREATE OR REPLACE VIEW view_ddl_test.snapshot_replace AS SELECT id, val + 100 AS val FROM view_ddl_test.base;
        RENAME TABLE view_ddl_test.snapshot_rename TO view_ddl_test.snapshot_renamed;
    """)
    expect(db, "SELECT id FROM view_ddl_test.snapshot_copy", 2)
    expect(db, "SELECT val FROM view_ddl_test.snapshot_replace WHERE id=1", 110)
    expect(db, "SELECT val FROM view_ddl_test.snapshot_renamed WHERE id=1", 10)
    absent(db, "snapshot_rename")
    case.sql("CREATE VIEW view_ddl_test.incremental AS SELECT id, val FROM view_ddl_test.base;")
    expect(db, "SELECT val FROM view_ddl_test.incremental WHERE id=1", 10)
    case.sql("CREATE OR REPLACE VIEW view_ddl_test.incremental AS SELECT id, val + 200 AS val FROM view_ddl_test.base;")
    expect(db, "SELECT val FROM view_ddl_test.incremental WHERE id=1", 210)
    case.sql("""RENAME TABLE view_ddl_test.incremental TO view_ddl_test.incremental_renamed;
                INSERT INTO view_ddl_test.base VALUES (2, 20);""")
    expect(db, "SELECT val FROM view_ddl_test.incremental_renamed WHERE id=2", 220)
    absent(db, "incremental")
    case.sql("""DROP VIEW view_ddl_test.incremental_renamed, view_ddl_test.snapshot_replace,
                view_ddl_test.snapshot_renamed;""")
    absent(db, "incremental_renamed", "snapshot_replace", "snapshot_renamed")

    case.sql("""
        CREATE DATABASE view_recover_test;
        CREATE TABLE view_recover_test.base(id INT PRIMARY KEY, val INT);
        INSERT INTO view_recover_test.base VALUES (1, 10);
        CREATE VIEW view_recover_test.v AS SELECT id, val + 100 AS val FROM view_recover_test.base;
    """)
    expect(db, "SELECT val FROM view_recover_test.v WHERE id=1", 110)
    case.sql("DROP DATABASE view_recover_test;")
    expect(db, "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='view_recover_test'", 0)
    case.sql("FLASHBACK DATABASE view_recover_test;")
    expect(db, "SELECT val FROM view_recover_test.v WHERE id=1", 110)
    case.sql("INSERT INTO view_recover_test.base VALUES (2, 20);")
    expect(db, "SELECT val FROM view_recover_test.v WHERE id=2", 120)

    with connect(*endpoint("UP")) as up:
        view_ids = {int(r[0]) for r in rows(up, """SELECT TIDB_TABLE_ID FROM information_schema.tables
            WHERE table_schema IN ('view_ddl_test','view_recover_test') AND table_type='VIEW'""")}
        base_id = int(rows(up, """SELECT TIDB_TABLE_ID FROM information_schema.tables
            WHERE table_schema='view_recover_test' AND table_name='base'""")[0][0])
    url = (f"http://{case.env['CDC_HOST']}:{case.env['CDC_PORT']}/api/v2/changefeeds/test-normal/tables"
           f"?keyspace={case.env['KEYSPACE_NAME']}")

    def recovery_scheduled():
        with urlopen(url, timeout=20) as response:
            scheduled = {int(tid) for item in json.load(response)["items"] for tid in item["table_ids"]}
        if not view_ids or scheduled & view_ids:
            raise AssertionError(f"invalid view scheduling: upstream views={view_ids}, scheduled tables={scheduled}")
        return base_id in scheduled

    case.wait_for(30, recovery_scheduled, interval=1)
    print(f"FLASHBACK restored table {base_id} and its view, {len(view_ids)} views have no dispatcher", flush=True)

    case.sql("""DROP DATABASE view_recover_test; DROP DATABASE view_ddl_test;
                INSERT INTO multi_tables_ddl_test.finish_mark VALUES (1000);""")
    expect(db, "SELECT id FROM multi_tables_ddl_test.finish_mark WHERE id=1000", 1000)
    expect(db, "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name IN ('view_recover_test','view_ddl_test')", 0)
    print("both schema drops applied before marker 1000", flush=True)
    state(case, "test-normal")


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    with case.minio():
        for side in ("UP", "DOWN"):
            case.sql(SNAPSHOT, side)
        start = case.timestamp()
        case.server()
        case.sql("""
            CREATE DATABASE system_schema_rename;
            CREATE TABLE mysql.ticdc_system_no_feed (id INT PRIMARY KEY);
            RENAME TABLE mysql.ticdc_system_no_feed TO system_schema_rename.no_feed;
            ALTER TABLE system_schema_rename.no_feed ADD COLUMN value INT;
            DROP TABLE system_schema_rename.no_feed;
        """)
        if case.sink == "pulsar":
            case.call("run_pulsar_cluster", case.work, "normal")
        for index, config in enumerate(("normal", "error-1", "error-2"), 1):
            start_feed(case, f"test-{config}", start, config, str(index))

        case.sql_file("data/test.sql")
        for table in ("t55", "t66", "t7", "t88", "rename_mix_normal_1_done", "rename_mix_part_1_done",
                      "rename_mix_normal_2_done", "rename_mix_part_2_done", "finish_mark"):
            case.downstream_table(f"multi_tables_ddl_test.{table}", 300)
        case.sql("""RENAME TABLE multi_tables_ddl_test.t7 TO multi_tables_ddl_test.t77,
                    multi_tables_ddl_test.t555 TO multi_tables_ddl_test.t55;""")
        state(case, "test-error-2", failed=True)
        state(case, "test-normal")
        state(case, "test-error-1")
        case.compare("conf/diff_config.toml", 60)
        with connect(*endpoint("DOWN")) as db:
            check_system_rename(case, db)
            check_views(case, db)
        case.call("cleanup_process", case.binary)
    case.call("check_logs", case.work)
    case.success()
