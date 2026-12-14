"""Exercise Rust CDC DDL crash recovery against a disposable MySQL server."""

from contextlib import ExitStack
import os
import shutil
import subprocess
import sys
import time

from stream_fixture import ROOT, StreamFixture

PENDING = "SELECT COUNT(*) FROM tidb_cdc.pending_ddl"
PENDING_TS = "SELECT ts FROM tidb_cdc.pending_ddl"
CHECKPOINT = "SELECT ts FROM tidb_cdc.checkpoints"
CHECKPOINT_LOCK = f"BEGIN; {CHECKPOINT} FOR UPDATE; SELECT SLEEP(120); ROLLBACK"
HISTORY = "SELECT COUNT(*) FROM tidb_cdc.schema_history"
RENAMED = (
    "SELECT COUNT(*) FROM information_schema.tables "
    "WHERE table_schema='mysql_ddl_dest' AND table_name='renamed'"
)


def await_state(fixture, query, expected="1", *, attempts=60, require_running=True):
    for _ in range(attempts):
        if require_running:
            fixture.alive()
        if fixture.down(query, check=False) == expected:
            return
        time.sleep(1)
    fixture.fail(f"{query} did not return {expected!r}")


def crash_after_commit(fixture, tracked, ddl, visible):
    # Hold a metadata lock through DDL preparation, then hold its final checkpoint update.
    table_lock = fixture.hold(
        f"LOCK TABLES {tracked} READ; SELECT SLEEP(120)", "table-lock.log", attempts=60, interval=1
    )
    fixture.up(ddl)
    await_state(fixture, PENDING)
    barrier = int(fixture.down(PENDING_TS))
    checkpoint_lock = fixture.hold(CHECKPOINT_LOCK, "checkpoint-lock.log", attempts=60, interval=1)
    fixture.release(*table_lock)
    await_state(fixture, visible)
    assert fixture.down(CHECKPOINT) == str(barrier - 1)
    fixture.stop()
    fixture.release(*checkpoint_lock)


def recovery(fixture, stack):
    ddl = (
        "CREATE TABLE test.ddl_recovery (id BIGINT PRIMARY KEY, v VARCHAR(20)) "
        "DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
    )
    fixture.up(ddl)
    stack.callback(fixture.up, "DROP TABLE IF EXISTS test.ddl_recovery", check=False)
    stack.callback(fixture.stop)
    fixture.down(f"CREATE DATABASE IF NOT EXISTS test; {ddl}")
    fixture.start()
    await_state(fixture, "SELECT COUNT(*) FROM tidb_cdc.checkpoints")
    fixture.up("INSERT INTO test.ddl_recovery VALUES (1,'before')")
    await_state(fixture, "SELECT COUNT(*) FROM test.ddl_recovery")

    def equal(query, description):
        fixture.compare(query, description, pending=True, attempts=60, interval=1, label=False)

    tracked = "test.ddl_recovery"
    query = f"SELECT id,v,extra FROM {tracked} ORDER BY id"
    crash_after_commit(
        fixture,
        tracked,
        "ALTER TABLE test.ddl_recovery ADD COLUMN extra INT NOT NULL DEFAULT 7",
        "SELECT COUNT(*) FROM information_schema.columns "
        "WHERE table_schema='test' AND table_name='ddl_recovery' AND column_name='extra'",
    )
    fixture.up("INSERT INTO test.ddl_recovery VALUES (2,'after',9)")
    fixture.start()
    equal(query, "real MySQL ADD COLUMN commit/checkpoint crash recovery")
    assert fixture.down(HISTORY) == "2"

    crash_after_commit(
        fixture, tracked, "TRUNCATE TABLE test.ddl_recovery", "SELECT COUNT(*)=0 FROM test.ddl_recovery"
    )
    fixture.up("INSERT INTO test.ddl_recovery VALUES (3,'after truncate',11)")
    fixture.start()
    equal(query, "real MySQL TRUNCATE commit/checkpoint crash recovery")

    fixture.up("CREATE DATABASE IF NOT EXISTS mysql_ddl_dest")
    crash_after_commit(fixture, tracked, "RENAME TABLE test.ddl_recovery TO mysql_ddl_dest.renamed", RENAMED)
    tracked = "mysql_ddl_dest.renamed"
    fixture.up("INSERT INTO mysql_ddl_dest.renamed VALUES (4,'after rename',12)")
    fixture.start()
    equal(
        f"SELECT id,v,extra FROM {tracked} ORDER BY id", "real MySQL RENAME commit/checkpoint crash recovery"
    )
    crash_after_commit(fixture, tracked, f"DROP TABLE {tracked}", RENAMED.replace("COUNT(*)", "COUNT(*)=0"))

    fixture.start()
    await_state(
        fixture,
        """SELECT (JSON_UNQUOTE(JSON_EXTRACT(schema_json,'$.absent')) = 'true') AND
                  (SELECT COUNT(*) FROM tidb_cdc.pending_ddl)=0 FROM tidb_cdc.checkpoints""",
    )
    print("PASS: real MySQL DROP commit/checkpoint crash recovery", flush=True)

    fixture.up(
        "CREATE TABLE test.ddl_template(id BIGINT PRIMARY KEY CLUSTERED,v VARCHAR(20) DEFAULT 'new',"
        "payload VARCHAR(50) DEFAULT 'blob',raw_bytes BLOB,bits BIT(8) DEFAULT b'00000101',"
        "e ENUM('a','b') DEFAULT 'b',n INT NOT NULL DEFAULT 7,KEY ix_v(v(5)))"
    )
    stack.callback(fixture.up, "DROP TABLE IF EXISTS test.ddl_template", check=False)
    stack.callback(fixture.stop)

    # There is no table to lock on CREATE. Pause intent preparation with a named lock.
    create_gate = fixture.hold(
        "SELECT GET_LOCK('ticdc_create_gate',0); SELECT SLEEP(120)",
        "create-gate.log",
        attempts=60,
        interval=1,
    )
    fixture.down(
        "CREATE TRIGGER tidb_cdc.gate_ddl AFTER INSERT ON tidb_cdc.pending_ddl "
        "FOR EACH ROW DO GET_LOCK('ticdc_create_gate',60)"
    )
    fixture.up(f"CREATE TABLE {tracked} LIKE test.ddl_template")
    await_state(
        fixture,
        "SELECT COUNT(*) FROM performance_schema.metadata_locks "
        "WHERE OBJECT_NAME='ticdc_create_gate' AND LOCK_STATUS='PENDING'",
    )
    checkpoint_lock = fixture.hold(
        CHECKPOINT_LOCK,
        "create-checkpoint-lock.log",
        attempts=60,
        interval=1,
        waiting_for=f"{CHECKPOINT} FOR UPDATE",
    )
    fixture.release(*create_gate)
    await_state(fixture, RENAMED)
    assert fixture.down(CHECKPOINT) == str(int(fixture.down(PENDING_TS)) - 1)
    fixture.stop()
    fixture.release(*checkpoint_lock)
    fixture.down("DROP TRIGGER tidb_cdc.gate_ddl")
    fixture.up(f"INSERT INTO {tracked}(id,raw_bytes) VALUES(5,X'0027FF')")
    fixture.start()
    equal(
        f"SELECT id,v,HEX(payload),HEX(raw_bytes),bits+0,e,n FROM {tracked} ORDER BY id",
        "real MySQL CREATE commit/checkpoint crash recovery, CREATE LIKE metadata, defaults and binary values",
    )
    assert fixture.down(HISTORY) == "6"
    fixture.stop()

    fixture.up(
        """CREATE TABLE test.mysql_snapshot(
            id BIGINT PRIMARY KEY CLUSTERED AUTO_INCREMENT,v VARCHAR(30),u BIGINT UNSIGNED,
            f FLOAT,d DOUBLE,raw_bytes BLOB,bits BIT(64),e ENUM('a','b'),s SET('a','b'));
        SET SESSION sql_mode=CONCAT(@@sql_mode,',NO_AUTO_VALUE_ON_ZERO');
        INSERT INTO test.mysql_snapshot VALUES
            (-1,'中文',18446744073709551615,3.4028234e38,2.2250738585072014e-308,
             X'0027FF',18446744073709551615,'a','a,b'),
            (0,'zero',0,1e-45,-1.2345678901234567,X'',0,'b','b'),
            (9223372036854775807,'maximum',NULL,0.123456789,1.7976931348623157e308,NULL,NULL,NULL,NULL);""",
        from_file=True,
    )
    fixture.logical = "test.mysql_snapshot"
    fixture.start()
    query = "SELECT id,HEX(v),u,HEX(raw_bytes),CAST(bits AS UNSIGNED),e+0,s+0 FROM test.mysql_snapshot ORDER BY id"
    equal(
        query,
        "real MySQL full snapshot creates an absent target and copies Unicode/binary/integer/BIT/ENUM/SET values",
    )
    assert fixture.down(f"SELECT done FROM tidb_cdc.snapshots {fixture.where_feed()}") == "1"
    assert fixture.down(f"SELECT rows_copied FROM tidb_cdc.snapshots {fixture.where_feed()}") == "3"
    # Compare native numeric values because the databases may display them differently.
    assert (
        fixture.down(
            "SELECT COUNT(*) FROM test.mysql_snapshot "
            "WHERE (id=-1 AND f=3.4028234663852886e38 AND d=2.2250738585072014e-308) "
            "OR (id=0 AND f=1.401298464324817e-45 AND d=-1.2345678901234567e0) "
            "OR (id=9223372036854775807 AND f=1.2345679104328156e-1 AND d=1.7976931348623157e308)"
        )
        == "3"
    )
    fixture.up(
        "UPDATE test.mysql_snapshot SET v='updated after snapshot',raw_bytes=X'FF00' WHERE id=0; "
        "INSERT INTO test.mysql_snapshot(id,v) VALUES(1,'new below cursor')"
    )
    equal(query, "real MySQL snapshot preserves FLOAT/DOUBLE extremes and hands off to CDC")
    fixture.stop()


def run_followup():
    def run(name, **settings):
        command = [sys.executable, "-B", "tests/scenarios/run.py", name]
        subprocess.run(command, cwd=ROOT, env=os.environ | {"SERVER_MYSQL": "1"} | settings, check=True)

    for name, variable in (
        ("decimal", "DECIMAL_MYSQL"),
        ("temporal", "TEMPORAL_MYSQL"),
        ("json", "JSON_MYSQL"),
        ("common-key", "COMMON_KEY_MYSQL"),
        ("unique-key", "UNIQUE_KEY_MYSQL"),
    ):
        run(f"{name}-test.py", **{variable: "1"})
    run("force-test.sh")
    run("partition-test.py", PARTITION_MYSQL="1")
    run("generated-test.py", GENERATED_MYSQL="1")
    for name in ("expression-index", "char-cast", "ddl-derived", "integrity", "exchange"):
        run(f"{name}-test.py", CONTROL_TEST_KIND="expression" if name == "expression-index" else name)
    run("server-test.sh")
    for name, kind in (
        ("observation", "observation"),
        ("preflight", "preflight"),
        ("historical-start", "historical"),
    ):
        run(f"{name}-test.py", CONTROL_TEST_KIND=kind)
    run("verify-table-test.py", CONTROL_TEST_KIND="verify-http")
    for name in ("catalog", "sorter"):
        run(f"{name}-test.sh")
    for name in ("redo", "kafka", "pulsar", "storage"):
        if os.environ.get(f"{name.upper()}_TEST") == "1":
            run(f"{name}-test.sh")


def main():
    for tool in ("docker", "mysql", "cargo"):
        if not shutil.which(tool):
            raise SystemExit(f"Missing prerequisite: {tool}")
    offset = os.environ.get("PORT_OFFSET") or "0"
    if not offset.isascii() or not offset.isdecimal() or int(offset) > 45000:
        raise SystemExit("PORT_OFFSET must be an integer from 0 through 45000")
    fixture = StreamFixture("mysql", "test.ddl_recovery", None, mysql=True)
    with ExitStack() as stack:
        container = subprocess.check_output(
            [
                "docker",
                "run",
                "-d",
                "-p",
                f"127.0.0.1:{fixture.down_port}:3306",
                "--tmpfs",
                "/var/lib/mysql:rw,nosuid,size=1g",
                "--log-opt",
                "max-size=10m",
                "-e",
                "MYSQL_ROOT_PASSWORD=ticdc-rs-demo",
                "-e",
                "MYSQL_ROOT_HOST=%",
                os.environ.get("MYSQL_IMAGE", "mysql:8.0"),
            ],
            text=True,
        ).strip()
        stack.callback(subprocess.run, ["docker", "rm", "-f", container], stdout=subprocess.DEVNULL)
        stack.enter_context(fixture)
        for _ in range(120):
            if fixture.down("SELECT 1", check=False) == "1":
                break
            if (
                subprocess.check_output(
                    ["docker", "inspect", "-f", "{{.State.Running}}", container], text=True
                ).strip()
                != "true"
            ):
                subprocess.run(["docker", "logs", container], check=False)
                fixture.fail("MySQL exited")
            time.sleep(1)
        else:
            subprocess.run(["docker", "logs", container], check=False)
            fixture.fail("MySQL startup timed out")
        subprocess.run(["cargo", "build", "--locked", "-q"], cwd=ROOT, check=True)
        recovery(fixture, stack)
        run_followup()
    print(f"All real MySQL lifecycle and snapshot checks passed. Logs: {fixture.log}", flush=True)


if __name__ == "__main__":
    main()
