"""Interrupt a routed multi-table rename during redo replay and live DDL."""

import os
import signal
import subprocess
import time

from harness import Case
from sql import connect, endpoint, rows


def counts(db, old, new):
    # Both counts must come from one schema snapshot.
    return rows(db, """SELECT COUNT(IF(table_name REGEXP %s,1,NULL)),
                        COUNT(IF(table_name REGEXP %s,1,NULL))
                        FROM information_schema.tables WHERE table_schema='rename_atomic'""",
                (f"^{old}[0-9]+_routed$", f"^{new}[0-9]+_routed$"))[0]


def complete(db, old, new):
    state = counts(db, old, new)
    if state not in ((20, 0), (0, 20)):
        raise AssertionError(f"partial rename {old} -> {new}: {state}")
    return state == (0, 20)


def interrupt_rename(case, db):
    port = case.env["DOWN_TIDB_PORT"]
    pid = int(case.call("lsof", "-ti", f"tcp:{port}", "-sTCP:LISTEN", capture=True))
    rename = case.background(case.sql_file, "data/rename_tables_2nd.sql")
    deadline = time.monotonic() + 100
    while time.monotonic() < deadline:
        jobs = rows(db, """SELECT state FROM information_schema.ddl_jobs WHERE job_type='rename tables'
                           AND query LIKE '%s1_routed%r1_routed%' ORDER BY job_id DESC LIMIT 1""")
        if jobs and jobs[0][0] == "running":
            os.kill(pid, signal.SIGKILL)
            break
        if jobs and jobs[0][0] in ("synced", "done"):
            raise AssertionError("downstream rename finished before interruption")
        time.sleep(0.01)
    else:
        raise AssertionError("no running downstream rename job")
    case.wait(rename.pid)
    case.wait_for(50, lambda: case.call("lsof", "-ti", f"tcp:{port}", "-sTCP:LISTEN", check=False) == 1,
                  interval=0.1)
    config = case.work / "tidb-config.toml"
    server = case.spawn(("tidb-server", "-P", port, "-config", config, "--store", "tikv",
                         "--path", f"{case.env['DOWN_PD_HOST']}:{case.env['DOWN_PD_PORT']}",
                         "--status", case.env["DOWN_TIDB_STATUS"], "--log-file", case.work / "restart.log"),
                        {"output": (case.work / "restart.stdout", "wb"), "stderr": subprocess.STDOUT})
    case.call("check_tidb_health", *endpoint("DOWN"), 60)
    return server


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    case.server()
    sink = "--sink-uri=mysql://root@127.0.0.1:3306/"
    storage = (case.work / "redo").as_uri()
    case.call("cdc_cli_changefeed", "create", "-c", "rename-atomic", sink, "--config",
              case.directory / "conf/changefeed.toml")
    case.sql_file("data/create_tables.sql")
    with connect(*endpoint("DOWN")) as db:
        case.wait_for(60, lambda: counts(db, "t", "s") == (20, 0), interval=2)
        case.call("cleanup_process", case.binary)
        case.server("--failpoint", 'ticdc-rs/sql/MySQLSinkExecDDLDelay=return("3600")')
        case.sql_file("data/rename_tables.sql")
        case.wait_for(60, lambda: case.call("check_logs_contains", case.work,
                      "inject MySQLSinkExecDDLDelay", check=False) == 0, interval=1)
        case.retry(10, "check_redo_resolved_ts", "rename-atomic", case.timestamp(), storage, case.work / "meta")
        if counts(db, "t", "s") != (20, 0):
            raise AssertionError("blocked DDL reached the sink")
        case.call("cleanup_process", case.binary)
        apply = case.spawn((case.binary, "redo", "apply", "--tmp-dir", case.work / "apply",
                            "--storage", storage, sink))
        while apply.poll() is None:
            complete(db, "t", "s")
            time.sleep(0.2)
        case.wait(apply.pid)
        case.wait_for(60, lambda: complete(db, "t", "s"), interval=2)
        case.server()
        case.sql("INSERT INTO rename_atomic.s1 VALUES (1, 100)")
        case.wait_for(60, lambda: rows(db, "SELECT id FROM rename_atomic.s1_routed WHERE id=1 AND value=100"),
                      interval=1)
        restarted = interrupt_rename(case, db)
    try:
        with connect(*endpoint("DOWN")) as db:
            case.wait_for(60, lambda: complete(db, "s", "r"), interval=2)
        case.retry(10, "check_changefeed_state", case.env["PD"], "rename-atomic", "normal", "null", "")
        case.finish()
    finally:
        restarted.terminate()
        restarted.wait(timeout=30)
