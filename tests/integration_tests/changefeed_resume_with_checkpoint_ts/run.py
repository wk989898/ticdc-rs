import json

from harness import Case
from sql import cdc_tables, connect, endpoint


def transaction_safe_point(case, pd_addr):
    # Service leases can be newer than the actual transaction safe point. PD 9
    # keeps the GC worker's point separately from the service list.
    info = json.loads(case.call("pd-ctl", f"-u={pd_addr}", "service-gc-safepoint", capture=True))
    point = next((row["safe_point"] for row in info["service_gc_safe_points"]
                  if row["service_id"] == "gc_worker"), None)
    if point is None:
        point = case.call("etcdctl", f"--endpoints={pd_addr}", "get", "--print-value-only",
                          "/tidb/store/gcworker/saved_safe_point", capture=True)
    if not point or int(point) <= 0:
        raise AssertionError(f"missing transaction GC safe point: {point!r}")
    return int(point)


def main():
    with Case(__file__) as case:
        sink_uri = ""
        changefeed_id = ""
        i = ""
        pd_addr = ""
        stmt = ""
        table = ""
        max_retries = "20"

        def prepare():
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)

        def resume_changefeed_in_stopped_state():
            nonlocal sink_uri, changefeed_id, i, pd_addr, stmt, table
            pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
            sink_uri = "mysql://normal:123456@127.0.0.1:3306/?max-txn-row=1"
            case.server("--addr", "127.0.0.1:8300", "--pd", pd_addr)
            changefeed_id = case.pipeline(
                [
                    (("cdc_cli_changefeed", "create", f"--pd={pd_addr}", f"--sink-uri={sink_uri}"), {}),
                    (("grep", "^ID:"), {}),
                    (("head", "-n1"), {}),
                    (("awk", "{print $2}"), {}),
                ],
                capture=True,
            )
            checkpointTs1 = case.timestamp()
            for i in range(1, 2 + 1):
                stmt = f"create table test.table{i} (id int primary key auto_increment, time datetime DEFAULT CURRENT_TIMESTAMP)"
                case.sql(stmt)
                stmt = f"insert into test.table{i} values (),(),(),(),()"
                case.sql(stmt)
            for i in range(1, 2 + 1):
                table = f"test.table{i}"
                case.downstream_table(table)
            case.compare("conf/diff_config2.toml")
            case.call("cdc_cli_changefeed", "pause", f"--changefeed-id={changefeed_id}", f"--pd={pd_addr}")
            case.timestamp()
            for i in range(3, 4 + 1):
                stmt = f"CREATE table test.table{i} (id int primary key auto_increment, time datetime DEFAULT CURRENT_TIMESTAMP)"
                case.sql(stmt)
                stmt = f"insert into test.table{i} values (),(),(),(),()"
                case.sql(stmt)
            checkpointTs3 = case.timestamp()
            for i in range(5, 6 + 1):
                stmt = f"CREATE table test.table{i} (id int primary key auto_increment, time datetime DEFAULT CURRENT_TIMESTAMP)"
                case.sql(stmt)
                stmt = f"insert into test.table{i} values (),(),(),(),()"
                case.sql(stmt)
            print(f"Resume changefeed with checkpointTs3 {checkpointTs3}", flush=True)
            case.call(
                "cdc_cli_changefeed",
                "resume",
                f"--changefeed-id={changefeed_id}",
                f"--pd={pd_addr}",
                f"--overwrite-checkpoint-ts={checkpointTs3}",
                "--no-confirm=true",
            )
            for i in range(5, 6 + 1):
                table = f"test.table{i}"
                case.downstream_table(table)
            stmt = "select count(*) as table_count from information_schema.tables where table_schema='test'"
            if case.call("run_sql", stmt, case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"], check=False) == 0:
                case.call("check_contains", "table_count: 4")
            if case.call("run_sql", stmt, case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"], check=False) == 0:
                case.call("check_contains", "table_count: 6")
            case.compare("conf/diff_config1.toml")
            case.call("cdc_cli_changefeed", "pause", f"--changefeed-id={changefeed_id}", f"--pd={pd_addr}")
            print(f"Resume changefeed with checkpointTs1 {checkpointTs1}", flush=True)
            case.call(
                "cdc_cli_changefeed",
                "resume",
                f"--changefeed-id={changefeed_id}",
                f"--pd={pd_addr}",
                f"--overwrite-checkpoint-ts={checkpointTs1}",
                "--no-confirm=true",
            )
            for i in range(3, 4 + 1):
                table = f"test.table{i}"
                case.downstream_table(table)
            if case.call("run_sql", stmt, case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"], check=False) == 0:
                case.call("check_contains", "table_count: 6")
            if case.call("run_sql", stmt, case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"], check=False) == 0:
                case.call("check_contains", "table_count: 6")
            case.compare("conf/diff_config2.toml")
            case.call("cleanup_process", case.binary)

        def resume_changefeed_in_failed_state():
            nonlocal sink_uri, i, pd_addr, stmt, table
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/schema/getAllPhysicalTablesGCFastFail=1*return(true)"
            )
            pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
            sink_uri = "mysql://normal:123456@127.0.0.1:3306/?max-txn-row=1"
            case.server("--pd", pd_addr)
            case.retry(
                int(max_retries),
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                changefeed_id,
                "failed",
                "ErrSnapshotLostByGC",
                "",
            )
            case.call(
                "cdc_cli_changefeed",
                "resume",
                f"--changefeed-id={changefeed_id}",
                f"--pd={pd_addr}",
                "--overwrite-checkpoint-ts=now",
                "--no-confirm=true",
            )
            case.retry(
                int(max_retries),
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                changefeed_id,
                "normal",
                "null",
                "",
            )
            case.sql("create database test1")
            for i in range(1, 2 + 1):
                stmt = f"create table test1.table{i} (id int primary key auto_increment, time datetime DEFAULT CURRENT_TIMESTAMP)"
                case.sql(stmt)
                stmt = f"insert into test1.table{i} values (),(),(),(),()"
                case.sql(stmt)
            for i in range(1, 2 + 1):
                table = f"test1.table{i}"
                case.downstream_table(table)
            case.compare("conf/diff_config3.toml")
            case.call("cdc_cli_changefeed", "pause", f"--changefeed-id={changefeed_id}", f"--pd={pd_addr}")

            def expect_rejection(checkpoint, error):
                result = case.result("cdc_cli_changefeed", "resume", f"--changefeed-id={changefeed_id}",
                                     f"--pd={pd_addr}", f"--overwrite-checkpoint-ts={checkpoint}", "--no-confirm=true")
                if result.returncode == 0 or error not in result.stdout:
                    raise AssertionError(f"expected {error} at {checkpoint}, got {result.returncode}: {result.stdout}")
                print(f"Resume at {checkpoint} rejected with {error}", flush=True)

            expect_rejection(2**64 - 1, "ErrCliCheckpointTsIsInFuture")
            expect_rejection(100, "ErrStartTsBeforeGC")
            if case.env["NEXT_GEN"] != "1":
                expect_rejection(transaction_safe_point(case, pd_addr), "ErrStartTsBeforeGC")
            case.call("cleanup_process", case.binary)

        if case.sink == "mysql":
            prepare()
            resume_changefeed_in_stopped_state()
            resume_changefeed_in_failed_state()
            with connect(*endpoint("DOWN")) as db:
                metadata = cdc_tables(db)
                if metadata != {"ddl_ts_v1"}:
                    raise AssertionError(f"unexpected metadata after checkpoint reset: {metadata}")
            case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
