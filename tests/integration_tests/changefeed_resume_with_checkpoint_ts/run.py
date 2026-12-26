import base64
import random

from harness import Case
from sql import cdc_tables, connect, endpoint, rows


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

        def resume_large_catalog():
            # Both sides already have the schema at the override TSO. Randomized
            # comments keep even the compressed snapshot above one MiB.
            rng = random.Random(42)
            with connect(*endpoint("UP")) as up, connect(*endpoint("DOWN")) as down:
                with up.cursor() as source, down.cursor() as target:
                    for i in range(24):
                        columns = ["id INT PRIMARY KEY"]
                        for j in range(80):
                            comment = base64.b64encode(rng.randbytes(720)).decode("ascii")
                            columns.append(f"c{j} INT COMMENT '{comment}'")
                        ddl = f"CREATE TABLE test.wide_{i} ({','.join(columns)})"
                        source.execute(ddl)
                        target.execute(ddl)
                    checkpoint = case.timestamp()
                    source.execute("INSERT INTO test.wide_23 (id,c79) VALUES (1,42)")
                case.call(
                    "cdc_cli_changefeed", "resume", f"--changefeed-id={changefeed_id}",
                    f"--pd={pd_addr}", f"--overwrite-checkpoint-ts={checkpoint}", "--no-confirm=true",
                )
                case.wait_for(90, lambda: rows(down, "SELECT id,c79 FROM test.wide_23") == ((1, 42),), interval=1)
                print("Large catalog checkpoint override delivered the first post-checkpoint row", flush=True)

        def resume_filtered_route():
            case.call("cdc_cli_changefeed", "pause", "-c", changefeed_id)
            case.sql("CREATE TABLE test.resume_source (id INT PRIMARY KEY)")
            case.sql("CREATE TABLE test.resume_target (id INT PRIMARY KEY)", "DOWN")
            feed = "resume-filtered-route"
            case.call(
                "cdc_cli_changefeed", "create", "-c", feed, "--sink-uri=mysql://root@127.0.0.1:3306/",
                f"--config={case.directory / 'conf/resume_route.toml'}",
            )
            case.call("cdc_cli_changefeed", "pause", "-c", feed)
            checkpoint = case.timestamp()
            case.sql("INSERT INTO test.resume_source VALUES (1)")
            case.sql("DELETE FROM test.resume_source WHERE id=1")
            case.sql("INSERT INTO test.resume_source VALUES (2)")
            case.call("cdc_cli_changefeed", "resume", "-c", feed,
                      f"--overwrite-checkpoint-ts={checkpoint}", "--no-confirm=true")
            with connect(*endpoint("DOWN")) as down:
                # The second insert proves the ignored delete has been passed.
                case.wait_for(60, lambda: rows(down, "SELECT id FROM test.resume_target ORDER BY id")
                              == ((1,), (2,)), interval=1)
            print("BDR checkpoint override retained the source delete filter and target route", flush=True)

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
            result = case.pipeline(
                [
                    (
                        (
                            "cdc_cli_changefeed",
                            "resume",
                            f"--changefeed-id={changefeed_id}",
                            f"--pd={pd_addr}",
                            "--overwrite-checkpoint-ts=18446744073709551615",
                            "--no-confirm=true",
                        ),
                        {"stderr": -2},
                    )
                ],
                capture=True,
                check=False,
            )
            if "ErrCliCheckpointTsIsInFuture" not in str(result):
                print(
                    f"changefeeed resume result is expected to contain 'ErrCliCheckpointTsIsInFuture',           but actually got {result}",
                    flush=True,
                )
                raise SystemExit(1)
            result = case.pipeline(
                [
                    (
                        (
                            "cdc_cli_changefeed",
                            "resume",
                            f"--changefeed-id={changefeed_id}",
                            f"--pd={pd_addr}",
                            "--overwrite-checkpoint-ts=100",
                            "--no-confirm=true",
                        ),
                        {"stderr": -2},
                    )
                ],
                capture=True,
                check=False,
            )
            if "ErrStartTsBeforeGC" not in str(result):
                print(
                    f"changefeeed resume result is expected to contain 'ErrStartTsBeforeGC', \t\t\t    but actually got {result}",
                    flush=True,
                )
                raise SystemExit(1)
            if case.env["NEXT_GEN"] != "1":
                # TODO tenfyzhong 2025-10-10 19:15:57 compitable with next gen
                # the gc_safepoint is always 0
                gc_safepoint = case.pipeline(
                    [
                        (("pd-ctl", f"-u={pd_addr}", "service-gc-safepoint"), {}),
                        (("grep", "-oE", '"safe_point": [0-9]+'), {}),
                        (("grep", "-oE", "[0-9]+"), {}),
                        (("sort",), {}),
                        (("head", "-n1"), {}),
                    ],
                    capture=True,
                )
                result = case.pipeline(
                    [
                        (
                            (
                                "cdc_cli_changefeed",
                                "resume",
                                f"--changefeed-id={changefeed_id}",
                                f"--pd={pd_addr}",
                                f"--overwrite-checkpoint-ts={gc_safepoint}",
                                "--no-confirm=true",
                            ),
                            {"stderr": -2},
                        )
                    ],
                    capture=True,
                    check=False,
                )
                if "ErrStartTsBeforeGC" not in str(result):
                    print(
                        f"changefeeed resume result is expected to contain 'ErrStartTsBeforeGC', \t\t\t    but actually got {result}-gc-safepointt",
                        flush=True,
                    )
                    raise SystemExit(1)
            resume_large_catalog()
            resume_filtered_route()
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
