import time

from harness import Case


def main():
    with Case(__file__) as case:
        db_name = "ddl_default_current_timestamp"
        time_zone = "Asia/Shanghai"

        if case.sink != "mysql":
            print(f"[{time.strftime('%c')}] <<<<<< skip test case {case.name} for {case.sink} >>>>>>", flush=True)
            return
        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        start_ts = case.timestamp()
        # Force a single session and skip set/reset for targeted DDLs to simulate leakage.
        case.env["TICDC_RS_FAILPOINTS"] = (
            'ticdc-rs/sql/MySQLSinkForceSingleConnection=return(true);ticdc-rs/sql/MySQLSinkSkipResetSessionTimestampAfterDDL=return("c2");ticdc-rs/sql/MySQLSinkSkipSetSessionTimestamp=return("d2")'
        )
        case.server("--config", f"{case.directory}/conf/server.toml")
        sink_uri = "mysql://normal:123456@127.0.0.1:3306/?time-zone=Asia%2FShanghai"
        case.call("cdc_cli_changefeed", "create", f"--start-ts={start_ts}", f"--sink-uri={sink_uri}")
        case.sql(f"DROP DATABASE IF EXISTS {db_name};")
        case.sql(f"CREATE DATABASE {db_name};")
        case.sql(f"CREATE TABLE {db_name}.t (id int primary key, v int);")
        case.sql(f"INSERT INTO {db_name}.t VALUES (1, 10), (2, 20), (3, 30);")
        case.sql(f"UPDATE {db_name}.t SET v = v + 1 WHERE id = 2;")
        case.sql(f"INSERT INTO {db_name}.t VALUES (4, 40);")
        case.sql(
            f"SET time_zone = '{time_zone}'; SET @@timestamp = 1000000000.123456; ALTER TABLE {db_name}.t ADD COLUMN c DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6);"
        )
        case.sql(
            f"SET time_zone = '{time_zone}'; SET @@timestamp = 1000000001.654321; INSERT INTO {db_name}.t (id, v) VALUES (5, 50);"
        )
        case.sql(f"INSERT INTO {db_name}.t (id, v, c) VALUES (6, 60, '2001-09-09 01:46:40.123456');")
        case.sql(
            f"SET time_zone = '{time_zone}'; SET @@timestamp = 1000000002.789012; UPDATE {db_name}.t SET v = v + 1, c = CURRENT_TIMESTAMP(6) WHERE id = 1;"
        )
        case.sql(
            f"SET time_zone = '{time_zone}'; SET @@timestamp = 1000000003.111111; UPDATE {db_name}.t SET c = DEFAULT WHERE id = 2;"
        )
        case.sql(f"DELETE FROM {db_name}.t WHERE id = 4;")
        case.compare("conf/diff_config.toml", "120")
        case.sql(f"DROP TABLE IF EXISTS {db_name}.t_fp;")
        case.sql(f"CREATE TABLE {db_name}.t_fp (id int primary key, v int);")
        case.sql(f"INSERT INTO {db_name}.t_fp VALUES (1, 10), (2, 20);")
        case.sql(
            f"SET time_zone = '{time_zone}'; SET @@timestamp = 1000000000.123456; ALTER TABLE {db_name}.t_fp ADD COLUMN c2 DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6);"
        )
        expected_ts = "2001-09-09 09:46:40.123456"
        down_c2 = ""
        for i in range(1, 30 + 1):
            down_c2 = case.pipeline(
                [
                    (
                        (
                            "mysql",
                            "-uroot",
                            f"-h{case.env['DOWN_TIDB_HOST']}",
                            f"-P{case.env['DOWN_TIDB_PORT']}",
                            "--default-character-set",
                            "utf8mb4",
                            f"--init-command=set time_zone='{time_zone}'",
                            "-Nse",
                            f"SELECT c2 FROM {db_name}.t_fp WHERE id=1;",
                        ),
                        {"stderr": "/dev/null"},
                    )
                ],
                capture=True,
                check=False,
            )
            if down_c2 == expected_ts:
                break
            time.sleep(2)
        if down_c2 != expected_ts:
            print(f"downstream c2 mismatch: expected {expected_ts}, got {down_c2}", flush=True)
            raise SystemExit(1)
        case.sql(
            f"SET time_zone = '{time_zone}'; SET @@timestamp = 1000000001.654321; ALTER TABLE {db_name}.t_fp ADD COLUMN d2 DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6);"
        )
        # d2 skips setting the source timestamp on this session. Its stored
        # value must reflect the reset clock even if c2's timestamp leaked.
        d2_upstream_ts = "2001-09-09 09:46:41.654321"
        for _ in range(30):
            down_d2 = case.pipeline(
                [
                    (
                        (
                            "mysql",
                            "-uroot",
                            f"-h{case.env['DOWN_TIDB_HOST']}",
                            f"-P{case.env['DOWN_TIDB_PORT']}",
                            "--default-character-set",
                            "utf8mb4",
                            f"--init-command=set time_zone='{time_zone}'",
                            "-Nse",
                            f"SELECT d2 FROM {db_name}.t_fp WHERE id=1;",
                        ),
                        {"stderr": "/dev/null"},
                    )
                ],
                capture=True,
                check=False,
            )
            if down_d2 and down_d2 not in ("NULL", expected_ts, d2_upstream_ts):
                break
            time.sleep(2)
        else:
            raise AssertionError(
                f"expected a reset timestamp for d2, got {down_d2!r} "
                f"(prior timestamp {expected_ts}, source timestamp {d2_upstream_ts})"
            )
        print(f"verified downstream d2 after timestamp reset: {down_d2}", flush=True)
        case.env["TICDC_RS_FAILPOINTS"] = ""
        case.call("cleanup_process", case.binary)
        # Start a redo-backed changefeed and block downstream DDL/DML execution so the
        # following DDL must be applied by `cdc redo apply`.
        redo_start_ts = case.timestamp()
        case.env["TICDC_RS_FAILPOINTS"] = (
            'ticdc-rs/sql/MySQLSinkHangLongTime=return(true);ticdc-rs/sql/MySQLSinkExecDDLDelay=return("3600")'
        )
        case.server("--config", f"{case.directory}/conf/server.toml", "--logsuffix", "redo")
        case.call(
            "cdc_cli_changefeed",
            "create",
            f"--start-ts={redo_start_ts}",
            f"--sink-uri={sink_uri}",
            f"--config={str(case.directory) + '/conf/changefeed.toml'}",
            "-c",
            "test",
        )
        case.sql(
            f"SET time_zone = '{time_zone}'; SET @@timestamp = 1000000004.222222; ALTER TABLE {db_name}.t_fp ADD COLUMN redo_c DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6);"
        )
        storage_path = f"file://{case.work}/redo"
        tmp_download_path = f"{case.work}/cdc_data/redo/test"
        current_tso = case.timestamp()
        case.retry(100, "check_redo_resolved_ts", "test", current_tso, storage_path, f"{tmp_download_path}/meta")
        case.env["TICDC_RS_FAILPOINTS"] = ""
        case.call("cleanup_process", case.binary)
        down_redo_col_count = case.call(
            "mysql",
            "-uroot",
            f"-h{case.env['DOWN_TIDB_HOST']}",
            f"-P{case.env['DOWN_TIDB_PORT']}",
            "--default-character-set",
            "utf8mb4",
            "-Nse",
            f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{db_name}' AND table_name='t_fp' AND column_name='redo_c';",
            capture=True,
        )
        if down_redo_col_count != "0":
            print("downstream redo_c should not exist before redo apply", flush=True)
            raise SystemExit(1)
        # Redo apply runs in a new process, so set TZ explicitly to match the sink URI.
        case.pipeline(
            [
                (
                    (
                        "cdc",
                        "redo",
                        "apply",
                        "--log-level",
                        "debug",
                        f"--tmp-dir={str(tmp_download_path) + '/apply'}",
                        f"--storage={storage_path}",
                        f"--sink-uri={sink_uri}",
                    ),
                    {"output": (f"{case.work}/cdc_redo.log", "wb"), "env": {"TZ": str(time_zone)}},
                )
            ]
        )
        redo_expected_ts = "2001-09-09 09:46:44.222222"
        down_redo_c = ""
        for i in range(1, 30 + 1):
            down_redo_c = case.pipeline(
                [
                    (
                        (
                            "mysql",
                            "-uroot",
                            f"-h{case.env['DOWN_TIDB_HOST']}",
                            f"-P{case.env['DOWN_TIDB_PORT']}",
                            "--default-character-set",
                            "utf8mb4",
                            f"--init-command=set time_zone='{time_zone}'",
                            "-Nse",
                            f"SELECT redo_c FROM {db_name}.t_fp WHERE id=1;",
                        ),
                        {"stderr": "/dev/null"},
                    )
                ],
                capture=True,
                check=False,
            )
            if down_redo_c == redo_expected_ts:
                break
            time.sleep(2)
        if down_redo_c != redo_expected_ts:
            print(f"redo apply should set redo_c to {redo_expected_ts}, got {down_redo_c}", flush=True)
            raise SystemExit(1)
        case.call("check_logs_contains", case.work, "Skip setting session timestamp due to failpoint")
        case.call(
            "check_logs_contains", case.work, "Skip resetting session timestamp after DDL execution due to failpoint"
        )
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
