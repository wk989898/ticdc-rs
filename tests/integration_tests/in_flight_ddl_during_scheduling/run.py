#
# This test verifies that moving a dispatcher/merge a dispatcher during an in-flight multi-table DDL barrier
# does not cause the moved dispatcher to miss the DDL, and that the recreated dispatcher starts
# from (blockTs-1) with skipDMLAsStartTs enabled.

from pathlib import Path
import time

from harness import Case
from sql import cdc_tables, connect, endpoint


def main():
    with Case(__file__) as case:
        db_name = "ddl_move"
        table_1 = "t1"
        table_2 = "t2"
        table_1_new = "t1_new"
        table_2_new = "t2_new"
        changefeed_id = "test"

        def deployDiffConfig():
            Path(f"{case.work}/diff_config.toml").write_text(
                f'check-thread-count = 4\nexport-fix-sql = true\ncheck-struct-only = false\n\n[task]\n    output-dir = "{case.work}/sync_diff/output"\n    source-instances = ["mysql1"]\n    target-instance = "tidb0"\n    target-check-tables = ["{db_name}.*"]\n\n[data-sources]\n[data-sources.mysql1]\n    host = "127.0.0.1"\n    port = 4000\n    user = "root"\n    password = ""\n\n[data-sources.tidb0]\n    host = "127.0.0.1"\n    port = 3306\n    user = "root"\n    password = ""\n'
            )

        def run():
            if case.sink != "mysql":
                print("only mysql sink is supported", flush=True)
                return
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            start_ts = case.timestamp()
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/scheduler/StopBalanceScheduler=return(true)"
            )
            case.server("--logsuffix", "0", "--addr", "127.0.0.1:8300")
            sink_uri = "mysql://root@127.0.0.1:3306/?max-txn-row=1"
            Path(f"{case.work}/changefeed.toml").write_text(
                "[scheduler]\nenable-table-across-nodes = true\nregion-threshold=1\nregion-count-per-span=10\n"
            )
            case.call(
                "do_retry",
                "5",
                "3",
                "cdc_cli_changefeed",
                "create",
                f"--start-ts={start_ts}",
                f"--sink-uri={sink_uri}",
                "-c",
                changefeed_id,
                f"--config={str(case.work) + '/changefeed.toml'}",
            )
            case.sql(f"DROP DATABASE IF EXISTS {db_name};")
            case.sql(f"CREATE DATABASE {db_name};")
            case.sql(f"CREATE DATABASE {db_name};", "DOWN")
            case.sql(f"CREATE TABLE {db_name}.{table_1} (id INT PRIMARY KEY, v INT);")
            case.sql(f"CREATE TABLE {db_name}.{table_2} (id INT PRIMARY KEY, v INT);")
            case.sql(f"INSERT INTO {db_name}.{table_1} VALUES (1, 1), (2, 2), (3, 3);")
            case.sql(f"INSERT INTO {db_name}.{table_2} VALUES (1, 10), (2, 20), (3, 30);")
            case.downstream_table(f"{db_name}.{table_1}", "60")
            case.downstream_table(f"{db_name}.{table_2}", "60")
            table_1_id = case.call("get_table_id", db_name, table_1, capture=True)
            # Restart node0 to enable failpoints:
            # - StopBalanceScheduler: keep the tables on node0 until we explicitly move them.
            # - BlockOrWaitBeforeWrite: block DDL writing on the table-trigger dispatcher.
            cdc_pid_0 = case.call("get_cdc_pid", case.env["CDC_HOST"], case.env["CDC_PORT"], capture=True)
            case.call("kill_cdc_pid", cdc_pid_0)
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/scheduler/StopBalanceScheduler=return(true);ticdc-rs/dispatcher/BlockOrWaitBeforeWrite=pause"
            )
            case.server("--logsuffix", "0-1", "--addr", "127.0.0.1:8300")
            case.call("check_coordinator_and_maintainer", "127.0.0.1:8300", changefeed_id, "60")
            # Start node1 for moving the table.
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.server("--logsuffix", "1", "--addr", "127.0.0.1:8301")
            # Execute a multi-table DDL to trigger the barrier and wait for the writer action.
            case.sql(
                f"RENAME TABLE {db_name}.{table_1} TO {db_name}.{table_1_new}, {db_name}.{table_2} TO {db_name}.{table_2_new};"
            )
            case.wait_for(
                60,
                lambda: case.pipeline(
                    [
                        (("grep", "pending event get the action", f"{case.work}/cdc0-1.log"), {}),
                        (("grep", "-q", "innerAction=0"), {}),
                    ],
                    check=False,
                )
                == 0,
            )
            ddl_ts = case.pipeline(
                [
                    (("grep", "pending event get the action", f"{case.work}/cdc0-1.log"), {}),
                    (("grep", "innerAction=0"), {}),
                    (("head", "-n", "1"), {}),
                    (("grep", "-oE", "pendingEventCommitTs[^0-9]*[0-9]+"), {}),
                    (("head", "-n", "1"), {}),
                    (("grep", "-oE", "[0-9]+"), {}),
                ],
                capture=True,
                check=False,
            )
            if not ddl_ts:
                print("failed to extract DDL commitTs from logs", flush=True)
                raise SystemExit(1)
            print(f"ddl_ts: {ddl_ts}", flush=True)
            expected_start_ts = int(ddl_ts) - 1
            time.sleep(15)
            case.call("move_table_with_retry", "127.0.0.1:8301", table_1_id, changefeed_id, "10")
            # The moved dispatcher must start from (ddl_ts - 1) and enable skipDMLAsStartTs.
            case.wait_for(
                60,
                lambda: case.pipeline(
                    [
                        (("grep", "new dispatcher created", f"{case.work}/cdc1.log"), {}),
                        (("grep", "-q", f"tableID: {table_1_id}"), {}),
                    ],
                    check=False,
                )
                == 0,
            )
            dispatcher_line = case.pipeline(
                [
                    (("grep", "new dispatcher created", f"{case.work}/cdc1.log"), {}),
                    (("grep", f"tableID: {table_1_id}"), {}),
                    (("tail", "-n", "1"), {}),
                ],
                capture=True,
            )
            dispatcher_start_ts = case.pipeline(
                [
                    (("echo", dispatcher_line), {}),
                    (("grep", "-oE", "startTs[^0-9]*[0-9]+"), {}),
                    (("tail", "-n", "1"), {}),
                    (("grep", "-oE", "[0-9]+"), {}),
                ],
                capture=True,
                check=False,
            )
            dispatcher_skip_dml = case.pipeline(
                [
                    (("echo", dispatcher_line), {}),
                    (("grep", "-oE", "skipDMLAsStartTs[^a-zA-Z]*(true|false)"), {}),
                    (("tail", "-n", "1"), {}),
                    (("grep", "-oE", "(true|false)"), {}),
                    (("tail", "-n", "1"), {}),
                ],
                capture=True,
                check=False,
            )
            if int(dispatcher_start_ts) != expected_start_ts:
                print(
                    f"unexpected dispatcher startTs, got: {dispatcher_start_ts}, want: {expected_start_ts}", flush=True
                )
                raise SystemExit(1)
            if dispatcher_skip_dml != "true":
                print(f"unexpected skipDMLAsStartTs, got: {dispatcher_skip_dml}, want: true", flush=True)
                raise SystemExit(1)
            cdc_pid_0 = case.call("get_cdc_pid", "127.0.0.1", "8300", capture=True)
            case.call("kill_cdc_pid", cdc_pid_0)
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.server("--logsuffix", "0-2", "--addr", "127.0.0.1:8300")
            # Wait for DDL to finish downstream.
            case.downstream_table(f"{db_name}.{table_1_new}", "120")
            case.downstream_table(f"{db_name}.{table_2_new}", "120")
            case.call(
                "check_table_not_exists",
                f"{db_name}.{table_1}",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
                "120",
            )
            case.call(
                "check_table_not_exists",
                f"{db_name}.{table_2}",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
                "120",
            )
            # Verify DML after DDL is replicated correctly.
            case.sql(f"INSERT INTO {db_name}.{table_1_new} VALUES (4, 4);")
            case.sql(f"UPDATE {db_name}.{table_1_new} SET v = v + 1 WHERE id = 1;")
            case.sql(f"INSERT INTO {db_name}.{table_2_new} VALUES (4, 40);")
            case.wait_for(
                60,
                lambda: case.pipeline(
                    [
                        (
                            (
                                "mysql",
                                f"-h{case.env['DOWN_TIDB_HOST']}",
                                f"-P{case.env['DOWN_TIDB_PORT']}",
                                "-uroot",
                                "-N",
                                "-s",
                                "-e",
                                f"SELECT v FROM {db_name}.{table_1_new} WHERE id=1",
                            ),
                            {},
                        ),
                        (("grep", "-q", "^2$"), {}),
                    ],
                    check=False,
                )
                == 0,
            )
            case.wait_for(
                60,
                lambda: case.pipeline(
                    [
                        (
                            (
                                "mysql",
                                f"-h{case.env['DOWN_TIDB_HOST']}",
                                f"-P{case.env['DOWN_TIDB_PORT']}",
                                "-uroot",
                                "-N",
                                "-s",
                                "-e",
                                f"SELECT COUNT(*) FROM {db_name}.{table_1_new}",
                            ),
                            {},
                        ),
                        (("grep", "-q", "^4$"), {}),
                    ],
                    check=False,
                )
                == 0,
            )
            case.wait_for(
                60,
                lambda: case.pipeline(
                    [
                        (
                            (
                                "mysql",
                                f"-h{case.env['DOWN_TIDB_HOST']}",
                                f"-P{case.env['DOWN_TIDB_PORT']}",
                                "-uroot",
                                "-N",
                                "-s",
                                "-e",
                                f"SELECT COUNT(*) FROM {db_name}.{table_2_new}",
                            ),
                            {},
                        ),
                        (("grep", "-q", "^4$"), {}),
                    ],
                    check=False,
                )
                == 0,
            )
            # Merge the split table when a single-table DDL is in-flight.
            # The merged dispatcher must start from (ddl_ts - 1) and enable skipDMLAsStartTs to safely replay the DDL at ddl_ts.
            case.sql(f"SPLIT TABLE {db_name}.{table_1_new} BETWEEN (1) AND (100000) REGIONS 20;")
            case.call("split_table_with_retry", table_1_id, changefeed_id, "10")
            case.call("query_dispatcher_count", "127.0.0.1:8300", changefeed_id, "3", "100", "ge")
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/dispatcher/BlockOrWaitBeforeWrite=pause;ticdc-rs/dispatcher/BlockOrWaitBeforePass=pause"
            )
            case.server("--logsuffix", "2", "--addr", "127.0.0.1:8302")
            time.sleep(15)
            case.call("move_split_table_with_retry", "127.0.0.1:8302", table_1_id, changefeed_id, "10")
            merge_log = f"{case.work}/cdc2.log"
            case.call("touch", merge_log)
            merge_log_offset = case.pipeline([(("wc", "-l"), {"input": merge_log})], capture=True)
            case.sql(f"ALTER TABLE {db_name}.{table_1_new} ADD COLUMN c_merge INT DEFAULT 0;")
            case.wait_for(
                60,
                lambda: case.pipeline(
                    [
                        (("tail", "-n", f"+{int(merge_log_offset) + 1}", merge_log), {}),
                        (("grep", "-q", "pending event get the action"), {}),
                    ],
                    check=False,
                )
                == 0,
            )
            ddl_merge_ts = case.pipeline(
                [
                    (("tail", "-n", f"+{int(merge_log_offset) + 1}", merge_log), {}),
                    (("grep", "pending event get the action"), {}),
                    (("head", "-n", "1"), {}),
                    (("grep", "-oE", "pendingEventCommitTs[^0-9]*[0-9]+"), {}),
                    (("head", "-n", "1"), {}),
                    (("grep", "-oE", "[0-9]+"), {}),
                ],
                capture=True,
                check=False,
            )
            if not ddl_merge_ts:
                print("failed to extract DDL commitTs for merge from logs", flush=True)
                raise SystemExit(1)
            expected_merge_start_ts = int(ddl_merge_ts) - 1
            case.call("merge_table_with_retry", table_1_id, changefeed_id, "10")
            case.wait_for(
                60,
                lambda: case.call(
                    "grep",
                    "-Eq",
                    f"merge dispatcher uses pending block event to calculate start ts.*pendingCommitTs[^0-9]*{ddl_merge_ts}",
                    merge_log,
                    check=False,
                )
                == 0,
                interval=2,
            )
            merge_line = case.pipeline(
                [
                    (("grep", "merge dispatcher uses pending block event to calculate start ts", merge_log), {}),
                    (("grep", "-E", f"pendingCommitTs[^0-9]*{ddl_merge_ts}"), {}),
                    (("tail", "-n", "1"), {}),
                ],
                capture=True,
                check=False,
            )
            if not merge_line:
                print("failed to find merge startTs decision log line", flush=True)
                raise SystemExit(1)
            merge_start_ts = case.pipeline(
                [
                    (("echo", merge_line), {}),
                    (("grep", "-oE", "startTs[^0-9]*[0-9]+"), {}),
                    (("tail", "-n", "1"), {}),
                    (("grep", "-oE", "[0-9]+"), {}),
                ],
                capture=True,
                check=False,
            )
            merge_pending_is_syncpoint = case.pipeline(
                [
                    (("echo", merge_line), {}),
                    (("grep", "-oE", "pendingIsSyncPoint[^a-zA-Z]*(true|false)"), {}),
                    (("tail", "-n", "1"), {}),
                    (("grep", "-oE", "(true|false)"), {}),
                    (("tail", "-n", "1"), {}),
                ],
                capture=True,
                check=False,
            )
            merge_skip_dml = case.pipeline(
                [
                    (("echo", merge_line), {}),
                    (("grep", "-oE", "skipDMLAsStartTs[^a-zA-Z]*(true|false)"), {}),
                    (("tail", "-n", "1"), {}),
                    (("grep", "-oE", "(true|false)"), {}),
                    (("tail", "-n", "1"), {}),
                ],
                capture=True,
                check=False,
            )
            if int(merge_start_ts) != expected_merge_start_ts:
                print(
                    f"unexpected merged dispatcher startTs, got: {merge_start_ts}, want: {expected_merge_start_ts}",
                    flush=True,
                )
                raise SystemExit(1)
            if merge_pending_is_syncpoint != "false":
                print(f"unexpected pendingIsSyncPoint, got: {merge_pending_is_syncpoint}, want: false", flush=True)
                raise SystemExit(1)
            if merge_skip_dml != "true":
                print(f"unexpected merged dispatcher skipDMLAsStartTs, got: {merge_skip_dml}, want: true", flush=True)
                raise SystemExit(1)
            cdc_pid_2 = case.call("get_cdc_pid", "127.0.0.1", "8302", capture=True)
            case.call("kill_cdc_pid", cdc_pid_2)
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.server("--logsuffix", "2-1", "--addr", "127.0.0.1:8302")
            case.wait_for(
                120,
                lambda: case.pipeline(
                    [
                        (
                            (
                                "mysql",
                                f"-h{case.env['DOWN_TIDB_HOST']}",
                                f"-P{case.env['DOWN_TIDB_PORT']}",
                                "-uroot",
                                "-N",
                                "-s",
                                "-e",
                                f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{db_name}' AND table_name='{table_1_new}' AND column_name='c_merge';",
                            ),
                            {},
                        ),
                        (("grep", "-q", "^1$"), {}),
                    ],
                    check=False,
                )
                == 0,
            )
            deployDiffConfig()
            case.compare(f"{case.work}/diff_config.toml", "60")
            with connect(*endpoint("DOWN")) as down:
                metadata = cdc_tables(down)
            if metadata != {"ddl_ts_v1"}:
                raise AssertionError(f"unexpected metadata after DDL merge: {metadata}")
            print(f"verified DDL merge at {ddl_merge_ts} with only ddl_ts_v1", flush=True)
            case.call("rm", "-f", f"{case.work}/diff_config.toml")
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
