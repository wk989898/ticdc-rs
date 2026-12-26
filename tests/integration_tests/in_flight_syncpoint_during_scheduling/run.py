#
# This test verifies that moving a dispatcher/merging a dispatcher during an in-flight syncpoint does not
# restart the dispatcher from (syncpoint_ts - 1). Otherwise, the dispatcher may re-scan and
# re-apply events with commitTs <= syncpoint_ts while the table-trigger dispatcher is writing
# the syncpoint, which can break the snapshot consistency semantics.

from pathlib import Path
import time

from cdc_api import Client
from harness import Case
from sql import cdc_tables, connect, endpoint, rows


def check_merge_snapshot(side, snapshot):
    # Two identical empty snapshots would pass sync_diff without exercising
    # the rows whose dispatcher is being merged.
    with connect(*endpoint(side)) as connection:
        rows(connection, "SET @@tidb_snapshot=%s", (str(snapshot),))
        actual = rows(connection, "SELECT id, v FROM sp_move.t_merge ORDER BY id")
    if actual != ((1, 1), (2, 2), (3, 3)):
        raise AssertionError(f"unexpected {side} merge rows at {snapshot}: {actual}")


def wait_for_syncpoint(case, changefeed_id, primary_ts):
    # The failpoint can block the first syncpoint before its table exists.
    # Check both creation and publication within the same retry budget.
    with connect(*endpoint("DOWN")) as down:
        secondary_ts = None

        def published():
            nonlocal secondary_ts
            if not rows(down, "SELECT 1 FROM information_schema.tables "
                              "WHERE table_schema='tidb_cdc' AND table_name='syncpoint_v1'"):
                return False
            mapping = rows(down, "SELECT secondary_ts FROM tidb_cdc.syncpoint_v1 "
                                 "WHERE changefeed=%s AND primary_ts=%s",
                           (f"default/{changefeed_id}", primary_ts))
            if not mapping:
                return False
            ((secondary_ts,),) = mapping
            if not secondary_ts or not secondary_ts.isdecimal() or int(secondary_ts) == 0:
                raise AssertionError(f"invalid secondary timestamp for syncpoint {primary_ts}")
            return True

        case.wait_for(120, published)
        return secondary_ts


def main():
    with Case(__file__) as case:
        i = ""
        db_name = "sp_move"
        table_name = "t"
        merge_table_name = "t_merge"
        changefeed_id = "test"
        dml_pid = "0"

        def deployConfig(*args):
            case.pipeline(
                [
                    (
                        ("cat", f"{case.directory}/conf/diff_config_part1.toml"),
                        {"output": (f"{case.directory}/conf/diff_config.toml", "wb")},
                    )
                ]
            )
            case.call(
                "sed",
                "-i",
                f's#output-dir = "/tmp/tidb_cdc_test/in_flight_syncpoint_during_scheduling/sync_diff/output"#output-dir = "{case.work}/sync_diff/output"#g',
                f"{case.directory}/conf/diff_config.toml",
            )
            case.pipeline(
                [(("echo", f'snapshot = "{args[0]}"'), {"output": (f"{case.directory}/conf/diff_config.toml", "ab")})]
            )
            case.pipeline(
                [
                    (
                        ("cat", f"{case.directory}/conf/diff_config_part2.toml"),
                        {"output": (f"{case.directory}/conf/diff_config.toml", "ab")},
                    )
                ]
            )
            case.pipeline(
                [(("echo", f'snapshot = "{args[1]}"'), {"output": (f"{case.directory}/conf/diff_config.toml", "ab")})]
            )

        def run():
            nonlocal dml_pid, i
            if case.sink != "mysql":
                print("only mysql sink supports syncpoint record", flush=True)
                return
            # TODO tenfyzhong 2026-02-26 16:17:25 Need to be compatible with next gen mode
            if (case.env.get("NEXT_GEN", "") or "0") == "1":
                return
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            start_ts = case.timestamp()
            case.server("--logsuffix", "0", "--addr", "127.0.0.1:8300")
            sink_uri = "mysql://root@127.0.0.1:3306/?max-txn-row=1"
            Path(f"{case.work}/changefeed_scheduler.toml").write_text(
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
                f"--config={str(case.work) + '/changefeed_scheduler.toml'}",
            )
            case.sql(f"DROP DATABASE IF EXISTS {db_name};")
            case.sql(f"CREATE DATABASE {db_name};")
            case.sql(f"CREATE DATABASE {db_name};", "DOWN")
            case.sql(f"CREATE TABLE {db_name}.{table_name} (id INT PRIMARY KEY, v INT);")
            case.sql(f"INSERT INTO {db_name}.{table_name} VALUES (1, 1), (2, 2), (3, 3);")
            case.downstream_table(f"{db_name}.{table_name}", "60")
            # Prepare a split table for merge test. It should be blocked by syncpoint together with other tables.
            case.sql(f"CREATE TABLE {db_name}.{merge_table_name} (id INT PRIMARY KEY, v INT);")
            case.sql(f"INSERT INTO {db_name}.{merge_table_name} VALUES (1, 1), (2, 2), (3, 3);")
            seed_ts = int(case.timestamp())
            case.downstream_table(f"{db_name}.{merge_table_name}", "60")
            merge_table_id = case.call("get_table_id", db_name, merge_table_name, capture=True)
            case.sql(f"SPLIT TABLE {db_name}.{merge_table_name} BETWEEN (1) AND (100000) REGIONS 20;")
            case.call("split_table_with_retry", merge_table_id, changefeed_id, "10")
            case.call("query_dispatcher_count", "127.0.0.1:8300", changefeed_id, "3", "100", "ge")
            # The first syncpoint is aligned to the checkpoint at resume.
            # Seeing the table alone doesn't guarantee it includes the insert.
            api = Client()
            case.wait_for(
                60,
                lambda: int(api.request("GET", f"/changefeeds/{changefeed_id}")["checkpoint_ts"]) >= seed_ts,
                interval=1,
            )
            print(f"merge seed ts: {seed_ts}", flush=True)
            # Restart node1 to enable failpoints:
            # - StopBalanceScheduler: keep the table on node1 until we explicitly move it.
            # - BlockOrWaitBeforeWrite: block syncpoint writing on the table-trigger dispatcher.
            cdc_pid_1 = case.call("get_cdc_pid", case.env["CDC_HOST"], case.env["CDC_PORT"], capture=True)
            case.call("kill_cdc_pid", cdc_pid_1)
            case.call("cleanup_process", case.binary)
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/scheduler/StopBalanceScheduler=return(true);ticdc-rs/dispatcher/BlockOrWaitBeforeWrite=pause"
            )
            case.server("--logsuffix", "0-1", "--addr", "127.0.0.1:8300")
            case.call("check_coordinator_and_maintainer", "127.0.0.1:8300", changefeed_id, "60")
            case.call("cdc_cli_changefeed", "pause", f"--changefeed-id={changefeed_id}")
            time.sleep(2)
            case.call(
                "cdc_cli_changefeed",
                "update",
                f"--config={str(case.directory) + '/conf/changefeed.toml'}",
                f"--changefeed-id={changefeed_id}",
                "--no-confirm",
            )
            case.call("cdc_cli_changefeed", "resume", f"--changefeed-id={changefeed_id}")
            # Keep generating DML until a syncpoint is triggered.
            i = "10"

            def run_background_1():
                nonlocal i
                while 0 == 0:
                    case.sql(
                        f"INSERT INTO {db_name}.{table_name} (id, v) VALUES ({i}, {i}) ON DUPLICATE KEY UPDATE v = v + 1;"
                    )
                    i = int(i) + 1
                    time.sleep(1)

            last_process = case.background(run_background_1)
            dml_pid = last_process.pid
            # Wait for the table-trigger dispatcher to receive a syncpoint event and extract its commitTs.
            case.wait_for(
                60,
                lambda: case.call(
                    "grep", "-q", "dispatcher receive sync point event", f"{case.work}/cdc0-1.log", check=False
                )
                == 0,
            )
            syncpoint_ts = case.pipeline(
                [
                    (("grep", "dispatcher receive sync point event", f"{case.work}/cdc0-1.log"), {}),
                    (("head", "-n", "1"), {}),
                    (("grep", "-oE", "commitTs[^0-9]*[0-9]+"), {}),
                    (("head", "-n", "1"), {}),
                    (("grep", "-oE", "[0-9]+"), {}),
                ],
                capture=True,
                check=False,
            )
            if not syncpoint_ts:
                print("failed to extract syncpoint commitTs from logs", flush=True)
                raise SystemExit(1)
            print(f"syncpoint_ts: {syncpoint_ts}", flush=True)
            if int(syncpoint_ts) < seed_ts:
                raise AssertionError(f"syncpoint {syncpoint_ts} precedes merge seed {seed_ts}")
            # Ensure the table-trigger dispatcher has received the maintainer action to start writing this syncpoint.
            case.wait_for(
                60,
                lambda: case.pipeline(
                    [
                        (("grep", "pending event get the action", f"{case.work}/cdc0-1.log"), {}),
                        (
                            (
                                "grep",
                                "-Eq",
                                f"(pendingEventCommitTs[^0-9]*{syncpoint_ts}.*innerAction=0|innerAction=0.*pendingEventCommitTs[^0-9]*{syncpoint_ts})",
                            ),
                            {},
                        ),
                    ],
                    check=False,
                )
                == 0,
            )
            # Let the resumed feed place the original dispatchers on node1.
            # Otherwise the move to node2 can be a no-op that reads a pre-syncpoint startTs.
            case.env["TICDC_RS_FAILPOINTS"] = "ticdc-rs/scheduler/StopBalanceScheduler=return(true)"
            case.server("--logsuffix", "1", "--addr", "127.0.0.1:8301")
            # Merge the split table while the syncpoint is pending.
            case.call("merge_table_with_retry", merge_table_id, changefeed_id, "10")
            # The merge task runs in the dispatcher manager that owns the source split spans.
            # After node2 joins, those spans may be scheduled to any CDC node.
            case.wait_for(
                60,
                lambda: case.pipeline(
                    [
                        (
                            (
                                "grep",
                                "merge dispatcher uses pending block event to calculate start ts",
                                *case.glob(f"{case.work}/cdc*.log"),
                            ),
                            {},
                        ),
                        (("grep", "-Eq", f"pendingCommitTs[^0-9]*{syncpoint_ts}"), {}),
                    ],
                    check=False,
                )
                == 0,
                interval=2,
            )
            merge_line = case.pipeline(
                [
                    (
                        (
                            "grep",
                            "merge dispatcher uses pending block event to calculate start ts",
                            *case.glob(f"{case.work}/cdc*.log"),
                        ),
                        {},
                    ),
                    (("grep", "-E", f"pendingCommitTs[^0-9]*{syncpoint_ts}"), {}),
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
            if merge_start_ts != syncpoint_ts:
                print(f"unexpected merged dispatcher startTs, got: {merge_start_ts}, want: {syncpoint_ts}", flush=True)
                raise SystemExit(1)
            if merge_pending_is_syncpoint != "true":
                print(f"unexpected pendingIsSyncPoint, got: {merge_pending_is_syncpoint}, want: true", flush=True)
                raise SystemExit(1)
            case.call("kill", dml_pid, check=False)
            case.wait(dml_pid, check=False)
            time.sleep(15)
            table_id = case.call("get_table_id", db_name, table_name, capture=True)
            case.call("move_table_with_retry", "127.0.0.1:8301", table_id, changefeed_id, "10")
            # The moved dispatcher must not start from (syncpoint_ts-1), otherwise it may replay events with commitTs <= syncpoint_ts.
            case.wait_for(
                30,
                lambda: case.pipeline(
                    [
                        (("grep", "new dispatcher created", f"{case.work}/cdc1.log"), {}),
                        (("grep", "-q", f"tableID: {table_id}"), {}),
                    ],
                    check=False,
                )
                == 0,
            )
            dispatcher_start_ts = case.pipeline(
                [
                    (("grep", "new dispatcher created", f"{case.work}/cdc1.log"), {}),
                    (("grep", f"tableID: {table_id}"), {}),
                    (("tail", "-n", "1"), {}),
                    (("grep", "-oE", "startTs[^0-9]*[0-9]+"), {}),
                    (("tail", "-n", "1"), {}),
                    (("grep", "-oE", "[0-9]+"), {}),
                ],
                capture=True,
                check=False,
            )
            if int(dispatcher_start_ts) < int(syncpoint_ts):
                print(f"unexpected dispatcher startTs, got: {dispatcher_start_ts}, want >= {syncpoint_ts}", flush=True)
                raise SystemExit(1)
            # Restart node0 to disable BlockOrWaitBeforeWrite, so the pending syncpoint can be written downstream.
            cdc_pid_0 = case.call("get_cdc_pid", case.env["CDC_HOST"], case.env["CDC_PORT"], capture=True)
            case.call("kill_cdc_pid", cdc_pid_0)
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/scheduler/StopBalanceScheduler=return(true)"
            )
            case.server("--logsuffix", "0-2", "--addr", "127.0.0.1:8300")
            secondary_ts = wait_for_syncpoint(case, changefeed_id, syncpoint_ts)
            print(f"secondary_ts: {secondary_ts}", flush=True)
            check_merge_snapshot("UP", syncpoint_ts)
            check_merge_snapshot("DOWN", secondary_ts)
            with connect(*endpoint("DOWN")) as down:
                metadata = cdc_tables(down)
            if metadata != {"ddl_ts_v1", "syncpoint_v1"}:
                raise AssertionError(f"unexpected metadata after syncpoint merge: {metadata}")
            print(f"verified syncpoint merge at {syncpoint_ts} with only ddl_ts_v1 and syncpoint_v1", flush=True)
            deployConfig(syncpoint_ts, secondary_ts)
            case.compare("conf/diff_config.toml", "120")
            case.call("rm", "-f", f"{case.directory}/conf/diff_config.toml")
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
