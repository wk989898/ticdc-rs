# This test case mixes heavy DML traffic, random DDLs and CDC failover.
# Compared with fail_over_ddl_mix, this version randomly injects
# MySQLSinkExecDDLDelay failpoints (1~20s) and performs occasional CDC restarts
# while verifying data consistency at the end.

import mixed_dml
import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        ddl_pid = ""
        dml_pids = ""
        failover_pid = ""
        i = ""
        table_name = ""
        test_duration = case.env.get("TEST_DURATION", "") or "300"

        def start_cdc_instance(logsuffix, addr):

            case.env["TICDC_RS_FAILPOINTS"] = str(
                f'ticdc-rs/sql/MySQLSinkExecDDLDelay=return("{int(random.randrange(32768)) % 5 + 1}")'
            )
            case.server("--logsuffix", logsuffix, "--addr", addr)

        def prepare(*args):
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            start_ts = case.timestamp()
            start_cdc_instance("0", "127.0.0.1:8300")
            start_cdc_instance("1", "127.0.0.1:8301")
            sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
            case.call(
                "do_retry",
                "5",
                "3",
                "cdc_cli_changefeed",
                "create",
                f"--start-ts={start_ts}",
                f"--sink-uri={sink_uri}",
                "-c",
                "test",
                f"--config={str(case.directory) + '/conf/' + str(args[0]) + '.toml'}",
            )

        def create_tables():
            nonlocal i
            for i in range(1, 6):
                print(f"Creating table table_{i}...", flush=True)
                case.sql(
                    f"CREATE TABLE IF NOT EXISTS test.table_{i} (id INT AUTO_INCREMENT PRIMARY KEY, data VARCHAR(255));"
                )

        def execute_ddl_for_normal_tables():
            nonlocal table_name
            while 0 == 0:
                table_num = (int(random.randrange(32768)) % 5) + 1
                table_name = f"table_{table_num}"
                match str((int(random.randrange(32768)) % 3)):
                    case "0":
                        print(f"DDL: Dropping and recreating {table_name}...", flush=True)
                        case.sql(f"DROP TABLE IF EXISTS test.{table_name};")
                        time.sleep(0.5)
                        case.sql(
                            f"CREATE TABLE IF NOT EXISTS test.{table_name} (id INT AUTO_INCREMENT PRIMARY KEY, data VARCHAR(255));"
                        )
                    case "1":
                        print(f"DDL: Dropping and recovering {table_name}...", flush=True)
                        case.sql(f"DROP TABLE IF EXISTS test.{table_name};")
                        time.sleep(0.5)
                        case.sql(f"RECOVER TABLE test.{table_name};")
                    case "2":
                        print(f"DDL: Truncating {table_name}...", flush=True)
                        case.sql(f"TRUNCATE TABLE test.{table_name};")
                time.sleep(10)

        def execute_dml(*args):
            nonlocal table_name
            table_name = f"table_{args[0]}"
            mixed_dml.execute(case, table_name, case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"])

        def random_failover_loop(duration):

            end_time = int(int(time.time())) + int(duration)
            restart_round = "0"
            while int(int(time.time())) < int(end_time):
                time.sleep(float(((int(random.randrange(32768)) % 10) + 5)))
                if bool(((int(random.randrange(32768)) % 2) == 0)):
                    continue
                target_port = "8300"
                suffix = "0"
                if bool(((int(random.randrange(32768)) % 2) == 1)):
                    target_port = "8301"
                    suffix = "1"
                cdc_pid = case.call("get_cdc_pid", "127.0.0.1", target_port, capture=True)
                if bool(cdc_pid):
                    print(f"Failover: killing CDC on port {target_port}", flush=True)
                    case.call("kill_cdc_pid", cdc_pid)
                time.sleep(float(((int(random.randrange(32768)) % 5) + 3)))
                restart_round = int(restart_round) + 1
                start_cdc_instance(f"{suffix}-restart-{restart_round}", f"127.0.0.1:{target_port}")
                time.sleep(float(((int(random.randrange(32768)) % 5) + 3)))

        def stop_background_jobs(*args):
            for pid in (*args,):
                if bool(pid):
                    case.pipeline([(("kill", pid), {"stderr": "/dev/null"})], check=False)
                    case.wait(pid, check=False)

        def run_case():
            nonlocal ddl_pid, dml_pids, failover_pid, i
            if case.sink != "mysql":
                print("Skip test since MySQL sink is required for failpoint coverage", flush=True)
                return
            prepare("changefeed")
            create_tables()
            last_process = case.background(execute_ddl_for_normal_tables)
            ddl_pid = last_process.pid
            dml_pids = []
            for i in range(1, 6):
                last_process = case.background(execute_dml, i)
                dml_pids += [last_process.pid]
            last_process = case.background(random_failover_loop, test_duration)
            failover_pid = last_process.pid
            time.sleep(float(test_duration))
            stop_background_jobs(ddl_pid, *dml_pids)
            case.wait(failover_pid, check=False)
            time.sleep(30)
            case.compare("conf/diff_config.toml", "500")
            checkpoint1 = case.pipeline(
                [
                    (("cdc_cli_changefeed", "query", "-c", "test"), {"stderr": -2}),
                    (("jq", ".checkpoint_tso"), {}),
                ],
                capture=True,
            )
            for _ in range(1, 6 + 1):
                time.sleep(10)
                checkpoint2 = case.pipeline(
                    [
                        (("cdc_cli_changefeed", "query", "-c", "test"), {"stderr": -2}),
                        (("jq", ".checkpoint_tso"), {}),
                    ],
                    capture=True,
                )
                if int(checkpoint1) != int(checkpoint2):
                    break
            if int(checkpoint1) == int(checkpoint2):
                print("checkpoint is not changed", flush=True)
                raise SystemExit(1)
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.call("cleanup_process", case.binary)

        def main_with_consistent():
            nonlocal ddl_pid, dml_pids, failover_pid, i
            if case.sink != "mysql":
                print("Skip consistent test since MySQL sink is required for failpoint coverage", flush=True)
                return
            prepare("consistent_changefeed")
            create_tables()
            last_process = case.background(execute_ddl_for_normal_tables)
            ddl_pid = last_process.pid
            dml_pids = []
            for i in range(1, 6):
                last_process = case.background(execute_dml, i)
                dml_pids += [last_process.pid]
            last_process = case.background(random_failover_loop, test_duration)
            failover_pid = last_process.pid
            time.sleep(float(test_duration))
            stop_background_jobs(ddl_pid, *dml_pids)
            case.wait(failover_pid, check=False)
            # Wait to make sure replication catches up before checking redo progress.
            time.sleep(60)
            if bool((int(random.randrange(32768)) % 2)):
                # For rename table, modify column ddl, drop column, drop index and drop table ddl, the struct of table is wrong when appling snapshot.
                # see https://github.com/pingcap/tidb/issues/63464.
                # So we can't check sync_diff with snapshot.
                changefeed_id = "test"
                storage_path = f"file://{case.work}/redo"
                tmp_download_path = f"{case.work}/cdc_data/redo/{changefeed_id}"
                current_tso = case.timestamp()
                case.retry(
                    50, "check_redo_resolved_ts", changefeed_id, current_tso, storage_path, f"{tmp_download_path}/meta"
                )
                case.call("cleanup_process", case.binary)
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
                                "--sink-uri=mysql://normal:123456@127.0.0.1:3306/",
                            ),
                            {"output": (f"{case.work}/cdc_redo.log", "wb")},
                        )
                    ]
                )
                case.compare("conf/diff_config.toml", "300")
            else:
                time.sleep(30)
                case.compare("conf/diff_config.toml", "1000")
                case.call("cleanup_process", case.binary)

        run_case()
        mixed_dml.check_capture_logs(case, (0, 1))
        case.success()
        case.call("stop_tidb_cluster")
        main_with_consistent()
        mixed_dml.check_capture_logs(case, (0, 1))
        print(f"[{time.strftime('%c')}] <<<<<< run consistent test case {case.name} success! >>>>>>", flush=True)


if __name__ == "__main__":
    main()
