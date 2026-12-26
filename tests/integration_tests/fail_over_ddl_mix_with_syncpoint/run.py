# This test case is going to test the situation with dmls, ddls and random server down.
# The test case is as follows:
# 1. Start two ticdc-rs servers.
# 2. Create 10 tables. And then randomly exec the ddls:
#    such as: drop table, and then create table
#             drop table, and then recover table
#             truncate table
# 3. Simultaneously we exec the dmls, continues insert data to these 10 tables.
# 4. Besides, we enable the syncpoint.
# 5. Furthermore, we will randomly kill the ticdc-rs server, and then restart it.
# 6. We execute these threads for a time, and then check the data consistency between the upstream and downstream.

import mixed_dml
import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        ddl_pid = ""
        dml_pid_1 = ""
        dml_pid_2 = ""
        dml_pid_3 = ""
        dml_pid_4 = ""
        dml_pid_5 = ""
        _ = ""
        checkpoint1 = ""
        checkpoint2 = ""
        table_name = ""

        def prepare(*args):
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            # record tso before we create tables to skip the system table DDLs
            start_ts = case.timestamp()
            case.server("--logsuffix", "0", "--addr", "127.0.0.1:8300")
            case.server("--logsuffix", "1", "--addr", "127.0.0.1:8301")
            topic_name = f"ticdc-failover-ddl-test-mix-with-syncpoint-{random.randrange(32768)}"
            match str(case.sink):
                case "kafka":
                    sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=3"
                case "storage":
                    sink_uri = (
                        f"file://{case.work}/storage_test/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                    )
                case "pulsar":
                    case.call("run_pulsar_cluster", case.work, "normal")
                    sink_uri = f"pulsar://127.0.0.1:6650/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                case _:
                    sink_uri = "mysql://root@127.0.0.1:3306/"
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
            match str(case.sink):
                case "kafka":
                    case.call("run_kafka_consumer", case.work, sink_uri, f"{case.directory}/conf/{args[0]}.toml")
                case "storage":
                    case.call("run_storage_consumer", case.work, sink_uri, f"{case.directory}/conf/{args[0]}.toml", "")
                case "pulsar":
                    case.call(
                        "run_pulsar_consumer",
                        "--upstream-uri",
                        sink_uri,
                        "--config",
                        f"{case.directory}/conf/{args[0]}.toml",
                    )

        def create_tables():
            for i in range(1, 6):
                print(f"Creating table table_{i}...", flush=True)
                case.sql(
                    f"CREATE TABLE IF NOT EXISTS test.table_{i} (id INT AUTO_INCREMENT PRIMARY KEY, data VARCHAR(255));"
                )

        def execute_ddl():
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
                time.sleep(1)

        def execute_dml(*args):
            nonlocal table_name
            table_name = f"table_{args[0]}"
            mixed_dml.execute(case, table_name, case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"])

        def kill_server():
            for count in range(1, 11):
                match str((int(random.randrange(32768)) % 2)):
                    case "0":
                        cdc_pid_1 = case.call("get_cdc_pid", "127.0.0.1", "8300", capture=True)
                        if not cdc_pid_1:
                            continue
                        case.call("kill_cdc_pid", cdc_pid_1)
                        time.sleep(10)
                        case.server("--logsuffix", f"0-{count}", "--addr", "127.0.0.1:8300")
                    case "1":
                        cdc_pid_2 = case.call("get_cdc_pid", "127.0.0.1", "8301", capture=True)
                        if not cdc_pid_2:
                            continue
                        case.call("kill_cdc_pid", cdc_pid_2)
                        time.sleep(10)
                        case.server("--logsuffix", f"1-{count}", "--addr", "127.0.0.1:8301")
                time.sleep(15)

        def run_case():
            nonlocal ddl_pid, dml_pid_1, dml_pid_2, dml_pid_3, dml_pid_4, dml_pid_5, _, checkpoint1, checkpoint2
            prepare("changefeed")
            create_tables()
            last_process = case.background(execute_ddl)
            ddl_pid = last_process.pid
            last_process = case.background(execute_dml, "1")
            dml_pid_1 = last_process.pid
            last_process = case.background(execute_dml, "2")
            dml_pid_2 = last_process.pid
            last_process = case.background(execute_dml, "3")
            dml_pid_3 = last_process.pid
            last_process = case.background(execute_dml, "4")
            dml_pid_4 = last_process.pid
            last_process = case.background(execute_dml, "5")
            dml_pid_5 = last_process.pid
            kill_server()
            time.sleep(15)
            case.call("kill", "-9", ddl_pid, dml_pid_1, dml_pid_2, dml_pid_3, dml_pid_4, dml_pid_5)
            time.sleep(60)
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
            case.call("cleanup_process", case.binary)

        def main_with_consistent():
            nonlocal ddl_pid, dml_pid_1, dml_pid_2, dml_pid_3, dml_pid_4, dml_pid_5, _, checkpoint1, checkpoint2
            if case.sink != "mysql":
                return
            prepare("consistent_changefeed")
            create_tables()
            last_process = case.background(execute_ddl)
            ddl_pid = last_process.pid
            last_process = case.background(execute_dml, "1")
            dml_pid_1 = last_process.pid
            last_process = case.background(execute_dml, "2")
            dml_pid_2 = last_process.pid
            last_process = case.background(execute_dml, "3")
            dml_pid_3 = last_process.pid
            last_process = case.background(execute_dml, "4")
            dml_pid_4 = last_process.pid
            last_process = case.background(execute_dml, "5")
            dml_pid_5 = last_process.pid
            kill_server()
            time.sleep(15)
            case.call("kill", "-9", ddl_pid, dml_pid_1, dml_pid_2, dml_pid_3, dml_pid_4, dml_pid_5)
            # to ensure row changed events have been replicated to ticdc-rs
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
