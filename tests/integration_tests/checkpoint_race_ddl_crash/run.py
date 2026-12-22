from pathlib import Path
import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        crash_pid = ""
        data_pid = ""
        ddl_pid = ""
        table_name = ""
        test_duration = ""

        def prepare(*args):
            # This test focuses on the maintainer logic, works with all sink types
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            # Main test execution
            print("=== Starting checkpoint race condition stress test ===", flush=True)
            # Start initial CDC server
            start_cdc_server("initial")
            # Wait for initial stabilization
            time.sleep(5)
            topic_name = f"ticdc-checkpoint-race-ddl-crash-{random.randrange(32768)}"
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

        # Function to start CDC server

        def start_cdc_server(suffix):

            print(f"Starting CDC server with suffix: {suffix}", flush=True)
            case.server("--logsuffix", suffix, "--addr", "127.0.0.1:8300")

        # Function to generate DDL workload (table creation only)

        def generate_ddl_workload(duration):
            nonlocal table_name

            table_counter = "1"
            end_time = int(int(time.time())) + int(duration)
            print(f"Starting DDL workload for {duration} seconds...", flush=True)
            while int(int(time.time())) < int(end_time):
                table_name = f"test_table_{table_counter}"
                # Create table (this triggers new dispatcher creation - the race condition target)
                print(f"Creating table {table_name}", flush=True)
                case.sql(
                    f"CREATE TABLE checkpoint_race_test.{table_name} (\t\t\tid INT PRIMARY KEY AUTO_INCREMENT,\t\t\tdata INT,\t\t\tcreated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP\t\t);"
                )
                # Store table name for data insertion thread
                case.pipeline([(("echo", table_name), {"output": (f"{case.work}/created_tables.txt", "ab")})])
                table_counter = int(table_counter) + 1
                # Short interval between CREATE TABLE operations
                time.sleep(0.5)
            print(f"DDL workload completed with {int(table_counter) - 1} tables created", flush=True)

        # Function to insert data into created tables

        def generate_data_insertion(duration):
            nonlocal table_name

            end_time = int(int(time.time())) + int(duration)
            print(f"Starting data insertion workload for {duration} seconds...", flush=True)
            while int(int(time.time())) < int(end_time):
                # Check if there are created tables to insert data into
                if Path(f"{case.work}/created_tables.txt").is_file():
                    # Get a random table from created tables
                    table_name = case.pipeline(
                        [(("shuf", "-n", "1", f"{case.work}/created_tables.txt"), {"stderr": "/dev/null"})],
                        capture=True,
                        check=False,
                    )
                    if bool(table_name):
                        # Insert more data per table (20 records instead of 5)
                        for i in range(1, 21):
                            case.call(
                                "run_sql",
                                f"INSERT INTO checkpoint_race_test.{table_name} (data) VALUES ({int(random.randrange(32768)) % 1000});",
                                case.env["UP_TIDB_HOST"],
                                case.env["UP_TIDB_PORT"],
                                check=False,
                            )
                            # Track the data insertion for verification
                            case.call(
                                "run_sql",
                                f"INSERT INTO checkpoint_race_test.data_tracking (table_name, data_value) VALUES ('{table_name}', {int(random.randrange(32768)) % 1000});",
                                case.env["UP_TIDB_HOST"],
                                case.env["UP_TIDB_PORT"],
                                check=False,
                            )
                # Brief pause before next insertion batch
                time.sleep(0.2)
            print("Data insertion workload completed", flush=True)

        # Function to simulate crashes

        def simulate_crashes(duration):

            crash_count = "0"
            end_time = int(int(time.time())) + int(duration)
            print(f"Starting crash simulation for {duration} seconds...", flush=True)
            while int(int(time.time())) < int(end_time):
                # Wait for some activity before crashing
                time.sleep(float((2 + (int(random.randrange(32768)) % 3))))
                print(f"Simulating crash #{int(crash_count) + 1}", flush=True)
                # Kill CDC processes
                cdc_pid_1 = case.call("get_cdc_pid", "127.0.0.1", "8300", capture=True)
                if not cdc_pid_1:
                    continue
                case.call("kill_cdc_pid", cdc_pid_1)
                time.sleep(1)
                # Restart CDC
                crash_count = int(crash_count) + 1
                start_cdc_server(f"restart_{crash_count}")
                # Wait a bit for stabilization
                time.sleep(2)
            print(f"Crash simulation completed with {crash_count} crashes", flush=True)

        # This test verifies the checkpoint race condition fix by:
        # 1. Creating frequent CREATE TABLE operations to trigger new dispatcher creation
        # 2. Inserting data immediately after table creation (critical race window)
        # 3. Simulating frequent CDC crashes during DDL processing
        # 4. Verifying no data loss occurs after restarts

        def run_case():
            nonlocal crash_pid, data_pid, ddl_pid, test_duration
            prepare("changefeed")
            # Create test database
            case.sql("CREATE DATABASE checkpoint_race_test;")
            case.sql(
                "CREATE TABLE checkpoint_race_test.data_tracking (\t\tid INT PRIMARY KEY AUTO_INCREMENT,\t\ttable_name VARCHAR(50),\t\tdata_value INT,\t\tcreated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP\t);"
            )
            # Run concurrent workloads with crash simulation
            test_duration = "120"
            # 120 seconds of intensive testing
            # Initialize created tables file
            case.call("rm", "-f", f"{case.work}/created_tables.txt")
            case.call("touch", f"{case.work}/created_tables.txt")
            print("Starting concurrent workloads...", flush=True)
            # DDL workload: CREATE TABLE (race condition target)
            last_process = case.background(generate_ddl_workload, test_duration)
            ddl_pid = last_process.pid
            # Data insertion workload: Insert data into created tables (separate thread)
            last_process = case.background(generate_data_insertion, test_duration)
            data_pid = last_process.pid
            last_process = case.background(simulate_crashes, test_duration)
            crash_pid = last_process.pid
            # Wait for all background jobs to complete
            case.wait(ddl_pid)
            case.wait(data_pid)
            case.wait(crash_pid)
            print("All workloads completed", flush=True)
            # A final restart can leave hundreds of CREATEs queued. Give the
            # second half its own retry budget only after the first catches up.
            tables = (case.work / "created_tables.txt").read_text().splitlines()
            if not tables:
                raise AssertionError("DDL workload created no tables")
            if len(tables) > 1:
                midpoint = tables[(len(tables) - 1) // 2]
                case.downstream_table(f"checkpoint_race_test.{midpoint}", "180")
            case.downstream_table(f"checkpoint_race_test.{tables[-1]}", "180")
            case.compare("conf/diff_config.toml", "100")
            print("=== Checkpoint race condition test completed successfully ===", flush=True)
            case.call("cleanup_process", case.binary)

        def main_with_consistent():
            nonlocal crash_pid, data_pid, ddl_pid, test_duration
            if case.sink != "mysql":
                return
            prepare("consistent_changefeed")
            # Create test database
            case.sql("CREATE DATABASE checkpoint_race_test;")
            case.sql(
                "CREATE TABLE checkpoint_race_test.data_tracking (\t\tid INT PRIMARY KEY AUTO_INCREMENT,\t\ttable_name VARCHAR(50),\t\tdata_value INT,\t\tcreated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP\t);"
            )
            # Run concurrent workloads with crash simulation
            test_duration = "120"
            # 120 seconds of intensive testing
            # Initialize created tables file
            case.call("rm", "-f", f"{case.work}/created_tables.txt")
            case.call("touch", f"{case.work}/created_tables.txt")
            print("Starting concurrent workloads...", flush=True)
            # DDL workload: CREATE TABLE (race condition target)
            last_process = case.background(generate_ddl_workload, test_duration)
            ddl_pid = last_process.pid
            # Data insertion workload: Insert data into created tables (separate thread)
            last_process = case.background(generate_data_insertion, test_duration)
            data_pid = last_process.pid
            last_process = case.background(simulate_crashes, test_duration)
            crash_pid = last_process.pid
            # Wait for all background jobs to complete
            case.wait(ddl_pid)
            case.wait(data_pid)
            case.wait(crash_pid)
            print("All workloads completed", flush=True)
            # to ensure row changed events have been replicated to ticdc-rs
            time.sleep(30)
            if bool((int(random.randrange(32768)) % 2)):
                # Some tables have replicated to the downstream, but the global redo resolved ts has not advanced, resulting in incorrect table structure when applying the snapshot.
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
                case.compare("conf/diff_config.toml", "100")
            else:
                case.compare("conf/diff_config.toml", "300")
                case.call("cleanup_process", case.binary)

        run_case()
        case.call("check_logs", case.work)
        case.success()
        case.call("stop_tidb_cluster")
        main_with_consistent()
        case.call("check_logs", case.work)
        print(f"[{time.strftime('%c')}] <<<<<< run consistent test case {case.name} success! >>>>>>", flush=True)


if __name__ == "__main__":
    main()
