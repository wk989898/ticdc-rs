# This test is designed to verify system stability when randomly dropping remote messages.
# Test procedure:
# 1. Start 3 CDC nodes with failpoint enabled to randomly drop 10% of remote messages
# 2. Create a changefeed and continuously execute mixed DML operations on 50 tables
# 3. Periodically kill one random CDC node and restart it after a delay
# 4. Run for 5 minutes total
# 5. Check data consistency between upstream and downstream

import mixed_dml
import random
import time

from harness import Case


def check_capture_logs(case):
    case.call("check_logs", case.work)
    # A successful table comparison precedes shutdown. Check each original
    # and restarted process before the next phase resets the work directory.
    logs = sorted(case.work.glob("cdc[0-9]*.log"))
    if not logs:
        raise AssertionError("missing capture logs")
    for path in logs:
        with path.open("rb") as stream:
            for number, line in enumerate(stream, 1):
                if b" ERROR ticdc_rs:" in line:
                    raise AssertionError(f"capture exited with an error in {path.name}:{number}")
    print(f"Checked {len(logs)} capture logs for process errors", flush=True)


def main():
    with Case(__file__) as case:
        kill_restart_pid = ""
        dml_pids = ""
        i = ""
        cdc_count = "3"
        table_count = "50"
        kill_interval = "60"
        # Interval between each kill cycle (in seconds)
        restart_delay = "20"
        # Wait time before restarting the killed node (in seconds)
        test_duration = "300"
        # Total test duration: 5 minutes

        def prepare(*args):
            nonlocal i
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            # record tso before we create tables to skip the system table DDLs
            start_ts = case.timestamp()
            case.sql_file("data/pre.sql")
            # Enable failpoint to randomly drop 10% of remote messages
            case.env["TICDC_RS_FAILPOINTS"] = "ticdc-rs/messaging/InjectDropRemoteMessage=10%return(true)"
            # Start 3 CDC servers
            for i in range(1, int(cdc_count) + 1):
                case.server("--logsuffix", i, "--addr", f"127.0.0.1:830{i}")
            topic_name = f"ticdc-random-drop-message-test-{random.randrange(32768)}"
            match str(case.sink):
                case "kafka":
                    sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760"
                case "storage":
                    sink_uri = (
                        f"file://{case.work}/storage_test/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                    )
                case "pulsar":
                    case.call("run_pulsar_cluster", case.work, "normal")
                    sink_uri = f"pulsar://127.0.0.1:6650/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                case _:
                    sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--start-ts={start_ts}",
                f"--sink-uri={sink_uri}",
                "--server=127.0.0.1:8301",
                f"--config={str(case.directory) + '/conf/' + str(args[0]) + '.toml'}",
            )
            match str(case.sink):
                case "kafka":
                    case.call(
                        "run_kafka_consumer",
                        case.work,
                        f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760",
                        f"{case.directory}/conf/{args[0]}.toml",
                    )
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

        def execute_dml(table_id):

            mixed_dml.execute(case, f"test_table_{table_id}", case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"])

        def kill_and_restart_nodes():
            restart_count = "0"
            while 0 == 0:
                # Wait for KILL_INTERVAL seconds before next kill
                print(f"[{time.strftime('%c')}] Waiting {kill_interval} seconds before next kill cycle...", flush=True)
                time.sleep(float(kill_interval))
                # Randomly select one CDC node to kill (1, 2, or 3)
                node_to_kill = (int(random.randrange(32768)) % int(cdc_count)) + 1
                node_addr = f"127.0.0.1:830{node_to_kill}"
                print(
                    f"[{time.strftime('%c')}] Randomly selected CDC node {node_to_kill} to kill (addr: {node_addr})...",
                    flush=True,
                )
                cdc_pid = case.call("get_cdc_pid", "127.0.0.1", f"830{node_to_kill}", capture=True)
                if bool(cdc_pid):
                    case.call("kill_cdc_pid", cdc_pid)
                    print(f"[{time.strftime('%c')}] CDC node {node_to_kill} killed, PID: {cdc_pid}", flush=True)
                else:
                    print(f"[{time.strftime('%c')}] CDC node {node_to_kill} not found, skipping kill", flush=True)
                    continue
                # Wait for RESTART_DELAY seconds before restarting
                print(
                    f"[{time.strftime('%c')}] Waiting {restart_delay} seconds before restarting CDC node {node_to_kill}...",
                    flush=True,
                )
                time.sleep(float(restart_delay))
                # Restart the CDC node
                restart_count = int(restart_count) + 1
                print(
                    f"[{time.strftime('%c')}] Restarting CDC node {node_to_kill} (restart #{restart_count})...",
                    flush=True,
                )
                case.server("--logsuffix", f"{node_to_kill}-restart-{restart_count}", "--addr", node_addr)
                print(f"[{time.strftime('%c')}] CDC node {node_to_kill} restarted", flush=True)

        def run_case():
            nonlocal kill_restart_pid, dml_pids, i
            prepare("changefeed")
            # Start continuous DML operations for all 10 tables in background
            dml_pids = []
            for i in range(1, int(table_count) + 1):
                last_process = case.background(execute_dml, i)
                dml_pids += [last_process.pid]
                print(
                    f"[{time.strftime('%c')}] Started DML operations for test_table_{i}, PID: {last_process.pid}",
                    flush=True,
                )
            # Periodically kill and restart random CDC nodes in background
            last_process = case.background(kill_and_restart_nodes)
            kill_restart_pid = last_process.pid
            # Run test for the specified duration
            print(f"[{time.strftime('%c')}] Test will run for {test_duration} seconds...", flush=True)
            time.sleep(float(test_duration))
            # Stop background processes
            print(f"[{time.strftime('%c')}] Stopping background processes...", flush=True)
            case.pipeline([(("kill", "-9", *dml_pids, kill_restart_pid), {"stderr": "/dev/null"})], check=False)
            # Wait for data to be fully synchronized
            print(f"[{time.strftime('%c')}] Waiting 10 seconds for data synchronization...", flush=True)
            time.sleep(10)
            # Check data consistency
            print(f"[{time.strftime('%c')}] Checking data consistency...", flush=True)
            # storage sink consumer performance is not good, so we need to wait for a longer time
            case.compare("conf/diff_config.toml", "300")
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.call("cleanup_process", case.binary)

        def main_with_consistent():
            nonlocal kill_restart_pid, dml_pids, i
            prepare("consistent_changefeed")
            # Start continuous DML operations for all 10 tables in background
            dml_pids = []
            for i in range(1, int(table_count) + 1):
                last_process = case.background(execute_dml, i)
                dml_pids += [last_process.pid]
                print(
                    f"[{time.strftime('%c')}] Started DML operations for test_table_{i}, PID: {last_process.pid}",
                    flush=True,
                )
            # Periodically kill and restart random CDC nodes in background
            last_process = case.background(kill_and_restart_nodes)
            kill_restart_pid = last_process.pid
            # Run test for the specified duration
            print(f"[{time.strftime('%c')}] Test will run for {test_duration} seconds...", flush=True)
            time.sleep(float(test_duration))
            # Stop background processes
            print(f"[{time.strftime('%c')}] Stopping background processes...", flush=True)
            if bool((int(random.randrange(32768)) % 2)):
                case.call("cleanup_process", case.binary)
                case.pipeline([(("kill", "-9", *dml_pids, kill_restart_pid), {"stderr": "/dev/null"})], check=False)
                case.env["TICDC_RS_FAILPOINTS"] = ""
                changefeed_id = "test"
                storage_path = f"file://{case.work}/redo"
                tmp_download_path = f"{case.work}/cdc_data/redo/{changefeed_id}"
                rts = case.pipeline(
                    [
                        (("cdc", "redo", "meta", f"--storage={storage_path}", f"--tmp-dir={tmp_download_path}"), {}),
                        (("grep", "-oE", "resolved-ts:[0-9]+"), {}),
                        (("awk", "-F:", "{print $2}"), {}),
                    ],
                    capture=True,
                )
                case.pipeline(
                    [
                        (
                            ("sed", f"s/<placeholder>/{rts}/g", f"{case.directory}/conf/consistent_diff_config.toml"),
                            {"output": (f"{case.work}/consistent_diff_config.toml", "wb")},
                        )
                    ]
                )
                case.call("cat", f"{case.work}/consistent_diff_config.toml")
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
                case.compare(f"{case.work}/consistent_diff_config.toml", "100")
            else:
                case.pipeline([(("kill", "-9", *dml_pids, kill_restart_pid), {"stderr": "/dev/null"})], check=False)
                time.sleep(10)
                case.compare("conf/diff_config.toml", "300")
                case.env["TICDC_RS_FAILPOINTS"] = ""
                case.call("cleanup_process", case.binary)

        run_case()
        check_capture_logs(case)
        case.success()
        case.call("stop_tidb_cluster")
        if case.sink == "mysql":
            main_with_consistent()
            check_capture_logs(case)
            print(f"[{time.strftime('%c')}] <<<<<< run consistent test case {case.name} success! >>>>>>", flush=True)


if __name__ == "__main__":
    main()
