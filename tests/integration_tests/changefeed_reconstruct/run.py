import random

from harness import Case


def main():
    with Case(__file__) as case:
        count = ""
        pd = ""
        max_retries = "10"

        def check_processor_table_count(*args):
            nonlocal count, pd
            pd = args[0]
            changefeed = args[1]
            capture = args[2]
            expected = args[3]
            count = case.pipeline(
                [
                    (
                        ("cdc", "cli", "processor", "query", f"--pd={pd}", "-c", changefeed, "-p", capture),
                        {"stderr": -2},
                    ),
                    (("jq", '.status."tables"|length'), {}),
                ],
                capture=True,
            )
            if not (int(count) == int(expected)):
                print(f"table count {count} does equal to expected count {expected}", flush=True)
                raise SystemExit(1)

        def capture_keys(pd_addr):
            # The capture list API is unavailable after the last server exits.
            # Check the lease-backed registration directly, including its removal.
            return case.call("etcdctl", f"--endpoints={pd_addr}", "get", "--prefix", "--keys-only",
                             "/tidb/cdc/default/__cdc_meta__/capture/", capture=True).split()

        def run():
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
            topic_name = f"ticdc-changefeed-reconstruct-{random.randrange(32768)}"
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
                    sink_uri = "mysql://normal:123456@127.0.0.1:3306/?max-txn-row=1"
            case.server("--addr", "127.0.0.1:8300", "--logsuffix", "server1", "--pd", pd_addr)
            owner_pid = case.call("get_cdc_pid", case.env["CDC_HOST"], case.env["CDC_PORT"], capture=True)
            case.pipeline(
                [
                    (("cdc_cli_changefeed", "create", f"--pd={pd_addr}", f"--sink-uri={sink_uri}"), {}),
                    (("grep", "^ID:"), {}),
                    (("head", "-n1"), {}),
                    (("awk", "{print $2}"), {}),
                ],
                capture=True,
            )
            match str(case.sink):
                case "kafka":
                    case.call(
                        "run_kafka_consumer",
                        case.work,
                        f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760",
                    )
                case "storage":
                    case.call("run_storage_consumer", case.work, sink_uri, "", "")
                case "pulsar":
                    case.call("run_pulsar_consumer", "--upstream-uri", sink_uri)
            case.sql("CREATE DATABASE changefeed_reconstruct;")
            case.call(
                "python3",
                "-B",
                f"{case.directory}/../_utils/workloads/ycsb.py",
                "load",
                "-P",
                f"{case.directory}/conf/workload",
                "-p",
                f"mysql.host={case.env['UP_TIDB_HOST']}",
                "-p",
                f"mysql.port={case.env['UP_TIDB_PORT']}",
                "-p",
                "mysql.user=root",
                "-p",
                "mysql.db=changefeed_reconstruct",
            )
            case.downstream_table("changefeed_reconstruct.usertable")
            case.compare("conf/diff_config.toml")
            registrations = capture_keys(pd_addr)
            if len(registrations) != 1:
                raise AssertionError(f"expected one capture before shutdown, got {registrations}")
            case.call("kill_cdc_pid", owner_pid)
            case.wait_for(int(max_retries), lambda: not capture_keys(pd_addr))
            case.server("--addr", "127.0.0.1:8300", "--logsuffix", "server2")

            def captures():
                return case.cdc_json(case.binary, "cli", "capture", "list", f"--pd={pd_addr}")

            case.wait_for(int(max_retries), lambda: len(captures()) == 1)
            capture_id = captures()[0]["id"]
            print("capture_id:", capture_id, flush=True)
            # check table has been dispatched to new capture
            # ensure $MAX_RETRIES check_processor_table_count $pd_addr $changefeed_id $capture_id 1
            case.sql("DROP DATABASE changefeed_reconstruct;")
            # # check table has been removed from processor
            # ensure $MAX_RETRIES check_processor_table_count $pd_addr $changefeed_id $capture_id 0
            case.sql("CREATE DATABASE changefeed_reconstruct_new;")
            case.call(
                "python3",
                "-B",
                f"{case.directory}/../_utils/workloads/ycsb.py",
                "load",
                "-P",
                f"{case.directory}/conf/workload",
                "-p",
                f"mysql.host={case.env['UP_TIDB_HOST']}",
                "-p",
                f"mysql.port={case.env['UP_TIDB_PORT']}",
                "-p",
                "mysql.user=root",
                "-p",
                "mysql.db=changefeed_reconstruct_new",
            )
            case.downstream_table("changefeed_reconstruct_new.usertable")
            case.compare("conf/diff_config.toml")
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
