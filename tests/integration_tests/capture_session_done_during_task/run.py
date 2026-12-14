import random
import time

from harness import Case


def main():
    with Case(__file__) as case:

        def view_is_not_scheduled(changefeed_id, table_id, view_table_id):

            case.pipeline(
                [
                    (
                        (
                            "curl",
                            "-sS",
                            "--fail",
                            "--connect-timeout",
                            "2",
                            "--max-time",
                            "5",
                            f"http://{case.env['CDC_HOST']}:{case.env['CDC_PORT']}/api/v2/changefeeds/{changefeed_id}/tables?keyspace={case.env['KEYSPACE_NAME']}",
                        ),
                        {},
                    ),
                    (
                        (
                            "jq",
                            "-e",
                            "--argjson",
                            "table_id",
                            table_id,
                            "--argjson",
                            "view_table_id",
                            view_table_id,
                            "\n\t\t\t[.items[].table_ids[]?] as $table_ids |\n\t\t\t(($table_ids | index($table_id)) != null) and\n\t\t\t(($table_ids | index($view_table_id)) == null)\n\t\t",
                        ),
                        {"output": ("/dev/null", "wb")},
                    ),
                ]
            )

        def run():
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
            topic_name = f"ticdc-capture-session-done-during-task-{random.randrange(32768)}"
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
            # create database and table in both upstream and downstream to ensure there
            # will be task dispatched after changefeed starts.
            case.sql("CREATE DATABASE capture_session_done_during_task;")
            case.sql("CREATE table capture_session_done_during_task.t (id int primary key auto_increment, a int)")
            case.sql("CREATE DATABASE capture_session_done_during_task;", "DOWN")
            case.sql(
                "CREATE table capture_session_done_during_task.t (id int primary key auto_increment, a int)", "DOWN"
            )
            if case.sink == "mysql":
                case.sql(
                    "CREATE VIEW capture_session_done_during_task.v AS SELECT id, a FROM capture_session_done_during_task.t"
                )
                case.sql(
                    "CREATE VIEW capture_session_done_during_task.v AS SELECT id, a FROM capture_session_done_during_task.t",
                    "DOWN",
                )
                table_id = case.call("get_table_id", "capture_session_done_during_task", "t", capture=True)
                view_table_id = case.call("get_table_id", "capture_session_done_during_task", "v", capture=True)
            start_ts = case.timestamp()
            case.sql("INSERT INTO capture_session_done_during_task.t values (),(),(),(),(),(),()")
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/dispatcher-manager/NewDispatcherManagerDelay=sleep(4000)"
            )
            case.server("--addr", "127.0.0.1:8300", "--pd", pd_addr)
            changefeed_id = case.pipeline(
                [
                    (
                        (
                            "cdc_cli_changefeed",
                            "create",
                            f"--pd={pd_addr}",
                            f"--start-ts={start_ts}",
                            f"--sink-uri={sink_uri}",
                        ),
                        {},
                    ),
                    (("grep", "^ID:"), {}),
                    (("head", "-n1"), {}),
                    (("awk", "{print $2}"), {}),
                ],
                capture=True,
            )
            if case.sink == "mysql":
                case.wait_for(30, lambda: view_is_not_scheduled(changefeed_id, table_id, view_table_id) in (None, 0))
                case.sql("DROP VIEW capture_session_done_during_task.v")
                case.call(
                    "check_table_not_exists",
                    "capture_session_done_during_task.v",
                    case.env["DOWN_TIDB_HOST"],
                    case.env["DOWN_TIDB_PORT"],
                    "30",
                )
            # wait task is dispatched
            cdc_pid = case.call("get_cdc_pid", case.env["CDC_HOST"], case.env["CDC_PORT"], capture=True)
            print(f"cdc pid: {cdc_pid}", flush=True)
            time.sleep(1)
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
            capture_key = case.pipeline(
                [
                    (
                        ("etcdctl", "get", "/tidb/cdc/default/__cdc_meta__/capture", "--prefix"),
                        {"env": {"ETCDCTL_API": "3"}},
                    ),
                    (("head", "-n", "1"), {}),
                ],
                capture=True,
            )
            lease = case.pipeline(
                [
                    (("etcdctl", "get", capture_key, "-w", "json"), {"env": {"ETCDCTL_API": "3"}}),
                    (("grep", "-o", 'lease":[0-9]*'), {}),
                    (("awk", "-F:", "{print $2}"), {}),
                ],
                capture=True,
            )
            lease_hex = case.call("printf", "%x\\n", lease, capture=True)
            # revoke lease of etcd capture key to simulate etcd session done
            case.pipeline([(("etcdctl", "lease", "revoke", lease_hex), {"env": {"ETCDCTL_API": "3"}})])
            # ensure server exit
            case.wait_for(30, lambda: not (case.call("ps", "-p", cdc_pid, check=False) == 0))
            case.call("check_logs_contains", case.work, "local fence triggered")
            case.wait_for(
                30,
                lambda: case.call(
                    "grep", "-Eq", "etcd lease expired|etcd session done", case.work / "cdc.log", check=False
                )
                == 0,
            )
            case.call("check_logs_contains", case.work, "server closed")
            print("cdc server already exit", flush=True)
            # start server again
            case.server("--logsuffix", "1-2", "--addr", "127.0.0.1:8300")
            print("cdc server restart success", flush=True)
            # capture handle task delays 10s, minus 2s wait task dispatched
            time.sleep(1)
            case.downstream_table("capture_session_done_during_task.t")
            case.compare("conf/diff_config.toml")
            case.sql("INSERT INTO capture_session_done_during_task.t values (),(),(),(),(),(),()")
            case.compare("conf/diff_config.toml")
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
