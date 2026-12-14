import time

from harness import Case


def main():
    with Case(__file__) as case:
        i = ""
        db_name = "capture_local_fence_on_session_done"
        table_name = "t"
        capture1_port = case.env.get("CDC_PORT", "") or "8300"
        capture2_port = case.env.get("CAPTURE2_PORT", "") or "8301"
        capture1_listen_addr = f"127.0.0.1:{capture1_port}"
        capture2_listen_addr = f"127.0.0.1:{capture2_port}"
        case.env["CDC_PORT"] = str(capture1_port)
        hang_failpoint = "ticdc-rs/sql/MySQLSinkHangLongTime"

        def get_capture_addr_by_port(api_addr, port):
            nonlocal i

            suffix = f":{port}"
            for i in range(0, 30):
                addr = ""
                addr = case.pipeline(
                    [
                        (
                            (
                                "curl",
                                "-sS",
                                "--connect-timeout",
                                "2",
                                "--max-time",
                                "5",
                                f"http://{api_addr}/api/v2/captures",
                            ),
                            {},
                        ),
                        (
                            (
                                "jq",
                                "-r",
                                "--arg",
                                "suffix",
                                suffix,
                                ".items[] | select(.address | endswith($suffix)) | .address",
                            ),
                            {},
                        ),
                        (("head", "-n1"), {}),
                    ],
                    capture=True,
                )
                if (bool(addr)) and (addr != "null"):
                    return str(addr)
                    return 0
                time.sleep(2)
            case.pipeline([(("echo", f"capture with port {port} not found"), {"output": ("/dev/stderr", "wb")})])
            return 1

        def get_capture_id_by_addr(api_addr, target_addr):

            return case.pipeline(
                [
                    (
                        (
                            "curl",
                            "-sS",
                            "--connect-timeout",
                            "2",
                            "--max-time",
                            "5",
                            f"http://{api_addr}/api/v2/captures",
                        ),
                        {},
                    ),
                    (("jq", "-r", "--arg", "addr", target_addr, ".items[] | select(.address==$addr) | .id"), {}),
                    (("head", "-n1"), {}),
                ],
                capture=True,
            )

        def get_table_node_id(api_addr, changefeed_id, table_id):

            return case.pipeline(
                [
                    (
                        (
                            "curl",
                            "-sS",
                            "--connect-timeout",
                            "2",
                            "--max-time",
                            "5",
                            f"http://{api_addr}/api/v2/changefeeds/{changefeed_id}/tables?keyspace={case.env['KEYSPACE_NAME']}",
                        ),
                        {},
                    ),
                    (
                        (
                            "jq",
                            "-r",
                            "--argjson",
                            "tid",
                            table_id,
                            ".items[] | select(.table_ids | index($tid)) | .node_id",
                        ),
                        {},
                    ),
                    (("head", "-n1"), {}),
                ],
                capture=True,
            )

        def wait_for_table_on_addr(api_addr, changefeed_id, table_id, target_addr):
            nonlocal i

            for i in range(0, 30):
                target_id = ""
                target_id = get_capture_id_by_addr(api_addr, target_addr)
                if (not target_id) or (target_id == "null"):
                    time.sleep(2)
                    continue
                node_id = ""
                node_id = get_table_node_id(api_addr, changefeed_id, table_id)
                if node_id == target_id:
                    return 0
                time.sleep(2)
            case.pipeline(
                [(("echo", f"table {table_id} not scheduled on {target_addr}"), {"output": ("/dev/stderr", "wb")})]
            )
            return 1

        def revoke_capture_lease(capture_id):

            capture_key = f"/tidb/cdc/default/__cdc_meta__/capture/{capture_id}"
            lease = ""
            lease = case.pipeline(
                [
                    (("etcdctl", "get", capture_key, "-w", "json"), {"env": {"ETCDCTL_API": "3"}}),
                    (("grep", "-o", 'lease":[0-9]*'), {}),
                    (("awk", "-F:", "{print $2}"), {}),
                ],
                capture=True,
            )
            if not lease:
                case.pipeline(
                    [
                        (
                            ("echo", f"failed to get etcd lease for capture {capture_id}"),
                            {"output": ("/dev/stderr", "wb")},
                        )
                    ]
                )
                return 1
            lease_hex = ""
            lease_hex = case.call("printf", "%x\\n", lease, capture=True)
            case.pipeline([(("etcdctl", "lease", "revoke", lease_hex), {"env": {"ETCDCTL_API": "3"}})])

        def wait_for_downstream_row_count(expected):
            nonlocal i

            for i in range(0, 30):
                count = ""
                count = case.pipeline(
                    [
                        (
                            (
                                "mysql",
                                f"-h{case.env['DOWN_TIDB_HOST']}",
                                f"-P{case.env['DOWN_TIDB_PORT']}",
                                "-uroot",
                                "-N",
                                "-e",
                                f"select count(*) from {db_name}.{table_name};",
                            ),
                            {"stderr": "/dev/null"},
                        )
                    ],
                    capture=True,
                    check=False,
                )
                if count == expected:
                    return 0
                time.sleep(2)
            case.pipeline([(("echo", f"downstream row count is not {expected}"), {"output": ("/dev/stderr", "wb")})])
            return 1

        def run():
            # This case depends on the MySQL sink DML failpoint.
            if case.sink != "mysql":
                case.skip("unsupported configuration")
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
            case.server("--pd", pd_addr, "--logsuffix", "1", "--addr", capture1_listen_addr)
            case.env["TICDC_RS_FAILPOINTS"] = str(f"{hang_failpoint}=return(true)")
            case.server("--pd", pd_addr, "--logsuffix", "2", "--addr", capture2_listen_addr)
            case.env["TICDC_RS_FAILPOINTS"] = ""
            capture2_addr = get_capture_addr_by_port(capture1_listen_addr, str(capture2_listen_addr).partition(":")[2])
            sink_uri = "mysql://normal:123456@127.0.0.1:3306/?max-txn-row=1&worker-count=1"
            case.sql(f"CREATE DATABASE {db_name};")
            case.sql(f"CREATE TABLE {db_name}.{table_name} (id int primary key, v int);")
            case.sql(f"CREATE DATABASE {db_name};", "DOWN")
            case.sql(f"CREATE TABLE {db_name}.{table_name} (id int primary key, v int);", "DOWN")
            start_ts = case.timestamp()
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
            table_id = case.call("get_table_id", db_name, table_name, capture=True)
            case.call("move_table_with_retry", capture2_addr, table_id, changefeed_id, "10")
            wait_for_table_on_addr(capture1_listen_addr, changefeed_id, table_id, capture2_addr)
            capture2_id = get_capture_id_by_addr(capture1_listen_addr, capture2_addr)
            if (not capture2_id) or (capture2_id == "null"):
                case.pipeline(
                    [(("echo", f"failed to get capture id for {capture2_addr}"), {"output": ("/dev/stderr", "wb")})]
                )
                raise SystemExit(1)
            cdc2_pid = case.call(
                "get_cdc_pid",
                str(capture2_listen_addr).rpartition(":")[0],
                str(capture2_listen_addr).partition(":")[2],
                capture=True,
            )
            case.sql(f"INSERT INTO {db_name}.{table_name} VALUES (1, 10), (2, 20), (3, 30), (4, 40);")
            case.wait_for(
                30,
                lambda: case.call("grep", "-Eq", "inject MySQLSinkHangLongTime", case.work / "cdc2.log", check=False)
                == 0,
            )
            wait_for_downstream_row_count("0")
            revoke_capture_lease(capture2_id)
            case.wait_for(15, lambda: not (case.call("ps", "-p", cdc2_pid, check=False) == 0))
            case.call("check_logs_contains", case.work, "local fence triggered", "2")
            case.call("check_logs_contains", case.work, "dispatcher orchestrator local fence triggered", "2")
            case.call("check_logs_contains", case.work, "stopping dispatcher manager write path", "2")
            case.call("check_logs_contains", case.work, "server closed", "2")
            case.sql(f"INSERT INTO {db_name}.{table_name} VALUES (5, 50), (6, 60);")
            case.compare("conf/diff_config.toml")
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
