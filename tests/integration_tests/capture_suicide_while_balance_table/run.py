import time

from harness import Case


def main():
    with Case(__file__) as case:
        capture1_id = ""
        capture2_id = ""
        changefeed_id = ""
        one_table_id = ""
        target_capture = ""

        def prepare(*args):
            nonlocal capture1_id, capture2_id, changefeed_id, one_table_id, target_capture
            changefeed_id = args[0]
            capture1_id = args[1]
            capture2_id = args[2]
            target_capture = capture1_id
            # find a table that capture2 is replicating
            tables = case.call(
                "curl",
                "-X",
                "GET",
                f"http://127.0.0.1:8301/api/v2/changefeeds/{changefeed_id}/tables?keyspace={case.env['KEYSPACE_NAME']}",
                capture=True,
            )
            one_table_id = case.pipeline(
                [
                    (("echo", tables), {}),
                    (
                        ("jq", "-r", "--arg", "cid", capture2_id, ".items[] | select(.node_id==$cid) | .table_ids[0]"),
                        {},
                    ),
                ],
                capture=True,
            )
            if ((one_table_id == "") or (one_table_id == "null")) or (one_table_id == "0"):
                # if not found, find a table that capture1 is replicating
                target_capture = capture2_id
                tables = case.call(
                    "curl",
                    "-X",
                    "GET",
                    f"http://127.0.0.1:8300/api/v2/changefeeds/{changefeed_id}/tables?keyspace={case.env['KEYSPACE_NAME']}",
                    capture=True,
                )
                one_table_id = case.pipeline(
                    [
                        (("echo", tables), {}),
                        (
                            (
                                "jq",
                                "-r",
                                "--arg",
                                "cid",
                                capture1_id,
                                ".items[] | select(.node_id==$cid) | .table_ids[0]",
                            ),
                            {},
                        ),
                    ],
                    capture=True,
                )
                if ((one_table_id == "") or (one_table_id == "null")) or (one_table_id == "0"):
                    return 1
            return 0

        # This test mainly verifies CDC can handle the following scenario
        # 1. Two captures, capture-1 is the coordinator, each capture replicates more than one table.
        # 2. capture-2 replicates some DMLs but has some delay, such as large amount of
        #    incremental scan data, sink block, etc, we name this slow table as table-slow.
        # 3. Before capture-2 the checkpoint ts of table-slow reaches global resolved ts,
        #    a rebalance operation is triggered, either by manual rebalance or a new capture
        #    joins the cluster. So a delete table operation will be dispatched to capture-2,
        #    and the boundary ts is global resolved ts. capture-2 will continue to replicate
        #    table-slow until the checkpoint ts reaches the boundary ts.
        # 4. However, before the checkpoint ts of table-slow reaches boundary ts, capture-2
        #    suicides itself because of some network issue or PD jitter.
        # 5. After the cluster recovers, the data of table-slow in downstream should be
        #    consistent with upstream.
        #
        # In this test, step-2 is achieved by failpoint injection, step-3 is triggered
        # by manual rebalance, step-4 is achieved by revoking the lease of capture key.

        def run():
            nonlocal capture1_id, capture2_id, changefeed_id
            # test with mysql sink only
            if case.sink != "mysql":
                case.skip("unsupported configuration")
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
            case.server("--pd", pd_addr, "--logsuffix", "1", "--addr", "127.0.0.1:8300")
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/sql/MySQLSinkHangLongTime=1*return(true)"
            )
            case.server("--pd", pd_addr, "--logsuffix", "2", "--addr", "127.0.0.1:8301")
            sink_uri = "mysql://normal:123456@127.0.0.1:3306/?max-txn-row=1"
            changefeed_id = case.pipeline(
                [
                    (("cdc_cli_changefeed", "create", f"--pd={pd_addr}", f"--sink-uri={sink_uri}"), {}),
                    (("grep", "^ID:"), {}),
                    (("head", "-n1"), {}),
                    (("awk", "{print $2}"), {}),
                ],
                capture=True,
            )
            case.sql("CREATE DATABASE capture_suicide_while_balance_table;")
            for i in range(1, 4 + 1):
                case.sql(f"CREATE table capture_suicide_while_balance_table.t{i} (id int primary key auto_increment)")
            for i in range(1, 4 + 1):
                case.downstream_table(f"capture_suicide_while_balance_table.t{i}")
            capture1_id = case.pipeline(
                [
                    (("cdc", "cli", "capture", "list"), {}),
                    (("jq", "-r", '.[]|select(.address=="127.0.0.1:8300")|.id'), {}),
                ],
                capture=True,
            )
            capture2_id = case.pipeline(
                [
                    (("cdc", "cli", "capture", "list"), {}),
                    (("jq", "-r", '.[]|select(.address=="127.0.0.1:8301")|.id'), {}),
                ],
                capture=True,
            )
            for i in range(0, 5):
                if prepare(changefeed_id, capture1_id, capture2_id) in (None, 0):
                    break
                time.sleep(2)
            if int(i) == 5:
                print("Failed to find a replicating table", flush=True)
                raise SystemExit(1)
            table_query = case.call(
                "mysql",
                "-E",
                f"-h{case.env['UP_TIDB_HOST']}",
                f"-P{case.env['UP_TIDB_PORT']}",
                "-uroot",
                "-e",
                f"select table_name from information_schema.tables where tidb_table_id = {one_table_id}",
                capture=True,
            )
            table_name = case.pipeline(
                [(("echo", table_query), {}), (("tail", "-n", "1"), {}), (("awk", "{print $(NF)}"), {})], capture=True
            )
            case.sql(f"insert into capture_suicide_while_balance_table.{table_name} values (),(),(),(),()")
            # sleep some time to wait global resolved ts forwarded
            time.sleep(2)
            case.call(
                "curl",
                "-X",
                "POST",
                f"http://127.0.0.1:8300/api/v2/changefeeds/{changefeed_id}/move_table?tableID={one_table_id}&targetNodeID={target_capture}&keyspace={case.env['KEYSPACE_NAME']}",
            )
            # sleep some time to wait table balance job is written to etcd
            time.sleep(2)
            # revoke lease of etcd capture key to simulate etcd session done
            lease = case.pipeline(
                [
                    (
                        ("etcdctl", "get", f"/tidb/cdc/default/__cdc_meta__/capture/{capture2_id}", "-w", "json"),
                        {"env": {"ETCDCTL_API": "3"}},
                    ),
                    (("grep", "-o", 'lease":[0-9]*'), {}),
                    (("awk", "-F:", "{print $2}"), {}),
                ],
                capture=True,
            )
            lease_hex = case.call("printf", "%x\\n", lease, capture=True)
            case.pipeline([(("etcdctl", "lease", "revoke", lease_hex), {"env": {"ETCDCTL_API": "3"}})])
            # sleep some time to wait capture2 suicides
            time.sleep(10)
            # start capture2 again
            case.server("--logsuffix", "2", "--addr", "127.0.0.1:8301")
            case.compare("conf/diff_config.toml")
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
