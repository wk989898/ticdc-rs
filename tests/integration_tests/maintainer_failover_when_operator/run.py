from pathlib import Path
import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        addr = ""
        i = ""
        # This integration test verifies operator consistency across maintainer failover.
        #
        # What it validates:
        # - Dispatcher managers persist "in-flight" scheduling requests (Create/Remove with an OperatorType)
        #   and merge requests.
        # - After the maintainer fails over, the new maintainer can restore these unfinished operators from
        #   bootstrap responses and keep table scheduling converging instead of leaking or duplicating dispatchers.
        #
        # Main steps (per subcase):
        # 1) Start a 3-capture CDC cluster and create a changefeed.
        # 2) Trigger Move / Split / Remove / Create / Merge operators and keep them in-progress using failpoints.
        # 3) Kill the current maintainer capture to force a maintainer move.
        # 4) Disable failpoints and verify tables eventually converge (scheduled on a live capture, dropped table
        #    stays dropped, and downstream data matches upstream via sync-diff).
        #
        # Subcases:
        # - mode=0 (default): run on all supported sink types.
        # - mode=1 (redo): only run for mysql sink because redo config requires DB downstream.
        root_work_dir = f"{case.env['OUT_DIR']}/{case.name}"
        cdc_addrs_override = case.env.get("CDC_ADDRS_OVERRIDE", "") or "127.0.0.1:8300 127.0.0.1:8301 127.0.0.1:8302"
        cdc_addrs = str(cdc_addrs_override).split()
        if int(len(cdc_addrs)) != 3:
            case.pipeline(
                [(("echo", "CDC_ADDRS_OVERRIDE must contain exactly 3 addresses"), {"output": ("/dev/stderr", "wb")})]
            )
            raise SystemExit(1)
        # Keep CLI-based helpers (changefeed create/query and move/split/merge operations) pointed at the same
        # first capture when the case overrides the CDC addresses for isolated local reruns. The retry helpers
        # are separate Bash processes, so export both the server and wrapper functions for them.
        case.env["CDC_HOST"] = str(str(cdc_addrs[0]).rpartition(":")[0])
        case.env["CDC_PORT"] = str(str(cdc_addrs[0]).partition(":")[2])
        case.env["CDC_API_SERVER"] = str(f"http://{cdc_addrs[0]}")
        failpoint_not_ready_to_close_dispatcher = (
            "ticdc-rs/dispatcher/NotReadyToCloseDispatcher"
        )
        failpoint_block_create_dispatcher = (
            "ticdc-rs/dispatcher-manager/BlockCreateDispatcher"
        )

        def get_capture_id_by_addr(api_addr, target_addr):

            return case.pipeline(
                [
                    (("curl", "-s", f"http://{api_addr}/api/v2/captures"), {}),
                    (("jq", "-r", "--arg", "addr", target_addr, ".items[] | select(.address==$addr) | .id"), {}),
                    (("head", "-n1"), {}),
                ],
                capture=True,
            )

        def get_table_node_id(api_addr, changefeed_id, table_id, mode):

            return case.pipeline(
                [
                    (
                        (
                            "curl",
                            "-s",
                            f"http://{api_addr}/api/v2/changefeeds/{changefeed_id}/tables?keyspace={case.env['KEYSPACE_NAME']}&mode={mode}",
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

        def get_table_replication_count(api_addr, changefeed_id, table_id, mode):

            return case.pipeline(
                [
                    (
                        (
                            "curl",
                            "-s",
                            f"http://{api_addr}/api/v2/changefeeds/{changefeed_id}/tables?keyspace={case.env['KEYSPACE_NAME']}&mode={mode}",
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
                            "[.items[].table_ids[] | select(. == $tid)] | length",
                        ),
                        {},
                    ),
                ],
                capture=True,
            )

        def wait_for_table_replication_count(*args):
            nonlocal i
            api_addr = args[0]
            changefeed_id = args[1]
            table_id = args[2]
            target_count = args[3]
            comparison_mode = args[4]
            mode = args[5]
            retry = (args[6] if len(args) >= 7 else "") or "30"
            for i in range(0, int(retry)):
                count = ""
                count = get_table_replication_count(api_addr, changefeed_id, table_id, mode)
                if (bool(count)) and (count != "null"):
                    match str(comparison_mode):
                        case "eq":
                            if int(count) == int(target_count):
                                print(count, flush=True)
                                return 0
                        case "ge":
                            if int(count) >= int(target_count):
                                print(count, flush=True)
                                return 0
                        case "le":
                            if int(count) <= int(target_count):
                                print(count, flush=True)
                                return 0
                        case _:
                            case.pipeline(
                                [
                                    (
                                        ("echo", f"unknown comparison mode: {comparison_mode}"),
                                        {"output": ("/dev/stderr", "wb")},
                                    )
                                ]
                            )
                            return 1
                time.sleep(2)
            case.pipeline(
                [
                    (
                        (
                            "echo",
                            f"table {table_id} replication count did not satisfy {comparison_mode} {target_count}",
                        ),
                        {"output": ("/dev/stderr", "wb")},
                    )
                ]
            )
            return 1

        def wait_for_all_table_replications_on_addr(*args):
            nonlocal i
            api_addr = args[0]
            changefeed_id = args[1]
            table_id = args[2]
            target_addr = args[3]
            mode = args[4]
            retry = (args[5] if len(args) >= 6 else "") or "30"
            for i in range(0, int(retry)):
                target_id = ""
                target_id = get_capture_id_by_addr(api_addr, target_addr)
                if (not target_id) or (target_id == "null"):
                    time.sleep(2)
                    continue
                resp = ""
                resp = case.call(
                    "curl",
                    "-s",
                    f"http://{api_addr}/api/v2/changefeeds/{changefeed_id}/tables?keyspace={case.env['KEYSPACE_NAME']}&mode={mode}",
                    capture=True,
                )
                total_count = ""
                total_count = case.pipeline(
                    [
                        (("echo", resp), {}),
                        (
                            (
                                "jq",
                                "-r",
                                "--argjson",
                                "tid",
                                table_id,
                                "[.items[] | select(.table_ids | index($tid))] | length",
                            ),
                            {},
                        ),
                    ],
                    capture=True,
                )
                target_count = ""
                target_count = case.pipeline(
                    [
                        (("echo", resp), {}),
                        (
                            (
                                "jq",
                                "-r",
                                "--argjson",
                                "tid",
                                table_id,
                                "--arg",
                                "target",
                                target_id,
                                "[.items[] | select((.table_ids | index($tid)) and .node_id == $target)] | length",
                            ),
                            {},
                        ),
                    ],
                    capture=True,
                )
                if (((total_count != "null") and (target_count != "null")) and (int(total_count) > 0)) and (
                    int(total_count) == int(target_count)
                ):
                    print(target_count, flush=True)
                    return 0
                time.sleep(2)
            case.pipeline(
                [
                    (
                        ("echo", f"table {table_id} still has replicas outside {target_addr}"),
                        {"output": ("/dev/stderr", "wb")},
                    )
                ]
            )
            return 1

        def get_maintainer_addr(api_addr, changefeed_id):

            return case.pipeline(
                [
                    (
                        (
                            "curl",
                            "-s",
                            f"http://{api_addr}/api/v2/changefeeds/{changefeed_id}?keyspace={case.env['KEYSPACE_NAME']}",
                        ),
                        {},
                    ),
                    (("jq", "-r", ".maintainer_addr"), {}),
                ],
                capture=True,
            )

        def wait_for_table_on_addr(api_addr, changefeed_id, table_id, target_addr, mode):
            nonlocal i

            for i in range(0, 30):
                target_id = ""
                target_id = get_capture_id_by_addr(api_addr, target_addr)
                if (not target_id) or (target_id == "null"):
                    time.sleep(2)
                    continue
                node_id = ""
                node_id = get_table_node_id(api_addr, changefeed_id, table_id, mode)
                if node_id == target_id:
                    return 0
                time.sleep(2)
            case.pipeline(
                [(("echo", f"table {table_id} not moved to {target_addr}"), {"output": ("/dev/stderr", "wb")})]
            )
            return 1

        def wait_for_table_scheduled(api_addr, changefeed_id, table_id, mode):
            nonlocal i

            for i in range(0, 30):
                node_id = ""
                node_id = get_table_node_id(api_addr, changefeed_id, table_id, mode)
                if (bool(node_id)) and (node_id != "null"):
                    capture_id = ""
                    capture_id = case.pipeline(
                        [
                            (("curl", "-s", f"http://{api_addr}/api/v2/captures"), {}),
                            (("jq", "-r", "--arg", "id", node_id, ".items[] | select(.id==$id) | .id"), {}),
                            (("head", "-n1"), {}),
                        ],
                        capture=True,
                    )
                    if (bool(capture_id)) and (capture_id != "null"):
                        return str(node_id)
                        return 0
                time.sleep(2)
            case.pipeline(
                [(("echo", f"table {table_id} not scheduled to any live capture"), {"output": ("/dev/stderr", "wb")})]
            )
            return 1

        def wait_for_add_operator_inflight_in_logs(work_dir, table_id, retry):
            nonlocal i

            # We rely on debug logs (run_cdc_server default loglevel=debug) from dispatcher manager:
            #   "store current working add operator" is emitted after the Create request is stored in
            #   currentOperatorMap (i.e., the add operator is in-flight) and before dispatcher creation.
            # This is the most direct, sink-independent confirmation that the corner case is covered.
            pattern = "store current working add operator"
            for i in range(0, int(retry)):
                if (
                    case.pipeline(
                        [
                            (
                                (
                                    "grep",
                                    "-Eqs",
                                    f"{pattern}.*TableID[^0-9]*{table_id}([^0-9]|)",
                                    *case.glob(f"{work_dir}/cdc*.log"),
                                ),
                                {"stderr": "/dev/null"},
                            )
                        ],
                        check=False,
                    )
                    == 0
                ):
                    return 0
                time.sleep(2)
            case.pipeline(
                [
                    (
                        ("echo", f"add operator for table {table_id} not observed in logs"),
                        {"output": ("/dev/stderr", "wb")},
                    )
                ]
            )
            return 1

        def wait_for_restored_merge_operator_in_logs(work_dir, retry):
            nonlocal i

            for i in range(0, int(retry)):
                if (
                    case.pipeline(
                        [
                            (
                                ("grep", "-qs", "restore merge operator", *case.glob(f"{work_dir}/cdc*.log")),
                                {"stderr": "/dev/null"},
                            )
                        ],
                        check=False,
                    )
                    == 0
                ):
                    return 0
                time.sleep(2)
            case.pipeline(
                [(("echo", "restored merge operator not observed in logs"), {"output": ("/dev/stderr", "wb")})]
            )
            return 1

        def wait_for_maintainer_move(api_addr, changefeed_id, old_addr):
            nonlocal i

            for i in range(0, 30):
                new_addr = ""
                new_addr = get_maintainer_addr(api_addr, changefeed_id)
                if ((bool(new_addr)) and (new_addr != "null")) and (new_addr != old_addr):
                    return str(new_addr)
                    return 0
                time.sleep(2)
            case.pipeline([(("echo", f"maintainer did not move from {old_addr}"), {"output": ("/dev/stderr", "wb")})])
            return 1

        def pick_addr_excluding(exclude1, exclude2):
            nonlocal addr

            for addr in (*cdc_addrs,):
                if (addr != exclude1) and (addr != exclude2):
                    return str(addr)
                    return 0
            return 1

        def ensure_table_on_addr(api_addr, changefeed_id, table_id, target_addr, mode):

            # move-table only works when the table has exactly one replication (not split).
            case.call("move_table_with_retry", target_addr, table_id, changefeed_id, "10", mode)
            wait_for_table_on_addr(api_addr, changefeed_id, table_id, target_addr, mode)

        def ensure_table_single_replication(api_addr, changefeed_id, table_id, mode):
            nonlocal i

            for i in range(0, 20):
                cnt = ""
                cnt = get_table_replication_count(api_addr, changefeed_id, table_id, mode)
                if ((bool(cnt)) and (cnt != "null")) and (int(cnt) == 1):
                    return 0
                # Merge once to reduce replications; repeat until it becomes 1.
                case.call("merge_table_with_retry", table_id, changefeed_id, "3", mode)
                time.sleep(1)
            case.pipeline(
                [
                    (
                        ("echo", f"table {table_id} still has more than one replication after merge retries"),
                        {"output": ("/dev/stderr", "wb")},
                    )
                ]
            )
            return 1

        def enable_failpoint_on_all_addrs(failpoint_name, expr):
            nonlocal addr

            for addr in (*cdc_addrs,):
                case.call("enable_failpoint", "--addr", addr, "--name", failpoint_name, "--expr", expr)

        def disable_failpoint_on_all_addrs_best_effort(failpoint_name):
            nonlocal addr

            for addr in (*cdc_addrs,):
                case.call("disable_failpoint", "--addr", addr, "--name", failpoint_name, check=False)

        def create_changefeed_config(mode, work_dir, target_config_path):

            case.pipeline([(("cat", f"{case.directory}/conf/changefeed.toml"), {"output": (target_config_path, "wb")})])
            if int(mode) == 1:
                with Path(target_config_path).open("a") as stream:
                    stream.write(f'[consistent]\nlevel = "eventual"\nstorage = "file://{work_dir}/redo"\n')

        def create_diff_config(work_dir, target_config_path):

            # Keep sync-diff aligned with the TiDB endpoints selected for this run, so isolated local reruns do not
            # accidentally compare against another default-port cluster on the machine.
            case.pipeline(
                [
                    (
                        (
                            "sed",
                            "-e",
                            f's|output-dir = ".*"|output-dir = "{work_dir}/sync_diff/output"|',
                            "-e",
                            f'/\\[data-sources.mysql1\\]/,/^/{{s/host = ".*"/host = "{case.env['UP_TIDB_HOST']}"/; s/port = [0-9][0-9]*/port = {case.env['UP_TIDB_PORT']}/;}}',
                            "-e",
                            f'/\\[data-sources.tidb0\\]/,/^/{{s/host = ".*"/host = "{case.env['DOWN_TIDB_HOST']}"/; s/port = [0-9][0-9]*/port = {case.env['DOWN_TIDB_PORT']}/;}}',
                            f"{case.directory}/conf/diff_config.toml",
                        ),
                        {"output": (target_config_path, "wb")},
                    )
                ]
            )

        def run_impl(mode, work_dir):

            if case.call("rm", "-rf", work_dir, check=False) == 0:
                case.call("mkdir", "-p", work_dir)
            case.call("start_tidb_cluster", "--workdir", work_dir)
            pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
            # Disable balance scheduler to avoid unexpected auto split/move interfering with this test.
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/scheduler/StopBalanceScheduler=return(true)"
            )
            # Always pass the freshly started upstream PD explicitly so every capture joins the test cluster
            # instead of silently falling back to the default 2379 endpoint during isolated local reruns.
            case.call(
                "run_cdc_server",
                "--workdir",
                work_dir,
                "--binary",
                case.binary,
                "--logsuffix",
                "1",
                "--addr",
                cdc_addrs[0],
                "--pd",
                pd_addr,
            )
            case.call(
                "run_cdc_server",
                "--workdir",
                work_dir,
                "--binary",
                case.binary,
                "--logsuffix",
                "2",
                "--addr",
                cdc_addrs[1],
                "--pd",
                pd_addr,
            )
            case.call(
                "run_cdc_server",
                "--workdir",
                work_dir,
                "--binary",
                case.binary,
                "--logsuffix",
                "3",
                "--addr",
                cdc_addrs[2],
                "--pd",
                pd_addr,
            )
            case.env["TICDC_RS_FAILPOINTS"] = ""
            topic_name = f"ticdc-move-table-maintainer-failover-{random.randrange(32768)}"
            match str(case.sink):
                case "kafka":
                    sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&kafka-version={case.env['KAFKA_VERSION']}"
                case "storage":
                    sink_uri = (
                        f"file://{work_dir}/storage_test/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                    )
                case "pulsar":
                    case.call("run_pulsar_cluster", work_dir, "normal")
                    sink_uri = f"pulsar://127.0.0.1:6650/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                case _:
                    sink_uri = f"mysql://normal:123456@127.0.0.1:{case.env['DOWN_TIDB_PORT']}/?max-txn-row=1"
            changefeed_config = f"{work_dir}/changefeed.toml"
            create_changefeed_config(mode, work_dir, changefeed_config)
            changefeed_id = case.pipeline(
                [
                    (("cdc_cli_changefeed", "create", f"--sink-uri={sink_uri}", f"--config={changefeed_config}"), {}),
                    (("grep", "^ID:"), {}),
                    (("head", "-n1"), {}),
                    (("awk", "{print $2}"), {}),
                ],
                capture=True,
            )
            match str(case.sink):
                case "kafka":
                    case.call("run_kafka_consumer", work_dir, sink_uri, changefeed_config)
                case "storage":
                    case.call("run_storage_consumer", work_dir, sink_uri, changefeed_config, "")
                case "pulsar":
                    case.call("run_pulsar_consumer", "--upstream-uri", sink_uri, "--config", changefeed_config)
            case.sql("CREATE DATABASE maintainer_failover_when_operator;")
            case.sql("CREATE TABLE maintainer_failover_when_operator.t1(id INT PRIMARY KEY, val VARCHAR(20));")
            # move
            case.sql("CREATE TABLE maintainer_failover_when_operator.t2(id INT PRIMARY KEY, val VARCHAR(20));")
            # split
            case.sql("CREATE TABLE maintainer_failover_when_operator.t3(id INT PRIMARY KEY, val VARCHAR(20));")
            # remove
            case.sql("CREATE TABLE maintainer_failover_when_operator.t6(id INT PRIMARY KEY, val VARCHAR(20));")
            # merge
            case.sql("split table maintainer_failover_when_operator.t2 between (1) and (100000) regions 20;")
            case.sql("split table maintainer_failover_when_operator.t6 between (1) and (100000) regions 20;")
            case.sql("INSERT INTO maintainer_failover_when_operator.t1 VALUES (1, 'a'), (2, 'b');")
            case.sql("INSERT INTO maintainer_failover_when_operator.t2 VALUES (1, 'a'), (2, 'b');")
            case.sql("INSERT INTO maintainer_failover_when_operator.t3 VALUES (1, 'a'), (2, 'b');")
            case.sql("INSERT INTO maintainer_failover_when_operator.t6 VALUES (1, 'a'), (2, 'b');")
            case.downstream_table("maintainer_failover_when_operator.t1", "300")
            case.downstream_table("maintainer_failover_when_operator.t2", "300")
            case.downstream_table("maintainer_failover_when_operator.t3", "300")
            case.downstream_table("maintainer_failover_when_operator.t6", "300")
            table_id_1 = case.call("get_table_id", "maintainer_failover_when_operator", "t1", capture=True)
            table_id_2 = case.call("get_table_id", "maintainer_failover_when_operator", "t2", capture=True)
            table_id_3 = case.call("get_table_id", "maintainer_failover_when_operator", "t3", capture=True)
            table_id_6 = case.call("get_table_id", "maintainer_failover_when_operator", "t6", capture=True)
            api_addr = cdc_addrs[0]
            maintainer_addr = get_maintainer_addr(api_addr, changefeed_id)
            if (not maintainer_addr) or (maintainer_addr == "null"):
                case.pipeline([(("echo", "failed to get maintainer address"), {"output": ("/dev/stderr", "wb")})])
                raise SystemExit(1)
            origin_addr = pick_addr_excluding(maintainer_addr, "")
            target_addr = pick_addr_excluding(maintainer_addr, origin_addr)
            if (not origin_addr) or (not target_addr):
                case.pipeline([(("echo", "failed to select origin or target addr"), {"output": ("/dev/stderr", "wb")})])
                raise SystemExit(1)
            api_addr = origin_addr
            ensure_table_single_replication(api_addr, changefeed_id, table_id_1, mode)
            ensure_table_single_replication(api_addr, changefeed_id, table_id_2, mode)
            ensure_table_single_replication(api_addr, changefeed_id, table_id_3, mode)
            ensure_table_single_replication(api_addr, changefeed_id, table_id_6, mode)
            ensure_table_on_addr(api_addr, changefeed_id, table_id_1, origin_addr, mode)
            ensure_table_on_addr(api_addr, changefeed_id, table_id_2, origin_addr, mode)
            ensure_table_on_addr(api_addr, changefeed_id, table_id_3, origin_addr, mode)
            ensure_table_on_addr(api_addr, changefeed_id, table_id_6, origin_addr, mode)
            # Prepare a dedicated split table for the merge failover scenario.
            # Steps:
            # 1) Split the table into multiple replications.
            # 2) Move all split dispatchers onto the surviving origin capture, so the merge request is persisted on a
            #    node that stays alive after the maintainer moves.
            # 3) Record the replication count before issuing merge; a blocked merge should temporarily add one more
            #    merged dispatcher, and a successful restored merge should later reduce the count by one.
            case.call("split_table_with_retry", table_id_6, changefeed_id, "10", mode)
            wait_for_table_replication_count(api_addr, changefeed_id, table_id_6, "2", "ge", mode, "60")
            case.call("move_split_table_with_retry", origin_addr, table_id_6, changefeed_id, "10", mode)
            wait_for_all_table_replications_on_addr(api_addr, changefeed_id, table_id_6, origin_addr, mode, "60")
            merge_replication_count_before = get_table_replication_count(api_addr, changefeed_id, table_id_6, mode)
            if ((not merge_replication_count_before) or (merge_replication_count_before == "null")) or (
                int(merge_replication_count_before) < 2
            ):
                case.pipeline(
                    [
                        (
                            (
                                "echo",
                                f"table {table_id_6} does not have enough replications for merge, count={merge_replication_count_before}",
                            ),
                            {"output": ("/dev/stderr", "wb")},
                        )
                    ]
                )
                raise SystemExit(1)
            case.call(
                "enable_failpoint",
                "--addr",
                origin_addr,
                "--name",
                failpoint_not_ready_to_close_dispatcher,
                "--expr",
                "return(true)",
            )
            enable_failpoint_on_all_addrs(failpoint_block_create_dispatcher, "pause")
            # Add operator: create new tables and insert some data while create-dispatcher is blocked.
            case.sql("CREATE TABLE maintainer_failover_when_operator.t4(id INT PRIMARY KEY, val VARCHAR(20));")
            case.sql("CREATE TABLE maintainer_failover_when_operator.t5(id INT PRIMARY KEY, val VARCHAR(20));")
            case.sql("INSERT INTO maintainer_failover_when_operator.t4 VALUES (1, 'a'), (2, 'b');")
            case.sql("INSERT INTO maintainer_failover_when_operator.t5 VALUES (1, 'a'), (2, 'b');")
            table_id_4 = case.call("get_table_id", "maintainer_failover_when_operator", "t4", capture=True)
            table_id_5 = case.call("get_table_id", "maintainer_failover_when_operator", "t5", capture=True)
            # Sink-independent barrier before killing maintainer:
            # Ensure the maintainer has observed the new tables and started scheduling them,
            # so the corresponding Create requests are in-flight (and will be restored after failover).
            #
            # Note: For MQ sinks (kafka/pulsar/storage), downstream table existence may be gated by watermarks which can be
            # blocked by in-flight Add operators (BlockTsForward). Therefore, do NOT check downstream table existence here.
            case.call("query_dispatcher_count", api_addr, changefeed_id, "6", "60", "ge", mode)
            scheduled_node_id_4 = wait_for_table_scheduled(api_addr, changefeed_id, table_id_4, mode)
            scheduled_node_id_5 = wait_for_table_scheduled(api_addr, changefeed_id, table_id_5, mode)
            print(f"table {table_id_4} scheduled on node {scheduled_node_id_4}", flush=True)
            print(f"table {table_id_5} scheduled on node {scheduled_node_id_5}", flush=True)
            wait_for_add_operator_inflight_in_logs(work_dir, table_id_4, "60")
            wait_for_add_operator_inflight_in_logs(work_dir, table_id_5, "60")
            # Split operator: issue split and keep it in-progress due to NotReadyToCloseDispatcher.
            last_process = case.spawn(("split_table_with_retry", table_id_2, changefeed_id, "1", mode), {})
            split_pid = last_process.pid
            case.call("move_table_with_retry", target_addr, table_id_1, changefeed_id, "10", mode, "false")
            # failpoint is enabled on origin, so the table should not move to target
            wait_for_table_on_addr(api_addr, changefeed_id, table_id_1, origin_addr, mode)
            # Merge operator: issue merge against the dedicated split table while source dispatcher close is blocked.
            # Once the merged dispatcher appears, the maintainer can be killed safely because the merge request has
            # already reached dispatcher manager state and must be restored from bootstrap on failover.
            last_process = case.spawn(("merge_table_with_retry", table_id_6, changefeed_id, "1", mode), {})
            merge_pid = last_process.pid
            wait_for_table_replication_count(
                api_addr, changefeed_id, table_id_6, str((int(merge_replication_count_before) + 1)), "ge", mode, "60"
            )
            # Remove operator: drop one table while dispatcher close is blocked.
            case.sql("DROP TABLE maintainer_failover_when_operator.t3;")
            # Give operators some time to be sent and recorded by nodes.
            time.sleep(2)
            maintainer_host = str(maintainer_addr).rpartition(":")[0]
            maintainer_port = str(maintainer_addr).partition(":")[2]
            maintainer_pid = case.call("get_cdc_pid", maintainer_host, maintainer_port, capture=True)
            case.call("kill_cdc_pid", maintainer_pid)
            new_maintainer_addr = wait_for_maintainer_move(api_addr, changefeed_id, maintainer_addr)
            print(f"maintainer moved to {new_maintainer_addr}", flush=True)
            case.call("disable_failpoint", "--addr", origin_addr, "--name", failpoint_not_ready_to_close_dispatcher)
            disable_failpoint_on_all_addrs_best_effort(failpoint_block_create_dispatcher)
            wait_for_restored_merge_operator_in_logs(work_dir, "60")
            wait_for_table_replication_count(
                api_addr, changefeed_id, table_id_6, str((int(merge_replication_count_before) - 1)), "eq", mode, "60"
            )
            case.wait(split_pid)
            case.wait(merge_pid)
            # After removing failpoints, the table should be scheduled eventually.
            # (After maintainer failover, we don't require the unfinished move operator to keep the original target.)
            scheduled_node_id = wait_for_table_scheduled(api_addr, changefeed_id, table_id_1, mode)
            print(f"table {table_id_1} scheduled on node {scheduled_node_id}", flush=True)
            case.downstream_table("maintainer_failover_when_operator.t4", "300")
            case.downstream_table("maintainer_failover_when_operator.t5", "300")
            case.downstream_table("maintainer_failover_when_operator.t6", "300")
            case.call(
                "check_table_not_exists",
                "maintainer_failover_when_operator.t3",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
                "300",
            )
            case.sql("ALTER TABLE maintainer_failover_when_operator.t1 ADD COLUMN c2 INT DEFAULT 0;")
            case.sql("UPDATE maintainer_failover_when_operator.t1 SET c2 = 1 WHERE id = 1;")
            case.sql("INSERT INTO maintainer_failover_when_operator.t1 VALUES (3, 'c', 2);")
            case.sql("INSERT INTO maintainer_failover_when_operator.t2 VALUES (3, 'c');")
            case.sql("INSERT INTO maintainer_failover_when_operator.t4 VALUES (3, 'c');")
            case.sql("INSERT INTO maintainer_failover_when_operator.t5 VALUES (3, 'c');")
            case.sql("INSERT INTO maintainer_failover_when_operator.t6 VALUES (3, 'c');")
            diff_config = f"{work_dir}/diff_config.toml"
            create_diff_config(work_dir, diff_config)
            case.call("check_sync_diff", work_dir, diff_config)
            case.call("cleanup_process", case.binary)

        def run_subcase(mode, name):

            # redo config is only supported for DB downstream
            if (int(mode) == 1) and (case.sink != "mysql"):
                print(f"[{time.strftime('%c')}] redo does not apply to sink type: {case.sink}", flush=True)
                return 0
            # Keep work_dir as "$OUT_DIR/$TEST_NAME", because many _utils scripts (e.g. run_sql) assume
            # OUT_DIR ends with TEST_NAME and will place logs under "$OUT_DIR/$TEST_NAME".
            work_dir = root_work_dir
            print(f"[{time.strftime('%c')}] <<<<<< run test case {case.name} ({name}, mode={mode}) >>>>>>", flush=True)
            run_impl(mode, work_dir)
            case.call("check_logs", case.work)
            print(
                f"[{time.strftime('%c')}] <<<<<< run test case {case.name} ({name}, mode={mode}) success! >>>>>>",
                flush=True,
            )
            case.call("stop_test", work_dir)

        run_subcase("0", "default")
        run_subcase("1", "redo")
        case.success()


if __name__ == "__main__":
    main()
