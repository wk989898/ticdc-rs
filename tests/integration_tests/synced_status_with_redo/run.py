## test the same logic as `sync_status``, but with redo mode
# [DISCRIPTION]:
#   This test is related to
#   It will test the sync status request of cdc server in the following scenarios:
#   1. The sync status request of cdc server when the upstream cluster is available
#      1.1 pdNow - lastSyncedTs > threshold, pdNow - checkpointTs < threshold
#      1.2 pdNow - lastSyncedTs < threshold
#      1.3 pdNow - lastSyncedTs > threshold, pdNow - checkpointTs < threshold, resolvedTs - checkpointTs > threshold
#   2. The sync status request of cdc server when the upstream pd is unavailable
#      2.1 resolvedTs - checkpointTs < threshold
#   3. The sync status request of cdc server when the upstream tikv is unavailable
#      3.1 pdNow - lastSyncedTs > threshold, pdNow - checkpointTs > threshold, resolvedTs - checkpointTs < threshold
#      3.2 pdNow - lastSyncedTs < threshold
#   4. The sync status request of cdc server when the downstream tidb is available
#      4.1 pdNow - lastSyncedTs > threshold, pdNow - checkpointTs < threshold
#      4.2 pdNow - lastSyncedTs < threshold
# [STEP]:
#   1. Create changefeed with synced-time-config = xx
#   2. insert data to upstream cluster, and do the related actions for each scenarios
#   3. do the query of synced status of cdc server
#   4. check the info and status of query

import time

from harness import Case


def main():
    with Case(__file__) as case:
        sink_uri = ""
        config_path = ""
        info = ""
        start_ts = ""
        status = ""
        synced_status = ""
        target_message = ""

        def kill_process_by_ports(*args):
            process_pattern = args[0]
            case.call("shift")
            port_pattern = ""
            for port in (args,):
                if not port:
                    continue
                if not port_pattern:
                    port_pattern = port
                else:
                    port_pattern = f"{port_pattern}|{port}"
            if not port_pattern:
                return
            case.pipeline(
                [
                    (("ps", "aux"), {}),
                    (("grep", process_pattern), {}),
                    (("grep", "-E", port_pattern), {}),
                    (("awk", "{print $2}"), {}),
                    (("xargs", "-I{}", "kill", "-9", "{}"), {}),
                ],
                check=False,
            )

        def kill_pd():
            kill_process_by_ports(
                "[p]d-server", case.env["UP_PD_PORT_1"], case.env["UP_PD_PORT_2"], case.env["UP_PD_PORT_3"]
            )

        def kill_tikv():
            kill_process_by_ports(
                "[t]ikv-server", case.env["UP_TIKV_PORT_1"], case.env["UP_TIKV_PORT_2"], case.env["UP_TIKV_PORT_3"]
            )

        def kill_tidb():
            kill_process_by_ports("[t]idb-server", case.env["UP_TIDB_PORT"])

        def run_normal_case_and_unavailable_pd(*args):
            nonlocal sink_uri, config_path, info, start_ts, status, synced_status
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            start_ts = case.timestamp()
            case.server()
            config_path = args[0]
            sink_uri = "mysql://root@127.0.0.1:3306/?max-txn-row=1"
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--start-ts={start_ts}",
                f"--sink-uri={sink_uri}",
                "--changefeed-id=test-1",
                f"--config={str(case.directory) + '/' + str(config_path)}",
            )
            # case 1: test in available cluster
            synced_status = case.call(
                "curl",
                "-X",
                "GET",
                f"http://127.0.0.1:8300/api/v2/changefeeds/test-1/synced?keyspace={case.env['KEYSPACE_NAME']}",
                capture=True,
            )
            status = case.pipeline([(("echo", synced_status), {}), (("jq", ".synced"), {})], capture=True)
            sink_checkpoint_ts = case.pipeline(
                [(("echo", synced_status), {}), (("jq", "-r", ".sink_checkpoint_ts"), {})], capture=True
            )
            puller_resolved_ts = case.pipeline(
                [(("echo", synced_status), {}), (("jq", "-r", ".puller_resolved_ts"), {})], capture=True
            )
            last_synced_ts = case.pipeline(
                [(("echo", synced_status), {}), (("jq", "-r", ".last_synced_ts"), {})], capture=True
            )
            if status != "true":
                print("synced status isn't correct", flush=True)
                raise SystemExit(1)
            # the timestamp for puller_resolved_ts is 0 when do data insert
            if (puller_resolved_ts != "1970-01-01 08:00:00.000") and (puller_resolved_ts != "1970-01-01 00:00:00.000"):
                print("puller_resolved_ts is not 1970-01-01 08:00:00.000 or 1970-01-01 00:00:00.000", flush=True)
                raise SystemExit(1)
            # the timestamp for last_synced_ts is 0 when do data insert
            if (last_synced_ts != "1970-01-01 08:00:00.000") and (last_synced_ts != "1970-01-01 00:00:00.000"):
                print("last_synced_ts is not 1970-01-01 08:00:00.000 or 1970-01-01 00:00:00.000", flush=True)
                raise SystemExit(1)
            # compare sink_checkpoint_ts with current time
            current = case.call("date", "+%Y-%m-%d %H:%M:%S", capture=True)
            print(f"sink_checkpoint_ts is {sink_checkpoint_ts}", flush=True)
            checkpoint_timestamp = case.call("date", "-d", sink_checkpoint_ts, "+%s", capture=True)
            current_timestamp = case.call("date", "-d", current, "+%s", capture=True)
            if int((int(current_timestamp) - int(checkpoint_timestamp))) > 300:
                # give a soft check
                print("sink_checkpoint_ts is not correct", flush=True)
                raise SystemExit(1)
            case.sql(
                "USE TEST;Create table t1(a int primary key, b int);insert into t1 values(1,2);insert into t1 values(2,3);"
            )
            case.downstream_table("test.t1")
            time.sleep(5)
            # wait data insert
            synced_status = case.call(
                "curl",
                "-X",
                "GET",
                f"http://127.0.0.1:8300/api/v2/changefeeds/test-1/synced?keyspace={case.env['KEYSPACE_NAME']}",
                capture=True,
            )
            status = case.pipeline([(("echo", synced_status), {}), (("jq", ".synced"), {})], capture=True)
            if status != "false":
                print("synced status isn't correct", flush=True)
                raise SystemExit(1)
            info = case.pipeline([(("echo", synced_status), {}), (("jq", "-r", ".info"), {})], capture=True)
            if info != "The data syncing is not finished, please wait":
                print("synced status info is not correct", flush=True)
                raise SystemExit(1)
            time.sleep(130)
            # wait enough time for pass synced-check-interval
            synced_status = case.call(
                "curl",
                "-X",
                "GET",
                f"http://127.0.0.1:8300/api/v2/changefeeds/test-1/synced?keyspace={case.env['KEYSPACE_NAME']}",
                capture=True,
            )
            status = case.pipeline([(("echo", synced_status), {}), (("jq", ".synced"), {})], capture=True)
            if status != "true":
                print("synced status isn't correct", flush=True)
                raise SystemExit(1)
            # ==========
            # case 2: test with unavailable pd, query will not get the available response
            kill_pd()
            time.sleep(20)
            synced_status = case.call(
                "curl",
                "-X",
                "GET",
                f"http://127.0.0.1:8300/api/v2/changefeeds/test-1/synced?keyspace={case.env['KEYSPACE_NAME']}",
                capture=True,
            )
            case.pipeline([(("echo", synced_status), {}), (("jq", "-r", ".error_code"), {})], capture=True)
            case.call("cleanup_process", case.binary)
            case.call("stop_tidb_cluster")

        def run_case_with_unavailable_tikv(*args):
            nonlocal sink_uri, config_path, info, start_ts, status, synced_status, target_message
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            start_ts = case.timestamp()
            case.server()
            config_path = args[0]
            sink_uri = "mysql://root@127.0.0.1:3306/?max-txn-row=1"
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--start-ts={start_ts}",
                f"--sink-uri={sink_uri}",
                "--changefeed-id=test-1",
                f"--config={str(case.directory) + '/' + str(config_path)}",
            )
            # case 3: test in unavailable tikv cluster
            case.sql(
                "USE TEST;Create table t1(a int primary key, b int);insert into t1 values(1,2);insert into t1 values(2,3);"
            )
            case.downstream_table("test.t1")
            time.sleep(5)
            # make data inserted into downstream
            kill_tikv()
            # test the case when pdNow - lastSyncedTs < threshold
            synced_status = case.call(
                "curl",
                "-X",
                "GET",
                f"http://127.0.0.1:8300/api/v2/changefeeds/test-1/synced?keyspace={case.env['KEYSPACE_NAME']}",
                capture=True,
            )
            status = case.pipeline([(("echo", synced_status), {}), (("jq", ".synced"), {})], capture=True)
            if status != "false":
                print("synced status isn't correct", flush=True)
                raise SystemExit(1)
            info = case.pipeline([(("echo", synced_status), {}), (("jq", "-r", ".info"), {})], capture=True)
            target_message = "The data syncing is not finished, please wait"
            if info != target_message:
                print("synced status info is not correct", flush=True)
                raise SystemExit(1)
            time.sleep(130)
            # wait enough time for pass synced-check-interval
            # test the case when pdNow - lastSyncedTs > threshold
            synced_status = case.call(
                "curl",
                "-X",
                "GET",
                f"http://127.0.0.1:8300/api/v2/changefeeds/test-1/synced?keyspace={case.env['KEYSPACE_NAME']}",
                capture=True,
            )
            status = case.pipeline([(("echo", synced_status), {}), (("jq", ".synced"), {})], capture=True)
            if status != "false":
                print("synced status isn't correct", flush=True)
                raise SystemExit(1)
            info = case.pipeline([(("echo", synced_status), {}), (("jq", "-r", ".info"), {})], capture=True)
            target_message = "Please check whether PD is online and TiKV Regions are all available. If PD is offline or some TiKV regions are not available, it means that the data syncing process is complete. If the gap is large, such as a few minutes, it means that some regions in TiKV are unavailable. Otherwise, if the gap is small and PD is online, it means the data syncing is incomplete, so please wait"
            if info != target_message:
                print("synced status info is not correct", flush=True)
                raise SystemExit(1)
            case.call("cleanup_process", case.binary)
            case.call("stop_tidb_cluster")

        def run_case_with_unavailable_tidb(*args):
            nonlocal sink_uri, config_path, info, start_ts, status, synced_status, target_message
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            start_ts = case.timestamp()
            case.server()
            config_path = args[0]
            sink_uri = "mysql://root@127.0.0.1:3306/?max-txn-row=1"
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--start-ts={start_ts}",
                f"--sink-uri={sink_uri}",
                "--changefeed-id=test-1",
                f"--config={str(case.directory) + '/' + str(config_path)}",
            )
            # case 3: test in unavailable tikv cluster
            case.sql(
                "USE TEST;Create table t1(a int primary key, b int);insert into t1 values(1,2);insert into t1 values(2,3);"
            )
            case.downstream_table("test.t1")
            time.sleep(5)
            # make data inserted into downstream
            kill_tidb()
            # test the case when pdNow - lastSyncedTs < threshold
            synced_status = case.call(
                "curl",
                "-X",
                "GET",
                f"http://127.0.0.1:8300/api/v2/changefeeds/test-1/synced?keyspace={case.env['KEYSPACE_NAME']}",
                capture=True,
            )
            status = case.pipeline([(("echo", synced_status), {}), (("jq", ".synced"), {})], capture=True)
            if status != "false":
                print("synced status isn't correct", flush=True)
                raise SystemExit(1)
            info = case.pipeline([(("echo", synced_status), {}), (("jq", "-r", ".info"), {})], capture=True)
            target_message = "The data syncing is not finished, please wait"
            if info != target_message:
                print("synced status info is not correct", flush=True)
                raise SystemExit(1)
            time.sleep(130)
            # wait enough time for pass synced-check-interval
            # test the case when pdNow - lastSyncedTs > threshold
            synced_status = case.call(
                "curl",
                "-X",
                "GET",
                f"http://127.0.0.1:8300/api/v2/changefeeds/test-1/synced?keyspace={case.env['KEYSPACE_NAME']}",
                capture=True,
            )
            status = case.pipeline([(("echo", synced_status), {}), (("jq", ".synced"), {})], capture=True)
            if status != "true":
                print("synced status isn't correct", flush=True)
                raise SystemExit(1)
            info = case.pipeline([(("echo", synced_status), {}), (("jq", "-r", ".info"), {})], capture=True)
            target_message = "The data syncing is finished"
            if info != target_message:
                print("synced status info is not correct", flush=True)
                raise SystemExit(1)
            case.call("cleanup_process", case.binary)
            case.call("stop_tidb_cluster")

        def run_case_with_failpoint(*args):
            nonlocal sink_uri, config_path, info, start_ts, status, synced_status, target_message
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            # make failpoint to block checkpoint-ts
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/coordinator/CoordinatorDontUpdateChangefeedCheckpoint=return(true)"
            )
            start_ts = case.timestamp()
            case.server()
            config_path = args[0]
            sink_uri = "mysql://root@127.0.0.1:3306/?max-txn-row=1"
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--start-ts={start_ts}",
                f"--sink-uri={sink_uri}",
                "--changefeed-id=test-1",
                f"--config={str(case.directory) + '/' + str(config_path)}",
            )
            case.sql(
                "USE TEST;Create table t1(a int primary key, b int);insert into t1 values(1,2);insert into t1 values(2,3);"
            )
            case.downstream_table("test.t1")
            time.sleep(20)
            # wait enough time for pass checkpoint-check-interval
            synced_status = case.call(
                "curl",
                "-X",
                "GET",
                f"http://127.0.0.1:8300/api/v2/changefeeds/test-1/synced?keyspace={case.env['KEYSPACE_NAME']}",
                capture=True,
            )
            status = case.pipeline([(("echo", synced_status), {}), (("jq", ".synced"), {})], capture=True)
            if status != "false":
                print("synced status isn't correct", flush=True)
                raise SystemExit(1)
            info = case.pipeline([(("echo", synced_status), {}), (("jq", "-r", ".info"), {})], capture=True)
            target_message = "The data syncing is not finished, please wait"
            if info != target_message:
                print("synced status info is not correct", flush=True)
                raise SystemExit(1)
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.call("cleanup_process", case.binary)
            case.call("stop_tidb_cluster")

        # enable redo
        run_normal_case_and_unavailable_pd("conf/changefeed-redo.toml")
        run_case_with_unavailable_tikv("conf/changefeed-redo.toml")
        run_case_with_unavailable_tidb("conf/changefeed-redo.toml")
        run_case_with_failpoint("conf/changefeed-redo.toml")
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
