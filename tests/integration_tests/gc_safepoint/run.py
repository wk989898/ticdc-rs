# This integration test verifies the GC (Garbage Collection) safepoint behavior when ticdc-rs is running in a cluster.
# It tests:
# 1. Safepoint advances normally when changefeeds are running
# 2. Safepoint stops advancing when all changefeeds are paused
# 3. Safepoint resumes advancing when paused changefeeds are resumed
# 4. Safepoint remains static when there's at least one paused changefeed, even if new changefeeds are created
# 5. Safepoint advances again after removing paused changefeeds
# 6. Safepoint is cleared when all changefeeds are removed
# The test supports multiple sink types (kafka, storage, pulsar, mysql) and includes data sync verification.

import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        pd_addr = ""
        pd_cluster_id = ""
        safe_point1 = ""
        safe_point2 = ""
        max_retries = "30"

        def get_safepoint(*args):
            nonlocal pd_addr, pd_cluster_id
            pd_addr = args[0]
            pd_cluster_id = args[1]
            safe_point = case.pipeline(
                [
                    (
                        (
                            "etcdctl",
                            f"--endpoints={pd_addr}",
                            "get",
                            f"/pd/{pd_cluster_id}/gc/safe_point/service/ticdc-default",
                            "--prefix",
                        ),
                        {"env": {"ETCDCTL_API": "3"}},
                    ),
                    (("grep", "-oE", 'safe_point":[0-9]+'), {}),
                    (("grep", "-oE", "[0-9]+"), {}),
                ],
                capture=True,
            )
            return str(safe_point)

        def clear_gc_worker_safepoint(*args):
            nonlocal pd_addr, pd_cluster_id
            pd_addr = args[0]
            pd_cluster_id = args[1]
            case.pipeline(
                [
                    (
                        (
                            "etcdctl",
                            f"--endpoints={pd_addr}",
                            "del",
                            f"/pd/{pd_cluster_id}/gc/safe_point/service/ticdc",
                        ),
                        {"env": {"ETCDCTL_API": "3"}},
                    )
                ]
            )

        def check_safepoint_cleared(*args):
            nonlocal pd_addr, pd_cluster_id
            pd_addr = args[0]
            pd_cluster_id = args[1]
            query = case.pipeline(
                [
                    (
                        (
                            "etcdctl",
                            f"--endpoints={pd_addr}",
                            "get",
                            f"/pd/{pd_cluster_id}/gc/safe_point/service/ticdc",
                        ),
                        {"env": {"ETCDCTL_API": "3"}},
                    )
                ],
                capture=True,
            )
            if not (not query):
                print(f"gc safepoint is not cleared: {query}", flush=True)

        def check_safepoint_forward(*args):
            nonlocal pd_addr, pd_cluster_id, safe_point1, safe_point2
            pd_addr = args[0]
            pd_cluster_id = args[1]
            safe_point1 = args[2]
            time.sleep(1)
            safe_point2 = get_safepoint(pd_addr, pd_cluster_id)
            if safe_point1 == safe_point2:
                print(f"safepoint {safe_point1} is not forward", flush=True)
                return 1

        def check_safepoint_equal(*args):
            nonlocal pd_addr, pd_cluster_id, safe_point1, safe_point2
            pd_addr = args[0]
            pd_cluster_id = args[1]
            safe_point1 = get_safepoint(pd_addr, pd_cluster_id)
            for i in range(1, 3 + 1):
                time.sleep(1)
                safe_point2 = get_safepoint(pd_addr, pd_cluster_id)
                if safe_point1 != safe_point2:
                    print(f"safepoint is unexpected forward: {safe_point1} -> {safe_point2}", flush=True)
                    return 1

        def run():
            nonlocal pd_addr, pd_cluster_id
            if case.env["NEXT_GEN"] == "1":
                return
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
            topic_name = f"ticdc-gc-safepoint-{random.randrange(32768)}"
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
            # Speed up the coordinator GC tick interval to make the test finish quickly.
            # The test checks GC safepoint changes within seconds (see check_safepoint_forward / check_safepoint_equal).
            case.env["TICDC_RS_FAILPOINTS"] = "ticdc-rs/coordinator/InjectUpdateGCTickerInterval=return(5)"
            case.server("--addr", "127.0.0.1:8300", "--pd", pd_addr)
            changefeed_id = case.pipeline(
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
            pd_cluster_id = case.pipeline(
                [
                    (("curl", "-s", f"{pd_addr}/pd/api/v1/cluster"), {}),
                    (("grep", "-oE", 'id":\\s[0-9]+'), {}),
                    (("grep", "-oE", "[0-9]+"), {}),
                ],
                capture=True,
            )
            clear_gc_worker_safepoint(pd_addr, pd_cluster_id)
            case.sql("CREATE DATABASE gc_safepoint;")
            case.sql("CREATE table gc_safepoint.simple(id int primary key auto_increment, val int);")
            case.sql("INSERT INTO gc_safepoint.simple VALUES (),();")
            case.compare("conf/diff_config.toml")
            start_safepoint = get_safepoint(pd_addr, pd_cluster_id)
            case.wait_for(
                int(max_retries), lambda: check_safepoint_forward(pd_addr, pd_cluster_id, start_safepoint) in (None, 0)
            )
            # after the changefeed is paused, the safe_point will be not updated
            case.call("cdc_cli_changefeed", "pause", f"--changefeed-id={changefeed_id}", f"--pd={pd_addr}")
            case.retry(int(max_retries), "check_changefeed_state", pd_addr, changefeed_id, "stopped", "null", "")
            case.wait_for(int(max_retries), lambda: check_safepoint_equal(pd_addr, pd_cluster_id) in (None, 0))
            # resume changefeed will recover the safe_point forward
            case.call("cdc_cli_changefeed", "resume", f"--changefeed-id={changefeed_id}", f"--pd={pd_addr}")
            case.retry(int(max_retries), "check_changefeed_state", pd_addr, changefeed_id, "normal", "null", "")
            start_safepoint = get_safepoint(pd_addr, pd_cluster_id)
            case.wait_for(
                int(max_retries), lambda: check_safepoint_forward(pd_addr, pd_cluster_id, start_safepoint) in (None, 0)
            )
            case.call("cdc_cli_changefeed", "pause", f"--changefeed-id={changefeed_id}", f"--pd={pd_addr}")
            case.retry(int(max_retries), "check_changefeed_state", pd_addr, changefeed_id, "stopped", "null", "")
            # create another changefeed, because there exists a paused changefeed,
            # the safe_point still does not forward
            changefeed_id2 = case.pipeline(
                [
                    (("cdc_cli_changefeed", "create", f"--pd={pd_addr}", f"--sink-uri={sink_uri}"), {}),
                    (("grep", "^ID:"), {}),
                    (("head", "-n1"), {}),
                    (("awk", "{print $2}"), {}),
                ],
                capture=True,
            )
            case.retry(int(max_retries), "check_changefeed_state", pd_addr, changefeed_id2, "normal", "null", "")
            case.wait_for(int(max_retries), lambda: check_safepoint_equal(pd_addr, pd_cluster_id) in (None, 0))
            # remove paused changefeed, the safe_point forward will recover
            case.call("cdc_cli_changefeed", "remove", f"--changefeed-id={changefeed_id}", f"--pd={pd_addr}")
            start_safepoint = get_safepoint(pd_addr, pd_cluster_id)
            case.wait_for(
                int(max_retries), lambda: check_safepoint_forward(pd_addr, pd_cluster_id, start_safepoint) in (None, 0)
            )
            # remove all changefeeds, the safe_point will be cleared
            case.call("cdc_cli_changefeed", "remove", f"--changefeed-id={changefeed_id2}", f"--pd={pd_addr}")
            case.wait_for(int(max_retries), lambda: check_safepoint_cleared(pd_addr, pd_cluster_id) in (None, 0))
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
