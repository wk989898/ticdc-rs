from pathlib import Path
import time

from harness import Case


def main():
    with Case(__file__) as case:
        # This integration test covers bootstrap retry handling after an initial
        # bootstrap failure.
        #
        # Steps:
        # 1. Start one ticdc-rs node with a schema store failpoint that keeps bootstrap
        #    failing with ErrSnapshotLostByGC on the maintainer node.
        # 2. Create a mysql sink changefeed and wait until bootstrap fails with
        #    ErrSnapshotLostByGC.
        # 3. Start the second node after the failed bootstrap observer has captured
        #    the initial membership so the new node triggers another bootstrap round.
        # 4. Verify logs contain the retry path:
        #    maintainer node changed -> bootstrap response -> handle bootstrap response.
        # 5. Verify both ticdc-rs servers keep running and the changefeed remains failed
        #    with ErrSnapshotLostByGC.
        max_retries = "20"
        failpoint_block_before_stop_changefeed = "ticdc-rs/coordinator/BlockBeforeStopChangefeed"
        pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
        sink_uri = "mysql://normal:123456@127.0.0.1:3306/"

        def check_node_change_triggers_bootstrap(work_dir):

            for file in sorted(Path(work_dir).glob("cdc*.log")):
                if not (Path(file).is_file()):
                    continue
                if (
                    case.call(
                        "awk",
                        "\n\t\t\t/maintainer node changed/ {\n\t\t\t\tnodeChanged = 1\n\t\t\t\tgotResp = 0\n\t\t\t\thandled = 0\n\t\t\t}\n\t\t\tnodeChanged && /maintainer received bootstrap response/ {\n\t\t\t\tgotResp = 1\n\t\t\t}\n\t\t\tnodeChanged && gotResp && /handle bootstrap response/ {\n\t\t\t\thandled = 1\n\t\t\t\texit 0\n\t\t\t}\n\t\t\tEND {\n\t\t\t\texit handled ? 0 : 1\n\t\t\t}\n\t\t",
                        file,
                        check=False,
                    )
                    == 0
                ):
                    return 0
            return 1

        def run():
            if case.sink != "mysql":
                case.skip("unsupported configuration")
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/schema/getAllPhysicalTablesGCFastFail=return(true)"
            )
            case.server("--logsuffix", "0")
            case.call(
                "enable_failpoint",
                "--addr",
                "127.0.0.1:8300",
                "--name",
                failpoint_block_before_stop_changefeed,
                "--expr",
                "pause",
            )
            case.sql("CREATE DATABASE bootstrap_retry_after_error;")
            case.sql("CREATE TABLE bootstrap_retry_after_error.t1(id INT PRIMARY KEY, val INT);")
            case.sql("CREATE DATABASE bootstrap_retry_after_error;", "DOWN")
            case.sql("CREATE TABLE bootstrap_retry_after_error.t1(id INT PRIMARY KEY, val INT);", "DOWN")
            case.call("cdc_cli_changefeed", "create", f"--sink-uri={sink_uri}", "-c", "test")
            case.wait_for(
                int(max_retries),
                lambda: case.call("grep", "-Eq", "ErrSnapshotLostByGC", *case.glob(f"{case.work}/cdc*.log"), check=False) == 0,
            )
            # The GC error is logged before the observer snapshots the captures.
            # Wait for its stop failpoint so node 1 cannot enter the initial snapshot.
            case.wait_for(
                int(max_retries),
                lambda: case.call(
                    "grep", "-Fq", "inject BlockBeforeStopChangefeed pause", case.work / "cdc0.log", check=False
                ) == 0,
                interval=1,
            )
            # Start the second node without the schema-store failpoint. The retry still
            # fails because the maintainer is running on the first node, which keeps the
            # bootstrap error active while we verify node scheduling triggers another
            # bootstrap round.
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.server("--logsuffix", "1", "--addr", "127.0.0.1:8301", "--pd", pd_addr)
            case.wait_for(int(max_retries), lambda: check_node_change_triggers_bootstrap(case.work) in (None, 0))
            case.call("disable_failpoint", "--addr", "127.0.0.1:8300", "--name", failpoint_block_before_stop_changefeed)
            case.wait_for(
                int(max_retries),
                lambda: case.pipeline(
                    [(("get_cdc_pid", "127.0.0.1", "8300"), {"output": ("/dev/null", "wb")})], check=False
                )
                == 0,
            )
            case.wait_for(
                int(max_retries),
                lambda: case.pipeline(
                    [(("get_cdc_pid", "127.0.0.1", "8301"), {"output": ("/dev/null", "wb")})], check=False
                )
                == 0,
            )
            # sleep for a while to let the logs flush
            time.sleep(10)
            case.wait_for(
                int(max_retries),
                lambda: case.call(
                    "check_changefeed_state", pd_addr, "test", "failed", "ErrSnapshotLostByGC", "", check=False
                )
                == 0,
            )

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
