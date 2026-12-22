# the script test when we enable syncpoint, and pause the changefeed,
# then resume with a forward checkpoint, to ensure the changefeed can be sync correctly.

import time

from harness import Case


def main():
    with Case(__file__) as case:
        def timestamps():
            status = case.cdc_json("cdc_cli_changefeed", "query", "--changefeed-id=test4")
            return status["resolved_ts"], status["checkpoint_tso"]

        def check_ts_forward(min_checkpoint=0):
            before = None

            def advanced():
                nonlocal before
                resolved, checkpoint = timestamps()
                if not resolved or not checkpoint or checkpoint < min_checkpoint:
                    return False
                if before is None:
                    before = resolved, checkpoint
                    return False
                if resolved <= before[0] or checkpoint <= before[1]:
                    return False
                print(
                    f"changefeed is working normally rts: {before[0]}->{resolved} checkpoint: {before[1]}->{checkpoint}",
                    flush=True,
                )
                return True

            # Allow for subscription startup and a full 30-second sync point interval.
            case.wait_for(31, advanced, interval=2)

        def run():
            # No need to test kafka and storage sink.
            if case.sink != "mysql":
                case.skip("unsupported configuration")
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.server()
            sink_uri = "mysql://root@127.0.0.1:3306/"
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--sink-uri={sink_uri}",
                f"--config={case.directory}/conf/changefeed.toml",
                "--changefeed-id=test4",
            )
            check_ts_forward()
            case.call("cdc_cli_changefeed", "pause", "--changefeed-id=test4")
            time.sleep(15)
            _, paused_checkpoint = timestamps()
            forward_checkpoint = paused_checkpoint + 1_000_000
            # resume a forward checkpointTs
            case.call(
                "cdc_cli_changefeed",
                "resume",
                "--changefeed-id=test4",
                "--no-confirm",
                f"--overwrite-checkpoint-ts={forward_checkpoint}",
            )
            check_ts_forward(forward_checkpoint)
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
