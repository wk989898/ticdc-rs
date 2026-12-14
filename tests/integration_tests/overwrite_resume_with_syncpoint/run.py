# the script test when we enable syncpoint, and pause the changefeed,
# then resume with a forward checkpoint, to ensure the changefeed can be sync correctly.

import time

from harness import Case


def main():
    with Case(__file__) as case:
        checkpoint1 = ""

        def check_ts_forward(*args):
            nonlocal checkpoint1
            changefeedid = args[0]
            rts1 = case.pipeline(
                [
                    (("cdc_cli_changefeed", "query", f"--changefeed-id={changefeedid}"), {}),
                    (("jq", ".resolved_ts"), {}),
                ],
                capture=True,
            )
            checkpoint1 = case.pipeline(
                [
                    (("cdc_cli_changefeed", "query", f"--changefeed-id={changefeedid}"), {}),
                    (("jq", ".checkpoint_tso"), {}),
                ],
                capture=True,
            )
            time.sleep(5)
            rts2 = case.pipeline(
                [
                    (("cdc_cli_changefeed", "query", f"--changefeed-id={changefeedid}"), {}),
                    (("jq", ".resolved_ts"), {}),
                ],
                capture=True,
            )
            checkpoint2 = case.pipeline(
                [
                    (("cdc_cli_changefeed", "query", f"--changefeed-id={changefeedid}"), {}),
                    (("jq", ".checkpoint_tso"), {}),
                ],
                capture=True,
            )
            if (rts1 != "null") and (rts1 != "0"):
                if (int(rts1) != int(rts2)) or (int(checkpoint1) != int(checkpoint2)):
                    print(
                        f"changefeed is working normally rts: {rts1}->{rts2} checkpoint: {checkpoint1}->{checkpoint2}",
                        flush=True,
                    )
                    return
            raise SystemExit(1)

        def run():
            nonlocal checkpoint1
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
            check_ts_forward("test4")
            case.call("cdc_cli_changefeed", "pause", "--changefeed-id=test4")
            time.sleep(15)
            checkpoint1 = case.pipeline(
                [
                    (("cdc_cli_changefeed", "query", "--changefeed-id=test4"), {}),
                    (("jq", ".checkpoint_tso"), {}),
                ],
                capture=True,
            )
            # add a large number to avoid the problem of losing precision when jq processing large integers
            checkpoint1 = int(checkpoint1) + 1000000
            # resume a forward checkpointTs
            case.call(
                "cdc_cli_changefeed",
                "resume",
                "--changefeed-id=test4",
                "--no-confirm",
                f"--overwrite-checkpoint-ts={checkpoint1}",
            )
            check_ts_forward("test4")
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
