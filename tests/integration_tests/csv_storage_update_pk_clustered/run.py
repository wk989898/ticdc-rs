import time

from harness import Case


def main():
    with Case(__file__) as case:

        def run_changefeed(changefeed_id, start_ts, expected_split_count):

            sink_uri = f"file://{case.work}/storage_test/{changefeed_id}?flush-interval=5s"
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--start-ts={start_ts}",
                f"--sink-uri={sink_uri}",
                f"--config={case.directory}/conf/",
                "changefeed_id.toml",
                "-c",
                changefeed_id,
            )
            case.call(
                "run_storage_consumer",
                case.work,
                sink_uri,
                f"{case.directory}/conf/",
                "changefeed_id.toml",
                changefeed_id,
            )
            time.sleep(8)
            case.compare("conf/diff_config.toml", "100")
            real_split_count = case.pipeline(
                [(("grep", "split update event", f"{case.work}/cdc.log"), {}), (("wc", "-l"), {})], capture=True
            )
            if int(real_split_count) != int(expected_split_count):
                print(f"expected split count {expected_split_count}, real split count {real_split_count}", flush=True)
                raise SystemExit(1)
            case.sql("drop database if exists test", "DOWN")

        def run():
            if case.sink != "storage":
                case.skip("unsupported configuration")
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.server()
            start_ts = case.timestamp()
            case.sql_file("data/prepare.sql")
            case.sql_file("data/run.sql")
            run_changefeed("changefeed1", start_ts, "5")
            run_changefeed("changefeed2", start_ts, "5")
            run_changefeed("changefeed3", start_ts, "5")
            run_changefeed("changefeed4", start_ts, "10")

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
