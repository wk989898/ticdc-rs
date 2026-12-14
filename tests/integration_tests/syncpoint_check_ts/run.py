# [DISCRIPTION]:
#   The test is used to check the first sync point ts value when we set different SyncPointInterval
# [STEP]:
#   1. Create changefeed with --sync-point --sync-interval=30s
#   2. After test, get fisrt syncpoints from tidb_cdc.syncpoint_v1
#   3. check the first syncpoint ts value

import time

from harness import Case


def main():
    with Case(__file__) as case:
        log_file = f"{case.work}/sql_res.{case.name}.log"

        def run():
            if case.sink != "mysql":
                print("kafka downstream isn't support syncpoint record", flush=True)
                return
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.sql("SET GLOBAL tidb_enable_external_ts_read = on;", "DOWN")
            start_ts = case.timestamp()
            case.server()
            # this test contains `set global tidb_external_ts = ?` , which requires super privilege, so we
            # can't use the normal user
            sink_uri = "mysql://root@127.0.0.1:3306/?max-txn-row=1"
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--start-ts={start_ts}",
                f"--sink-uri={sink_uri}",
                f"--config={str(case.directory) + '/conf/changefeed.toml'}",
            )
            case.sql("SET GLOBAL tidb_enable_external_ts_read = off;", "DOWN")
            time.sleep(60)
            case.sql("SELECT primary_ts, secondary_ts FROM tidb_cdc.syncpoint_v1 order by primary_ts limit 1;", "DOWN")
            print("____________________________________", flush=True)
            case.call("cat", log_file)
            primary_ts = [
                case.pipeline(
                    [(("grep", "primary_ts", log_file), {}), (("awk", "-F", ": ", "{print $2}"), {})], capture=True
                )
            ]
            print("primary_ts is ", primary_ts, "start_ts is ", start_ts, flush=True)
            shifted_primary_ts = int(primary_ts) >> 18
            if int((int(shifted_primary_ts) % 30000)) == 0:
                pre_primary_ts = int(primary_ts) >> (18 - 30000)
                pre_primary_ts = int(pre_primary_ts) << 18
                if int(pre_primary_ts) < int(start_ts):
                    print("check successfully", flush=True)
                else:
                    print(
                        "primary ts is not correct, there should be a smaller primary ts as the first sync point ts",
                        flush=True,
                    )
                    raise SystemExit(1)
            else:
                print(
                    "primary ts is not correct, the difference between it and the time.Unix(0,0) should be the integer multiples of the syncPointInterval ",
                    flush=True,
                )
                raise SystemExit(1)
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
