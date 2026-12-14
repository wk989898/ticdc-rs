import json
import random

from harness import Case


def main():
    with Case(__file__) as case:
        max_retries = 20
        pd = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"

        def check_listing(survivor=None):
            entries = case.cdc_json("cdc_cli_changefeed", "list", f"--pd={pd}")
            if survivor is None:
                matches = entries == []
            else:
                matches = (isinstance(entries, list) and len(entries) == 1 and entries[0]["id"] == survivor
                           and entries[0]["summary"]["state"] == "warning")
            if matches:
                print(f"VERIFIED_CHANGEFEED_LIST {json.dumps(entries, separators=(',', ':'))}", flush=True)
            return matches

        def run():
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            start_ts = case.timestamp()
            case.sql("CREATE DATABASE changefeed_error;")
            case.call(
                "python3",
                "-B",
                f"{case.directory}/../_utils/workloads/ycsb.py",
                "load",
                "-P",
                f"{case.directory}/conf/workload",
                "-p",
                f"mysql.host={case.env['UP_TIDB_HOST']}",
                "-p",
                f"mysql.port={case.env['UP_TIDB_PORT']}",
                "-p",
                "mysql.user=root",
                "-p",
                "mysql.db=changefeed_error",
            )
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/schema/getAllPhysicalTablesGCFastFail=1*return(true)"
            )
            case.server()
            # capture_pid=$(ps -C $CDC_BINARY -o pid= | awk '{print $1}')
            topic_name = f"ticdc-sink-retry-test-{random.randrange(32768)}"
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
            changefeedid = "changefeed-error"
            case.call(
                "cdc_cli_changefeed", "create", f"--start-ts={start_ts}", f"--sink-uri={sink_uri}", "-c", changefeedid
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
            # CASE 1: Test unretryable error
            print("Start case 1: Test unretryable error", flush=True)
            case.retry(
                int(max_retries),
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                changefeedid,
                "failed",
                "[CDC:ErrSnapshotLostByGC]",
                "",
            )
            case.call("cdc_cli_changefeed", "resume", "-c", changefeedid)
            case.downstream_table("changefeed_error.usertable")
            case.compare("conf/diff_config.toml")
            case.call(
                "python3",
                "-B",
                f"{case.directory}/../_utils/workloads/ycsb.py",
                "load",
                "-P",
                f"{case.directory}/conf/workload",
                "-p",
                f"mysql.host={case.env['UP_TIDB_HOST']}",
                "-p",
                f"mysql.port={case.env['UP_TIDB_PORT']}",
                "-p",
                "mysql.user=root",
                "-p",
                "mysql.db=changefeed_error",
            )
            case.compare("conf/diff_config.toml")
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.call("cleanup_process", case.binary)
            # make sure old capture key and old owner key expire in etcd
            case.wait_for(
                int(max_retries),
                lambda: case.call(
                    "check_etcd_meta_not_exist", "/tidb/cdc/default/__cdc_meta__/capture", "capture", check=False
                )
                == 0,
            )
            case.wait_for(
                int(max_retries),
                lambda: case.call(
                    "check_etcd_meta_not_exist", "/tidb/cdc/default/__cdc_meta__/owner", "owner", check=False
                )
                == 0,
            )
            print("Pass case 1", flush=True)
            # CASE 2: Test retryable error
            print("Start case 2: Test retryable error", flush=True)
            case.env["TICDC_RS_FAILPOINTS"] = "ticdc-rs/maintainer/NewChangefeedRetryError=return(true)"
            case.server()
            case.retry(
                int(max_retries),
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                changefeedid,
                "warning",
                "failpoint injected retriable error",
                "",
            )
            # try to create another changefeed to make sure the coordinator is not stuck
            changefeedid_2 = "changefeed-error-2"
            case.call(
                "cdc_cli_changefeed", "create", f"--start-ts={start_ts}", f"--sink-uri={sink_uri}", "-c", changefeedid_2
            )
            case.retry(
                int(max_retries),
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                changefeedid_2,
                "warning",
                "failpoint injected retriable error",
                "",
            )
            case.call("cdc_cli_changefeed", "remove", "-c", changefeedid)
            case.wait_for(
                int(max_retries),
                lambda: check_listing(changefeedid_2),
            )
            case.call("cdc_cli_changefeed", "remove", "-c", changefeedid_2)
            case.wait_for(
                int(max_retries),
                check_listing,
            )
            # test changefeed remove twice, and it should return "Changefeed not found"
            result = case.call("cdc_cli_changefeed", "remove", "-c", changefeedid_2, capture=True)
            if "Changefeed not found" not in str(result):
                print(
                    f"changefeeed remove result is expected to contains 'Changefeed not found',             but actually got {result}",
                    flush=True,
                )
                raise SystemExit(1)
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.call("cleanup_process", case.binary)
            case.wait_for(
                int(max_retries),
                lambda: case.call(
                    "check_etcd_meta_not_exist", "/tidb/cdc/default/__cdc_meta__/owner", "owner", check=False
                )
                == 0,
            )
            print("Pass case 2", flush=True)
            # CASE 3: updating GC safepoint failure case
            print("Start case 3: updating GC safepoint failure case", flush=True)
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/gc/InjectActualGCSafePoint=return(9223372036854775807)"
            )
            case.server()
            changefeedid_3 = "changefeed-error-3"
            case.call(
                "cdc_cli_changefeed", "create", f"--start-ts={start_ts}", f"--sink-uri={sink_uri}", "-c", changefeedid_3
            )
            case.retry(
                int(max_retries),
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                changefeedid_3,
                "failed",
                "[CDC:ErrSnapshotLostByGC]",
                "",
            )
            case.call("cdc_cli_changefeed", "remove", "-c", changefeedid_3)
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.call("cleanup_process", case.binary)
            print("Pass case 3", flush=True)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
