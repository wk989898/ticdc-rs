# This test is aimed to test the splitable check for split tables.
# 1. We start two ticdc-rs servers, and create a table with some data and multiple regions.
# 2. We enable the split table param, and start a changefeed.
# 3. We execute some normal DDLs and DMLs first (add/drop columns that don't break splitable).
# 4. Then we execute a DDL that will break splitable (add unique key), which should cause an error.
# 5. We verify that the changefeed reports the expected error.

import random
import time

from harness import Case


def main():
    with Case(__file__) as case:

        def prepare():
            case.call("stop_tidb_cluster")
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.server("--logsuffix", "0", "--addr", "127.0.0.1:8300")
            case.server("--logsuffix", "1", "--addr", "127.0.0.1:8301")
            # Create tables and split them into multiple regions
            case.sql_file("data/pre.sql")
            case.sql_file("data/pre.sql", "DOWN")
            case.compare("conf/diff_config.toml", "500")
            # Round1-specific resources are prepared by helper functions later

        def build_sink_and_create_changefeed(cf_id, cfg_path, topic_prefix):
            # args: changefeed_id, config_path, topic_prefix

            topic_name = f"{topic_prefix}-{random.randrange(32768)}"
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
                    sink_uri = "mysql://root:@127.0.0.1:3306/"
            time.sleep(10)
            case.call("cdc_cli_changefeed", "create", f"--sink-uri={sink_uri}", "-c", cf_id, f"--config={cfg_path}")
            match str(case.sink):
                case "kafka":
                    case.call(
                        "run_kafka_consumer",
                        case.work,
                        f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760",
                        cfg_path,
                    )
                case "storage":
                    case.call("run_storage_consumer", case.work, sink_uri, cfg_path, "")
                case "pulsar":
                    case.call("run_pulsar_consumer", "--upstream-uri", sink_uri, f"--config={cfg_path}")

        def run_normal_ops_and_check(cf_id):
            # args: changefeed_id

            print("Executing normal DDLs and DMLs...", flush=True)
            case.sql_file("data/normal_ddls.sql")
            case.sql_file("data/dmls.sql")
            time.sleep(10)
            case.retry(
                20,
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                cf_id,
                "normal",
                "null",
                "",
            )

        def run_problematic_and_assert(cf_id, mode):
            # args: changefeed_id, mode
            # mode: enforce -> expect failed; disabled -> kafka expect normal, others failed

            print("Executing DDL that will break splitable...", flush=True)
            case.sql_file("data/problematic_ddls.sql")
            if mode == "enforce":
                case.retry(
                    20,
                    "check_changefeed_state",
                    f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                    cf_id,
                    "failed",
                    "splitable",
                    "",
                )
            else:
                match str(case.sink):
                    case "mysql":
                        case.retry(
                            20,
                            "check_changefeed_state",
                            f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                            cf_id,
                            "failed",
                            "splitable",
                            "",
                        )
                    case _:
                        case.retry(
                            20,
                            "check_changefeed_state",
                            f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                            cf_id,
                            "normal",
                            "null",
                            "",
                        )

        def round_with_enable_splittable_check():
            prepare()
            build_sink_and_create_changefeed(
                "test", f"{case.directory}/conf/changefeed.toml", "ticdc-split-table-check"
            )
            run_normal_ops_and_check("test")
            run_problematic_and_assert("test", "enforce")
            print("SUCCESS: Changefeed correctly reported splitable violation error", flush=True)
            case.call("cleanup_process", case.binary)

        def round_without_enable_splittable_check():
            prepare()
            build_sink_and_create_changefeed(
                "test-disable", f"{case.directory}/conf/changefeed_disable.toml", "ticdc-split-table-check-disable"
            )
            run_normal_ops_and_check("test-disable")
            run_problematic_and_assert("test-disable", "disabled")
            print("[Round2] SUCCESS: Changefeed behaved as expected with splittable check disabled", flush=True)
            case.call("cleanup_process", case.binary)

        round_with_enable_splittable_check()
        round_without_enable_splittable_check()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
