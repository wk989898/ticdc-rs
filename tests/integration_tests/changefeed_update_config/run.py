## this case is used to verify the new changefeed config afer update changefeed take effect. Such as filter or split table

import random
import time

from harness import Case
from credentials import check_credentials


def main():
    with Case(__file__) as case:
        args = (case.sink,)

        def prepare():
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            # start two cdc servers to enable multi-dispatcher scenario
            case.server("--logsuffix", "0", "--addr", "127.0.0.1:8300")
            case.server("--logsuffix", "1", "--addr", "127.0.0.1:8301")
            # initialize upstream data with one split table
            case.sql_file("data/pre.sql")
            case.sql_file("data/pre.sql", "DOWN")

        def create_changefeed():
            topic_name = f"ticdc-changefeed-update-config-{random.randrange(32768)}"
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
            # create with initial filter config [*.*]
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--sink-uri={sink_uri}",
                "-c",
                "test",
                f"--config={str(case.directory) + '/conf/changefeed_init.toml'}",
            )
            match str(case.sink):
                case "kafka":
                    case.call(
                        "run_kafka_consumer",
                        case.work,
                        f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760",
                        f"{case.directory}/conf/changefeed_init.toml",
                    )
                case "storage":
                    case.call(
                        "run_storage_consumer", case.work, sink_uri, f"{case.directory}/conf/changefeed_init.toml", ""
                    )
                case "pulsar":
                    case.call(
                        "run_pulsar_consumer",
                        "--upstream-uri",
                        sink_uri,
                        "--config",
                        f"{case.directory}/conf/changefeed_init.toml",
                    )

        def write_data_round():
            # write some rows to ensure replication
            case.sql("insert into split_region.test1(id) values (101),(102),(103),(104),(105)")

        def write_data_round2():
            # write some rows to ensure replication
            case.sql("insert into split_region.test1(id) values (1101),(1102),(1013),(1104),(1015)")

        def check_dispatcher_gt_two():
            ipAddr = "127.0.0.1:8300"
            changefeedID = "test"
            retry = "60"
            count = "0"
            while int(count) < int(retry):
                ans = case.pipeline(
                    [
                        (
                            (
                                "curl",
                                "-s",
                                "-X",
                                "GET",
                                f"http://{ipAddr}/api/v2/changefeeds/{changefeedID}/get_dispatcher_count?mode=0&keyspace={case.env['KEYSPACE_NAME']}",
                            ),
                            {},
                        )
                    ],
                    capture=True,
                    check=False,
                )
                print(ans, flush=True)
                value = case.pipeline([(("echo", ans), {}), (("jq", "-r", ".count"), {})], capture=True)
                if (value != "null") and (int(value) > 2):
                    return 0
                time.sleep(2)
                count = int(count) + 1
            raise AssertionError("dispatcher count not greater than 2 after retries")

        def main(*args):
            prepare()
            create_changefeed()
            # sync part of data under default config
            write_data_round()
            # pause, update config (add filter [!test.*] with scheduler), then resume
            case.call("cdc_cli_changefeed", "pause", "-c", "test")
            case.retry(10, "check_changefeed_state", case.env["PD"], "test", "stopped", "null")
            case.call(
                "cdc_cli_changefeed",
                "update",
                "-c",
                "test",
                f"--config={str(case.directory) + '/conf/changefeed.toml'}",
                "--no-confirm",
            )
            case.call("cdc_cli_changefeed", "resume", "-c", "test")
            # record current tso, then create a new upstream table to be filtered
            current_tso = case.timestamp()
            case.sql("create database if not exists test; create table if not exists test.t1(id int primary key);")
            # continue to write data after resume to advance checkpoint
            write_data_round2()
            # wait until checkpoint tso exceeds the recorded tso
            retry = "60"
            cnt = "0"
            while int(cnt) < int(retry):
                checkpoint = case.pipeline(
                    [
                        (("cdc_cli_changefeed", "query", "-c", "test"), {}),
                        (("jq", "-r", ".checkpoint_tso"), {}),
                    ],
                    capture=True,
                )
                if (checkpoint != "null") and (int(checkpoint) > int(current_tso)):
                    break
                time.sleep(2)
                cnt = int(cnt) + 1
            if int(cnt) >= int(retry):
                print(
                    f"checkpoint tso did not exceed current tso in time: checkpoint={checkpoint}, current_tso={current_tso}",
                    flush=True,
                )
                raise SystemExit(1)
            # ensure downstream does NOT have filtered table
            case.call("check_table_not_exists", "test.t1", case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"])
            # check data consistency
            case.compare("conf/diff_config.toml", "60")
            # check dispatcher count > 2
            check_dispatcher_gt_two()
            check_credentials(case)
            case.call("cleanup_process", case.binary)

        main(*args)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
