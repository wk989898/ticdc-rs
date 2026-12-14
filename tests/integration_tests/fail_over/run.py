# This case is used to test the fail-over feature of ticdc-rs.
# The test just test the basic normal fail-over process
# (kill cdc node and start it again | two node, kill one and restart this one )

import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        sink_uri = ""
        topic_name = ""
        start_ts = ""
        ## One ticdc-rs, and kill/restart the cdc node

        def failOverOnlyOneNode():
            nonlocal sink_uri, topic_name, start_ts
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            # record tso before we create tables to skip the system table DDLs
            start_ts = case.timestamp()
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/dispatcher/HandleEventsSlowly=return(true)"
            )
            case.server()
            cdc_pid = case.call("get_cdc_pid", case.env["CDC_HOST"], case.env["CDC_PORT"], capture=True)
            topic_name = f"ticdc-failover-test-{random.randrange(32768)}"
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
                    sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
            case.call(
                "do_retry", "5", "3", "cdc_cli_changefeed", "create", f"--start-ts={start_ts}", f"--sink-uri={sink_uri}"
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
            case.sql_file("data/prepare.sql")
            time.sleep(1)
            case.call("kill_cdc_pid", cdc_pid)
            case.server()
            time.sleep(15)
            case.downstream_table("fail_over_test.finish_mark")
            case.compare("conf/diff_config.toml", "120")
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.call("cleanup_process", case.binary)
            case.call("stop_tidb_cluster")

        ## Two ticdc-rs, failover one node and then failover the other node

        def failOverWhenTwoNode():
            nonlocal sink_uri, topic_name, start_ts
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            # record tso before we create tables to skip the system table DDLs
            start_ts = case.timestamp()
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/dispatcher/HandleEventsSlowly=return(true)"
            )
            ## server 1
            case.server("--logsuffix", "0", "--addr", "127.0.0.1:8300")
            cdc_pid_1 = case.call("get_cdc_pid", case.env["CDC_HOST"], case.env["CDC_PORT"], capture=True)
            print(cdc_pid_1, flush=True)
            ## server 2
            case.server("--logsuffix", "1", "--addr", "127.0.0.1:8301")
            topic_name = f"ticdc-failover-test-two-node-{random.randrange(32768)}"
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
                    sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
            case.call(
                "do_retry", "5", "3", "cdc_cli_changefeed", "create", f"--start-ts={start_ts}", f"--sink-uri={sink_uri}"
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
            case.sql_file("data/prepare.sql")
            time.sleep(1)
            case.call("kill_cdc_pid", cdc_pid_1)
            cdc_pid_2 = case.call("get_cdc_pid", case.env["CDC_HOST"], "8301", capture=True)
            ## restart server 1
            case.server("--logsuffix", "0-1", "--addr", "127.0.0.1:8300")
            case.call("kill_cdc_pid", cdc_pid_2)
            case.server("--logsuffix", "1-1", "--addr", "127.0.0.1:8301")
            time.sleep(15)
            case.downstream_table("fail_over_test.finish_mark")
            case.compare("conf/diff_config.toml", "120")
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.call("cleanup_process", case.binary)
            case.call("stop_tidb_cluster")

        failOverOnlyOneNode()
        failOverWhenTwoNode()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
