# this script is test all the basic ddls when the table is split into
# multiple dispatchers in multi cdc server
# TODO:This script need to add kafka-class sink

import random
import time

from harness import Case


def main():
    with Case(__file__) as case:

        def prepare(*args):
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.server("--logsuffix", "0", "--addr", "127.0.0.1:8300")
            case.server("--logsuffix", "1", "--addr", "127.0.0.1:8301")
            # to make the table multi regions, to help create multiple dispatchers for the table
            case.sql_file("data/pre.sql")
            case.sql_file("data/pre.sql", "DOWN")
            case.compare("conf/diff_config.toml", "500")
            topic_name = f"ticdc-ddl-split-table-{random.randrange(32768)}"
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
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--sink-uri={sink_uri}",
                "-c",
                "test",
                f"--config={str(case.directory) + '/conf/' + str(args[0]) + '.toml'}",
            )
            match str(case.sink):
                case "kafka":
                    case.call(
                        "run_kafka_consumer",
                        case.work,
                        f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760",
                        f"{case.directory}/conf/{args[0]}.toml",
                    )
                case "storage":
                    case.call("run_storage_consumer", case.work, sink_uri, f"{case.directory}/conf/{args[0]}.toml", "")
                case "pulsar":
                    case.call(
                        "run_pulsar_consumer",
                        "--upstream-uri",
                        sink_uri,
                        "--config",
                        f"{case.directory}/conf/{args[0]}.toml",
                    )

        def main(*args):
            prepare("changefeed")
            ## execute ddls
            case.sql_file("data/ddls.sql")
            # ## insert some datas
            case.sql_file("data/dmls.sql")
            case.compare("conf/diff_config.toml", "100")
            case.call("cleanup_process", case.binary)

        def main_with_consistent():
            if case.sink != "mysql":
                return
            prepare("consistent_changefeed")
            ## execute ddls
            case.sql_file("data/ddls.sql")
            ## insert some datas
            case.sql_file("data/dmls.sql")
            if bool((int(random.randrange(32768)) % 2)):
                # For rename table, modify column ddl, drop column, drop index and drop table ddl, the struct of table is wrong when appling snapshot.
                # see https://github.com/pingcap/tidb/issues/63464.
                # So we can't check sync_diff with snapshot.
                # to ensure row changed events have been replicated to ticdc-rs
                changefeed_id = "test"
                storage_path = f"file://{case.work}/redo"
                tmp_download_path = f"{case.work}/cdc_data/redo/{changefeed_id}"
                current_tso = case.timestamp()
                case.retry(
                    50, "check_redo_resolved_ts", changefeed_id, current_tso, storage_path, f"{tmp_download_path}/meta"
                )
                case.call("cleanup_process", case.binary)
                case.pipeline(
                    [
                        (
                            (
                                "cdc",
                                "redo",
                                "apply",
                                "--log-level",
                                "debug",
                                f"--tmp-dir={str(tmp_download_path) + '/apply'}",
                                f"--storage={storage_path}",
                                "--sink-uri=mysql://normal:123456@127.0.0.1:3306/",
                            ),
                            {"output": (f"{case.work}/cdc_redo.log", "wb")},
                        )
                    ]
                )
                case.compare("conf/diff_config.toml", "100")
            else:
                case.compare("conf/diff_config.toml", "300")
                case.call("cleanup_process", case.binary)

        main()
        case.call("check_logs", case.work)
        case.success()
        case.call("stop_tidb_cluster")
        main_with_consistent()
        case.call("check_logs", case.work)
        print(f"[{time.strftime('%c')}] <<<<<< run consistent test case {case.name} success! >>>>>>", flush=True)


if __name__ == "__main__":
    main()
