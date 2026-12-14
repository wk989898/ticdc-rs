from pathlib import Path
import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        pd_addr = ""
        scale = ""
        log_file = f"{case.work}/sql_res.{case.name}.log"

        def split_and_random_merge(*args):
            nonlocal pd_addr, scale
            pd_addr = args[0]
            scale = args[1]
            print(f"split_and_random_merge scale: {scale}", flush=True)
            case.sql("ALTER TABLE region_merge.t1 ATTRIBUTES 'merge_option=deny';")
            if (
                case.call(
                    "run_sql",
                    "SELECT count(distinct region_id) from information_schema.tikv_region_status where db_name = 'region_merge' and table_name = 't1';",
                    check=False,
                )
                == 0
            ):
                case.call("cat", log_file)
            case.sql(
                f"SPLIT TABLE region_merge.t1 BETWEEN (-9223372036854775808) AND (9223372036854775807) REGIONS {scale};"
            )
            if (
                case.call(
                    "run_sql",
                    "SELECT count(distinct region_id) from information_schema.tikv_region_status where db_name = 'region_merge' and table_name = 't1';",
                    check=False,
                )
                == 0
            ):
                case.call("cat", log_file)
            case.sql("insert into region_merge.t1 values (-9223372036854775808),(0),(1),(9223372036854775807);")
            case.sql(
                "delete from region_merge.t1 where id=-9223372036854775808 or id=0 or id=1 or id=9223372036854775807;"
            )
            case.sql("ALTER TABLE region_merge.t1 ATTRIBUTES 'merge_option=allow';")
            # sleep 5s to wait some regions merge
            time.sleep(5)

        small_scale = ["20", "40", "80"]
        # in CI, we use the small data set
        test_scale = [*small_scale]

        def run():
            nonlocal pd_addr, scale
            case.reset_workdir()
            case.call(
                "start_tidb_cluster",
                "--workdir",
                case.work,
                "--multiple-upstream-pd",
                "true",
                "--pd-config",
                f"{case.directory}/conf/pd_config.toml",
            )
            pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
            case.server()
            topic_name = f"ticdc-region-merge-test-{random.randrange(32768)}"
            match str(case.sink):
                case "kafka":
                    sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760"
                case "storage":
                    sink_uri = (
                        f"file://{case.work}/storage_test/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                    )
                case "pulsar":
                    case.call("run_pulsar_cluster", case.work, "mtls")
                    sink_uri = (
                        f"pulsar+ssl://127.0.0.1:6651/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                    )
                case _:
                    sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
            if case.sink == "pulsar":
                with Path(f"{case.work}/pulsar_test.toml").open("a") as stream:
                    stream.write(
                        f'[sink.pulsar-config]\n        tls-trust-certs-file-path="{case.work}/ca.cert.pem"\n        auth-tls-private-key-path="{case.work}/broker_client.key-pk8.pem"\n        auth-tls-certificate-path="{case.work}/broker_client.cert.pem"\n'
                    )
                case.call(
                    "cdc_cli_changefeed", "create", f"--sink-uri={sink_uri}", f"--config={case.work}/pulsar_test.toml"
                )
            else:
                case.call("cdc_cli_changefeed", "create", f"--sink-uri={sink_uri}")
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
                    case.call(
                        "run_pulsar_consumer",
                        "--upstream-uri",
                        sink_uri,
                        f"--config={case.work}/pulsar_test.toml",
                        "--ca",
                        f"{case.work}/ca.cert.pem",
                        "--auth-tls-private-key-path",
                        f"{case.work}/broker_client.key-pk8.pem",
                        f"--auth-tls-certificate-path={str(case.work) + '/broker_client.cert.pem'}",
                    )
            # set max_execution_time to 150s, because split region could block even region has been split.
            case.sql("SET @@global.MAX_EXECUTION_TIME = 150000;")
            case.sql("CREATE DATABASE region_merge;")
            case.sql("CREATE TABLE region_merge.t1 (id bigint primary key);")
            for scale in (*test_scale,):
                split_and_random_merge(pd_addr, scale)
            case.sql("insert into region_merge.t1 values (-9223372036854775808),(0),(1),(9223372036854775807);")
            case.downstream_table("region_merge.t1")
            case.compare("conf/diff_config.toml")
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
