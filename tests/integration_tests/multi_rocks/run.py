import random

from harness import Case


def main():
    with Case(__file__) as case:

        def run():
            # TODO tenfyzhong 2025-10-27 15:36:10 need to support next-gen
            if case.env["NEXT_GEN"] == "1":
                return
            # TODO(dongmen): enable pulsar in the future.
            if case.sink == "pulsar":
                return
            case.reset_workdir()
            case.call(
                "start_tidb_cluster", "--workdir", case.work, "--tikv-config", f"{case.directory}/conf/tikv_config.toml"
            )
            case.server()
            topic_name = f"ticdc-multi-rocks-test-{random.randrange(32768)}"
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
                    case.call("run_pulsar_consumer", "--upstream-uri", sink_uri)
            case.sql("create database multi_rocks;")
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
                "mysql.db=multi_rocks",
                "-p",
                "table=a1",
            )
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
                "mysql.db=multi_rocks",
                "-p",
                "table=a2",
            )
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
                "mysql.db=multi_rocks",
                "-p",
                "table=a3",
            )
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
                "mysql.db=multi_rocks",
                "-p",
                "table=a4",
            )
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
                "mysql.db=multi_rocks",
                "-p",
                "table=a5",
            )
            # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
            case.sql("drop table multi_rocks.a4;")
            case.sql("drop table multi_rocks.a5;")
            case.sql("create table multi_rocks.finish_mark (id int primary key); ")
            case.downstream_table("multi_rocks.finish_mark", "200")
            case.compare("conf/diff_config.toml")
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
