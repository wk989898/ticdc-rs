import random

from harness import Case


def main():
    with Case(__file__) as case:
        sink_uri = ""
        topic_name = ""
        start_ts = ""

        def run_length_limit():
            nonlocal sink_uri, topic_name, start_ts
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.sql("DROP DATABASE if exists kafka_message;")
            start_ts = case.timestamp()
            case.sql("CREATE DATABASE kafka_message;")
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
                "mysql.db=kafka_message",
            )
            case.server("--loglevel", "info")
            topic_name = f"ticdc-kafka-message-test-{random.randrange(32768)}"
            # Use a max-message-bytes parameter that is larger than the kafka broker max message bytes.
            # Test if ticdc-rs automatically uses the max-message-bytes of the broker.
            # See: https://github.com/PingCAP-QE/ci/blob/ddde195ebf4364a0028d53405d1194aa37a4d853/jenkins/pipelines/ci/ticdc-rs/cdc_ghpr_kafka_integration_test.groovy#L178
            sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=12582912"
            case.call("cdc_cli_changefeed", "create", f"--start-ts={start_ts}", f"--sink-uri={sink_uri}")
            if case.sink == "kafka":
                case.call(
                    "run_kafka_consumer",
                    case.work,
                    f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}",
                )
            # Add a check table to reduce check time, or if we check data with sync diff
            # directly, there maybe a lot of diff data at first because of the incremental scan
            case.sql("CREATE table kafka_message.check1(id int primary key);")
            case.downstream_table("kafka_message.usertable", "90")
            case.downstream_table("kafka_message.check1", "90")
            case.compare("conf/diff_config.toml")
            case.sql("truncate table kafka_message.usertable")
            case.compare("conf/diff_config.toml")
            case.sql("CREATE table kafka_message.check2(id int primary key);")
            case.downstream_table("kafka_message.check2", "90")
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
                "mysql.db=kafka_message",
            )
            case.sql("CREATE table kafka_message.check3(id int primary key);")
            case.downstream_table("kafka_message.check3", "90")
            case.compare("conf/diff_config.toml")
            case.sql("create table kafka_message.usertable2 like kafka_message.usertable")
            case.sql("insert into kafka_message.usertable2 select * from kafka_message.usertable")
            case.sql("create table kafka_message.check4(id int primary key);")
            case.downstream_table("kafka_message.usertable2", "90")
            case.downstream_table("kafka_message.check4", "90")
            case.compare("conf/diff_config.toml")
            case.call("cleanup_process", case.binary)
            case.call("stop_tidb_cluster")

        def run_batch_size_limit():
            nonlocal sink_uri, topic_name, start_ts
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.sql("DROP DATABASE if exists kafka_message;")
            start_ts = case.timestamp()
            case.sql("CREATE DATABASE kafka_message;")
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
                "mysql.db=kafka_message",
            )
            case.server("--loglevel", "info")
            topic_name = f"ticdc-kafka-message-test-{random.randrange(32768)}"
            sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&max-batch-size=3&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760"
            case.call("cdc_cli_changefeed", "create", f"--start-ts={start_ts}", f"--sink-uri={sink_uri}")
            if case.sink == "kafka":
                case.call(
                    "run_kafka_consumer",
                    case.work,
                    f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760&max-batch-size=3",
                )
            # Add a check table to reduce check time, or if we check data with sync diff
            # directly, there maybe a lot of diff data at first because of the incremental scan
            case.sql("CREATE table kafka_message.check1(id int primary key);")
            case.downstream_table("kafka_message.usertable", "90")
            case.downstream_table("kafka_message.check1", "90")
            case.compare("conf/diff_config.toml")
            case.sql("truncate table kafka_message.usertable")
            case.compare("conf/diff_config.toml")
            case.sql("CREATE table kafka_message.check2(id int primary key);")
            case.downstream_table("kafka_message.check2", "90")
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
                "mysql.db=kafka_message",
            )
            case.sql("CREATE table kafka_message.check3(id int primary key);")
            case.downstream_table("kafka_message.check3", "90")
            case.compare("conf/diff_config.toml")
            case.sql("create table kafka_message.usertable2 like kafka_message.usertable")
            case.sql("insert into kafka_message.usertable2 select * from kafka_message.usertable")
            case.sql("create table kafka_message.check4(id int primary key);")
            case.downstream_table("kafka_message.usertable2", "90")
            case.downstream_table("kafka_message.check4", "90")
            case.compare("conf/diff_config.toml")
            case.call("cleanup_process", case.binary)
            case.call("stop_tidb_cluster")

        def run(*args):
            # test kafka sink only in this case
            if case.sink != "kafka":
                case.skip("unsupported configuration")
            run_length_limit()
            run_batch_size_limit()

        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
