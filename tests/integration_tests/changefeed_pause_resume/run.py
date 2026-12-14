import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        table_count = "3"

        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
        topic_name = f"ticdc-changefeed-pause-resume-{random.randrange(32768)}"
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
        case.server("--addr", "127.0.0.1:8300", "--pd", pd_addr)
        changefeed_id = case.pipeline(
            [
                (("cdc_cli_changefeed", "create", f"--pd={pd_addr}", f"--sink-uri={sink_uri}"), {}),
                (("grep", "^ID:"), {}),
                (("head", "-n1"), {}),
                (("awk", "{print $2}"), {}),
            ],
            capture=True,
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
        case.sql("CREATE DATABASE changefeed_pause_resume;")
        for i in range(1, int(table_count) + 1):
            stmt = f"CREATE table changefeed_pause_resume.t{i} (id int primary key auto_increment, t datetime DEFAULT CURRENT_TIMESTAMP)"
            case.sql(stmt)
        for i in range(1, int(table_count) + 1):
            table = f"changefeed_pause_resume.t{i}"
            case.downstream_table(table)
        for i in range(1, 10 + 1):
            print(f"Run {i} test", flush=True)
            # && read
            case.call("cdc_cli_changefeed", "pause", f"--changefeed-id={changefeed_id}", f"--pd={pd_addr}")
            for j in range(1, int(table_count) + 1):
                stmt = f"drop table changefeed_pause_resume.t{j}"
                case.sql(stmt)
            for j in range(1, int(table_count) + 1):
                stmt = f"CREATE table changefeed_pause_resume.t{j} (id int primary key auto_increment, t datetime DEFAULT CURRENT_TIMESTAMP)"
                case.sql(stmt)
            for j in range(1, int(table_count) + 1):
                stmt = f"insert into changefeed_pause_resume.t{j} values (),(),(),(),()"
                case.sql(stmt)
            case.call("cdc_cli_changefeed", "resume", f"--changefeed-id={changefeed_id}", f"--pd={pd_addr}")
            case.compare("conf/diff_config.toml")
            # 1. wait checkpoint ts updated to etcd
            # 2. wait dispatch closed
            # NOTICE: remove this sleep after safemode is supported in dispatcher
            time.sleep(15)
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
