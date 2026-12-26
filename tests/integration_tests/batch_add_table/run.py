import random
import re

from harness import Case
from sql import connect, endpoint, rows


def precreate_first_table(case):
    # Replaying a real multi-table job must continue past the first 1050.
    with connect(*endpoint("UP")) as db:
        result = rows(db, "SELECT QUERY FROM information_schema.ddl_jobs "
                          "WHERE DB_NAME='test' AND JOB_TYPE='create tables' "
                          "AND QUERY NOT REGEXP 't_1([^0-9]|$)' ORDER BY JOB_ID LIMIT 1")
    if not result:
        raise AssertionError("no batch CREATE TABLE job without the filtered t_1")
    query = result[0][0]
    first, _, rest = query.partition(";")
    later = re.search(r"\bt_\d+\b", rest)
    if not later:
        raise AssertionError(f"missing second CREATE TABLE in batch {query}")
    (case.work / "batch_create_retry.log").write_text(query)
    with connect(*endpoint("DOWN"), database="test") as db:
        rows(db, first)
    return re.search(r"\bt_\d+\b", first)[0], later[0]


def verify_partial_batch(case, first, later):
    log = (case.work / "cdc.log").read_text(errors="replace")
    ignored = re.search(rf"Execute DDL failed, but error can be ignored commitTs=(\d+) "
                        rf"query=CREATE TABLE `test`\.`{first}` .*mysql_errno=1050\b", log)
    if not ignored or (f"Execute DDL succeeded commitTs={ignored[1]} "
                       f"query=CREATE TABLE `test`.`{later}` ") not in log:
        raise AssertionError(f"expected 1050 for {first} and success for {later} at the same commit")
    # All 100 CREATEs precede the inserts, even if the second table appears early.
    with connect(*endpoint("DOWN"), database="test") as db:
        case.wait_for(150, lambda: rows(db, f"SELECT a,b FROM {later}") == ((1, 2),), interval=1)
    print(f"Verified later batch member {later} and its DML after error 1050 on {first}")


def main():
    with Case(__file__) as case:
        sink_uri = ""
        topic_name = ""

        def run_with_fast_create_table():
            nonlocal sink_uri, topic_name
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.sql("set global tidb_enable_fast_create_table=on")
            case.server()
            topic_name = f"ticdc-batch-add-table-test-{random.randrange(32768)}"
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
            create = ("cdc_cli_changefeed", "create", f"--sink-uri={sink_uri}",
                      f"--config={case.directory}/conf/changefeed.toml")
            if case.sink == "mysql":
                start = case.timestamp()
            else:
                case.call(*create)
            match str(case.sink):
                case "kafka":
                    case.call(
                        "run_kafka_consumer",
                        case.work,
                        f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760",
                        f"{case.directory}/conf/changefeed.toml",
                    )
                case "storage":
                    case.call("run_storage_consumer", case.work, sink_uri, f"{case.directory}/conf/changefeed.toml", "")
                case "pulsar":
                    case.call(
                        "run_pulsar_consumer",
                        "--upstream-uri",
                        sink_uri,
                        "--config",
                        f"{case.directory}/conf/changefeed.toml",
                    )
            ## to generate batch create ddl. In changefeed.toml, we filter test.t_1
            for i in range(1, 100 + (1)):
                case.spawn(
                    (
                        "mysql",
                        "-h",
                        case.env["UP_TIDB_HOST"],
                        "-P",
                        case.env["UP_TIDB_PORT"],
                        "-u",
                        "root",
                        "-D",
                        "test",
                        "-e",
                        f"create table t_{i} (a int primary key , b int)",
                    ),
                    {},
                )
            for i in range(1, 100 + (1)):
                case.call("check_table_exists", f"test.t_{i}", case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"])
            if case.sink == "mysql":
                first_table, retry_table = precreate_first_table(case)
                case.call(*create, f"--start-ts={start}")
            for i in range(1, 100 + (1)):
                case.call(
                    "mysql",
                    "-h",
                    case.env["UP_TIDB_HOST"],
                    "-P",
                    case.env["UP_TIDB_PORT"],
                    "-u",
                    "root",
                    "-D",
                    "test",
                    "-e",
                    f"insert into t_{i} values(1,2)",
                )
            case.downstream_table("test.t_100")
            if case.sink == "mysql":
                case.downstream_table(f"test.{retry_table}", 30)
                verify_partial_batch(case, first_table, retry_table)
            case.sql_file("data/prepare.sql")
            case.sql_file("data/test.sql")
            # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
            case.downstream_table("batch_add_table.finish_mark")
            # check the ddl of this table is skipped
            case.call("check_table_not_exists", "test.t_1", case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"])
            case.compare("conf/diff_config.toml", "300")
            case.call("cleanup_process", case.binary)

        def run_without_fast_create_table():
            nonlocal sink_uri, topic_name
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.sql("set global tidb_enable_fast_create_table=off")
            case.server()
            topic_name = f"ticdc-batch-add-table-test-{random.randrange(32768)}"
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
            case.sql_file("data/prepare.sql")
            case.sql_file("data/test.sql")
            # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
            case.downstream_table("batch_add_table.finish_mark")
            case.compare("conf/diff_config.toml", "300")
            case.call("cleanup_process", case.binary)

        run_without_fast_create_table()
        case.call("stop_tidb_cluster")
        run_with_fast_create_table()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
