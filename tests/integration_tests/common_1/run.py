from pathlib import Path
import random

from harness import Case
from sql import connect, endpoint, rows


def check_recover_schema(case):
    def query(sql):
        return case.call("mysql", "-uroot", "-NB", "-h", case.env["DOWN_TIDB_HOST"],
                         "-P", case.env["DOWN_TIDB_PORT"], "-e", sql, capture=True)

    def check_objects():
        sql = ("SELECT GROUP_CONCAT(table_name ORDER BY table_name) "
               "FROM information_schema.tables WHERE table_schema='recover_schema_test'")
        case.wait_for(90, lambda: query(sql) == "included1,included2", interval=1)

    def drop(database):
        case.sql(f"DROP DATABASE {database}")
        case.call("check_db_not_exists", database, case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"], 90)

    def recover(database):
        case.sql(f"FLASHBACK DATABASE {database}")
        case.call("check_db_exists", database, case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"], 90)

    database = "recover_schema_test"
    case.sql(f"CREATE DATABASE {database}")
    for table in ("included1", "filtered", "included2"):
        case.sql(f"CREATE TABLE {database}.{table}(id INT PRIMARY KEY)")
    check_objects()
    drop(database)
    recover(database)
    check_objects()
    # DML verifies that the recovered table IDs are subscribed again.
    for table in ("included1", "filtered", "included2"):
        case.sql(f"INSERT INTO {database}.{table} VALUES (1)")
    read = f"SELECT (SELECT id FROM {database}.included1), (SELECT id FROM {database}.included2)"
    case.wait_for(90, lambda: query(read) == "1\t1", interval=1)
    check_objects()
    drop(database)

    empty = "recover_empty_schema_test"
    case.sql(f"CREATE DATABASE {empty}")
    case.call("check_db_exists", empty, case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"], 90)
    drop(empty)
    recover(empty)
    pid = case.call("get_cdc_pid", case.env["CDC_HOST"], case.env["CDC_PORT"], capture=True)
    case.call("kill_cdc_pid", pid)
    case.server("--logsuffix", "-recover-schema", "--data-dir", case.work / "cdc_data")
    case.sql(f"CREATE TABLE {empty}.after_reload(id INT PRIMARY KEY)")
    case.downstream_table(f"{empty}.after_reload", 90)
    drop(empty)
    recover(database)
    check_objects()
    case.wait_for(90, lambda: query(read) == "1\t1", interval=1)
    drop(database)
    print("verified filtered schema recovery, resumed DML and empty schema reload", flush=True)


def main():
    with Case(__file__) as case:

        def run():
            # storage and pulsar is not supported yet.
            if case.sink == "storage":
                case.skip("unsupported configuration")
            # TODO(dongmen): enable pulsar in the future.
            if case.sink == "pulsar":
                return
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            # record tso before we create tables to skip the system table DDLs
            start_ts = case.timestamp()
            case.server()
            # this test contains `recover table`, which requires super privilege, so we
            # can't use the normal user
            topic_name = f"ticdc-common-1-test-{random.randrange(32768)}"
            match str(case.sink):
                case "kafka":
                    sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760"
                case "storage":
                    sink_uri = (
                        f"file://{case.work}/storage_test/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                    )
                case "pulsar":
                    case.call("run_pulsar_cluster", case.work, "normal")
                    sink_uri = (
                        f"pulsar+ssl://127.0.0.1:6651/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                    )
                case _:
                    sink_uri = "mysql://root@127.0.0.1:3306/"
            if case.sink == "pulsar":
                with Path(f"{case.work}/pulsar_test.toml").open("a") as stream:
                    stream.write(
                        f'[sink.pulsar-config]\n        tls-trust-certs-file-path="{case.work}/ca.cert.pem"\n        auth-tls-private-key-path="{case.work}/broker_client.key-pk8.pem"\n        auth-tls-certificate-path="{case.work}/broker_client.cert.pem"\n'
                    )
                case.call(
                    "cdc_cli_changefeed",
                    "create",
                    f"--start-ts={start_ts}",
                    f"--sink-uri={sink_uri}",
                    f"--config={case.work}/pulsar_test.toml",
                )
            else:
                case.call("cdc_cli_changefeed", "create", f"--start-ts={start_ts}", f"--sink-uri={sink_uri}",
                          "--config", case.directory / "conf/changefeed.toml")
            match str(case.sink):
                case "kafka":
                    case.call("run_kafka_consumer", case.work, sink_uri)
                case "storage":
                    case.call("run_storage_consumer", case.work, sink_uri, "", "")
                case "pulsar":
                    case.call(
                        "run_pulsar_consumer",
                        "--upstream-uri",
                        sink_uri,
                        "--config",
                        f"{case.work}/pulsar_test.toml",
                        "--ca",
                        f"{case.work}/ca.cert.pem",
                        "--auth-tls-private-key-path",
                        f"{case.work}/broker_client.key-pk8.pem",
                        f"--auth-tls-certificate-path={str(case.work) + '/broker_client.cert.pem'}",
                    )
            check_recover_schema(case)
            case.sql_file("data/test.sql")
            case.sql_file("data/test_v5.sql")
            case.sql_file("data/test_finish.sql")
            # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
            case.downstream_table("common_1.v1")
            case.downstream_table("common_1.users")
            case.downstream_table("common.v")
            case.downstream_table("common_1.recover_and_insert")
            case.downstream_table("common_1.finish_mark")
            case.compare("conf/diff_config.toml")
            # A numeric comparison alone cannot distinguish JSON integers from doubles.
            with connect(*endpoint("DOWN")) as db:
                types = rows(db, """
                    SELECT JSON_TYPE(JSON_EXTRACT(t_json, '$.whole_number')),
                           JSON_TYPE(JSON_EXTRACT(t_json, '$.fractional_number'))
                    FROM common_1.cdc_multi_data_type
                    WHERE JSON_CONTAINS_PATH(t_json, 'one', '$.whole_number')
                """)
                if not types or any(pair != ("DOUBLE", "DOUBLE") for pair in types):
                    raise AssertionError(f"unexpected downstream JSON number types: {types}")
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
