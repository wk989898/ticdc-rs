import random
import time

from harness import Case


def main():
    with Case(__file__) as case:

        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        # record tso before we create tables to skip the system table DDLs
        start_ts = case.timestamp()
        case.server()
        topic_name = f"ticdc-ddl-attributes-test-{random.randrange(32768)}"
        match str(case.sink):
            case "kafka":
                sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol=open-protocol&partition-num=4"
            case "storage":
                sink_uri = (
                    f"file://{case.work}/storage_test/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
                )
            case "pulsar":
                case.call("run_pulsar_cluster", case.work, "normal")
                sink_uri = f"pulsar://127.0.0.1:6650/{topic_name}?protocol=canal-json&enable-tidb-extension=true"
            case _:
                sink_uri = "mysql://root@127.0.0.1:3306/"
        case.call("cdc_cli_changefeed", "create", f"--start-ts={start_ts}", f"--sink-uri={sink_uri}")
        match str(case.sink):
            case "kafka":
                case.call("run_kafka_consumer", case.work, sink_uri)
            case "storage":
                case.call("run_storage_consumer", case.work, sink_uri, "", "")
            case "pulsar":
                case.call("run_pulsar_consumer", "--upstream-uri", sink_uri)
        case.sql_file("data/prepare.sql")
        # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
        time.sleep(3)
        case.downstream_table("ddl_attributes.attributes_t1_new")
        case.downstream_table("ddl_attributes.finish_mark")
        case.wait_for(
            30,
            lambda: case.call(
                "run_sql",
                "show create table ddl_attributes.placement_t1;",
                case.env["UP_TIDB_HOST"],
                case.env["UP_TIDB_PORT"],
                check=False,
            )
            == 0,
        )
        case.wait_for(
            30,
            lambda: case.call(
                "run_sql",
                "show create table ddl_attributes.placement_t2;",
                case.env["UP_TIDB_HOST"],
                case.env["UP_TIDB_PORT"],
                check=False,
            )
            == 0,
        )
        case.wait_for(
            30,
            lambda: (
                case.call(
                    "run_sql",
                    "show create table ddl_attributes.placement_t1;",
                    case.env["DOWN_TIDB_HOST"],
                    case.env["DOWN_TIDB_PORT"],
                    check=False,
                )
                == 0
            )
            and (case.call("check_contains", "CREATE TABLE \\`placement_t1\\`", check=False) == 0),
        )
        case.wait_for(
            30,
            lambda: (
                case.call(
                    "run_sql",
                    "show create table ddl_attributes.placement_t2;",
                    case.env["DOWN_TIDB_HOST"],
                    case.env["DOWN_TIDB_PORT"],
                    check=False,
                )
                == 0
            )
            and (case.call("check_contains", "CREATE TABLE \\`placement_t2\\`", check=False) == 0),
        )
        create_ttl_sql_contains1 = (
            "/*T![ttl] TTL=\\`t\\` + INTERVAL 1 DAY */ /*T![ttl] TTL_ENABLE=OFF */ /*T![ttl] TTL_JOB_INTERVAL=1h */"
        )
        create_ttl_sql_contains2 = (
            "/*T![ttl] TTL=\\`t\\` + INTERVAL 1 DAY */ /*T![ttl] TTL_ENABLE=OFF */ /*T![ttl] TTL_JOB_INTERVAL=7h */"
        )
        case.wait_for(
            30,
            lambda: (
                case.call(
                    "run_sql",
                    "show create table ddl_attributes.ttl_t1;",
                    case.env["DOWN_TIDB_HOST"],
                    case.env["DOWN_TIDB_PORT"],
                    check=False,
                )
                == 0
            )
            and (case.call("check_contains", create_ttl_sql_contains1, check=False) == 0),
        )
        case.wait_for(
            30,
            lambda: (
                case.call(
                    "run_sql",
                    "show create table ddl_attributes.ttl_t2;",
                    case.env["DOWN_TIDB_HOST"],
                    case.env["DOWN_TIDB_PORT"],
                    check=False,
                )
                == 0
            )
            and (case.call("check_contains", create_ttl_sql_contains1, check=False) == 0),
        )
        case.wait_for(
            30,
            lambda: (
                case.call(
                    "run_sql",
                    "show create table ddl_attributes.ttl_t3;",
                    case.env["DOWN_TIDB_HOST"],
                    case.env["DOWN_TIDB_PORT"],
                    check=False,
                )
                == 0
            )
            and (case.call("check_contains", create_ttl_sql_contains1, check=False) == 0),
        )
        case.wait_for(
            30,
            lambda: (
                (
                    case.call(
                        "run_sql",
                        "show create table ddl_attributes.ttl_t4;",
                        case.env["DOWN_TIDB_HOST"],
                        case.env["DOWN_TIDB_PORT"],
                        check=False,
                    )
                    == 0
                )
                and (case.call("check_not_contains", "TTL_ENABLE", check=False) == 0)
            )
            and (case.call("check_not_contains", "TTL=", check=False) == 0),
        )
        case.wait_for(
            30,
            lambda: (
                case.call(
                    "run_sql",
                    "show create table ddl_attributes.ttl_t5;",
                    case.env["DOWN_TIDB_HOST"],
                    case.env["DOWN_TIDB_PORT"],
                    check=False,
                )
                == 0
            )
            and (case.call("check_contains", create_ttl_sql_contains2, check=False) == 0),
        )
        case.compare("conf/diff_config.toml")
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
