import random
import re
import time

from harness import Case


def ttl_options(create):
    return re.findall(r"/\*T!\[ttl\] (.*?) \*/", create)


def expected_downstream_ttl(source):
    # The fixture leaves the job interval implicit on t1 through t3. Read the actual
    # TiDB default, independently of the downstream that we want to check.
    default = next((option for option in source["ttl_t1"] if option.startswith("TTL_JOB_INTERVAL=")), "")
    if not re.fullmatch(r"TTL_JOB_INTERVAL='[1-9][0-9]*[hm]'", default):
        raise AssertionError(f"missing or invalid upstream default TTL interval: {source['ttl_t1']}")
    expected = {}
    for i in range(1, 6):
        name = f"ttl_t{i}"
        interval = "TTL_JOB_INTERVAL='7h'" if i == 5 else default
        expr = "TTL=`t` + INTERVAL 1 DAY"
        upstream = [] if i == 4 else [expr, "TTL_ENABLE='ON'", interval]
        if source[name] != upstream:
            raise AssertionError(f"unexpected upstream TTL on {name}: expected {upstream}, got {source[name]}")
        expected[name] = [] if i == 4 else [expr, "TTL_ENABLE='OFF'", interval]
    return expected


def check_ttl(case):
    def read(side, name):
        create = case.call("mysql", "-uroot", "-h", case.env[f"{side}_TIDB_HOST"],
                           "-P", case.env[f"{side}_TIDB_PORT"], "--batch", "--raw", "--skip-column-names",
                           "-e", f"SHOW CREATE TABLE ddl_attributes.{name}", capture=True)
        return ttl_options(create)

    names = [f"ttl_t{i}" for i in range(1, 6)]
    expected = expected_downstream_ttl({name: read("UP", name) for name in names})

    def matches():
        for name, options in expected.items():
            actual = read("DOWN", name)
            if actual != options:
                print(f"waiting for {name}: expected {options}, got {actual}", flush=True)
                return False
        return True

    case.wait_for(30, matches)
    for name, options in expected.items():
        print(f"Verified downstream {name}: {options}", flush=True)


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
            and (case.call("check_contains", "CREATE TABLE `placement_t1`", check=False) == 0),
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
            and (case.call("check_contains", "CREATE TABLE `placement_t2`", check=False) == 0),
        )
        check_ttl(case)
        case.compare("conf/diff_config.toml")
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
