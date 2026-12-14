from canal_adapter import start
from harness import Case


def main():
    with Case(__file__) as case:
        # use canal-adapter to sync data from kafka to mysql,
        # make sure that `canal-json` output can be consumed by the canal-adapter.

        if case.sink != "kafka":
            case.skip("unsupported configuration")
        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        start(case)
        # record tso before we create tables to skip the system table DDLs
        start_ts = case.timestamp()
        case.server()
        sink_uri = "kafka://127.0.0.1:9092/test?protocol=canal-json"
        case.call("cdc_cli_changefeed", "create", f"--start-ts={start_ts}", f"--sink-uri={sink_uri}")
        case.sql_file("data/data.sql")
        # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
        case.sql("CREATE TABLE test.finish_mark1 (a int primary key);")
        case.downstream_table("test.finish_mark1", "200")
        case.compare("conf/diff_config.toml", "600")
        case.sql_file("data/data_gbk.sql")
        case.sql("CREATE TABLE test.finish_mark2 (a int primary key);")
        case.downstream_table("test.finish_mark2", "200")
        case.compare("conf/diff_config.toml", "600")
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
