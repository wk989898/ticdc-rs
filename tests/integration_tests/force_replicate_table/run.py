from harness import Case
from sql import connect, endpoint
from sync_diff import rows


def contains_source_rows(case, table):
    with connect(*endpoint("UP")) as source, connect(*endpoint("DOWN")) as target:
        dataset = rows(source, f"SELECT id, a FROM {table} ORDER BY id LIMIT 101")
        for row in dataset:
            if not rows(target, f"SELECT 1 FROM {table} WHERE id <=> %s AND a <=> %s LIMIT 1", row):
                print(f"{table}: missing downstream row {row}", flush=True)
                return False
    return True


def main():
    with Case(__file__) as case:
        case.call("start_tidb_cluster", "--workdir", case.work, "--tidb-config",
                  case.directory / "conf/tidb_config.toml")
        timestamp = case.timestamp()
        case.server()
        config = case.directory / "conf/changefeed.toml"
        case.open_replication("ticdc-force_replicate_table-test",
                              "mysql://normal:123456@127.0.0.1:3306/?safe-mode=true",
                              timestamp=timestamp, consumer_config=config, changefeed_config=config)
        case.sql_file("data/test.sql")
        for index in range(7):
            case.downstream_table(f"force_replicate_table.t{index}")
        for index in range(7):
            table = f"force_replicate_table.t{index}"
            case.wait_for(10, lambda: contains_source_rows(case, table))
        case.finish()


if __name__ == "__main__":
    main()
