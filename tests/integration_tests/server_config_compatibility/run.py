from harness import Case
from sql import connect, endpoint
from sync_diff import rows


def main():
    with Case(__file__) as case:
        if case.sink != "mysql":
            case.skip("requires the SQL sink")
        case.call("start_tidb_cluster", "--workdir", case.work)
        start = case.timestamp()
        tables = ("test.simple1", "test.simple2")
        for table in tables:
            case.sql(f"CREATE TABLE {table}(id INT PRIMARY KEY, val INT)")
        case.server("--config", case.directory / "conf/server.toml")
        case.call("cdc_cli_changefeed", "create", f"--start-ts={start}",
                  "--sink-uri=mysql+ssl://normal:123456@127.0.0.1:3306/")
        for table in tables:
            for index in range(1, 4):
                case.sql(f"INSERT INTO {table} (id, val) VALUES ({index}, {index})")
            case.sql(f"UPDATE {table} SET val=22 WHERE id=2")
            case.sql(f"DELETE FROM {table} WHERE id=3")
        for table in tables:
            case.downstream_table(table)
        with connect(*endpoint("DOWN")) as target:
            case.wait_for(50, lambda: all(rows(target, f"SELECT id, val FROM {table} ORDER BY id")
                                         == ((1, 1), (2, 22)) for table in tables), interval=2)
        case.finish()


if __name__ == "__main__":
    main()
