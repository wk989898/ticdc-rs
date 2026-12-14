import time

from harness import Case


with Case(__file__) as case:
    case.start_open_replication("ticdc-row-format-test", "mysql://normal:123456@127.0.0.1:3306/")
    for index, version in enumerate((1, 2, 1, 2), 1):
        case.sql(f"SET GLOBAL tidb_row_format_version={version}")
        time.sleep(2)
        case.sql_file(f"data/step{index}.sql")
    case.downstream_table("row_format.finish_mark")
    case.compare("conf/diff_config.toml")
    case.finish()
