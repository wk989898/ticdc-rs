from harness import Case


with Case(__file__) as case:
    case.start_open_replication("ticdc-foreign-key-test", "mysql://normal:123456@127.0.0.1:3306/")
    case.sql_file("data/prepare.sql")
    case.downstream_table("foreign_key.finish_mark")
    case.compare("conf/diff_config.toml")
    case.finish()
