from harness import Case


def main():
    with Case(__file__) as case:
        case.start_open_replication("ticdc-charset-gbk", "mysql://normal:123456@127.0.0.1:3306/")
        case.sql_file("data/test.sql")
        # sync_diff can't check non-exist table, so we check expected tables are created in downstream first
        case.downstream_table("charset_gbk_test0.t0")
        case.downstream_table("charset_gbk_test0.t1")
        case.downstream_table("charset_gbk_test1.t0")
        case.downstream_table("charset_gbk_test1.t1")
        case.downstream_table("test.finish_mark")
        print("check table exists success", flush=True)
        case.compare("conf/diff_config.toml", "60")
        case.finish()


if __name__ == "__main__":
    main()
