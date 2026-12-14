from harness import Case


def main():
    with Case(__file__) as case:

        # test mysql sink only in this case
        if case.sink != "mysql":
            case.skip("unsupported configuration")
        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        # record tso before we create tables to skip the system table DDLs
        start_ts = case.timestamp()
        case.sql("CREATE table test.multi_cdc1(id int primary key, val int);")
        case.sql("CREATE table test.multi_cdc2(id int primary key, val int);")
        # run one cdc cluster
        case.server("--cluster-id", "test1", "--addr", "127.0.0.1:8300", "--logsuffix", "mult_cdc.server1")
        # run another cdc cluster
        case.server("--cluster-id", "test11", "--addr", "127.0.0.1:8301", "--logsuffix", "mult_cdc.server2")
        sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
        case.call(
            "cdc_cli_changefeed",
            "create",
            f"--start-ts={start_ts}",
            f"--sink-uri={sink_uri}",
            "--server",
            "http://127.0.0.1:8300",
            f"--config={str(case.directory) + '/conf/changefeed1.toml'}",
            "--changefeed-id",
            "test1",
        )
        case.call(
            "cdc_cli_changefeed",
            "create",
            f"--start-ts={start_ts}",
            f"--sink-uri={sink_uri}",
            "--server",
            "http://127.0.0.1:8301",
            f"--config={str(case.directory) + '/conf/changefeed2.toml'}",
            "--changefeed-id",
            "test2",
        )
        case.wait_for(
            20,
            lambda: case.pipeline(
                [
                    (
                        (
                            "curl",
                            "--silent",
                            "--show-error",
                            "--fail",
                            "--user",
                            "ticdc:ticdc_secret",
                            f"http://127.0.0.1:8300/api/v2/changefeeds?keyspace={case.env['KEYSPACE_NAME']}",
                        ),
                        {},
                    ),
                    (("jq", "-e", '.total == 1 and .items[0].id == "test1"'), {"output": ("/dev/null", "wb")}),
                ],
                check=False,
            )
            == 0,
        )
        case.wait_for(
            20,
            lambda: case.pipeline(
                [
                    (
                        (
                            "curl",
                            "--silent",
                            "--show-error",
                            "--fail",
                            "--user",
                            "ticdc:ticdc_secret",
                            f"http://127.0.0.1:8301/api/v2/changefeeds?keyspace={case.env['KEYSPACE_NAME']}",
                        ),
                        {},
                    ),
                    (("jq", "-e", '.total == 1 and .items[0].id == "test2"'), {"output": ("/dev/null", "wb")}),
                ],
                check=False,
            )
            == 0,
        )
        cdc_pid_1 = case.call("get_cdc_pid", "127.0.0.1", "8300", capture=True)
        case.call("kill_cdc_pid", cdc_pid_1)
        case.server("--cluster-id", "test1", "--addr", "127.0.0.1:8300", "--logsuffix", "mult_cdc.server1")
        case.wait_for(
            20,
            lambda: case.pipeline(
                [
                    (
                        (
                            "curl",
                            "--silent",
                            "--show-error",
                            "--fail",
                            "--user",
                            "ticdc:ticdc_secret",
                            f"http://127.0.0.1:8300/api/v2/changefeeds?keyspace={case.env['KEYSPACE_NAME']}",
                        ),
                        {},
                    ),
                    (("jq", "-e", '.total == 1 and .items[0].id == "test1"'), {"output": ("/dev/null", "wb")}),
                ],
                check=False,
            )
            == 0,
        )
        case.wait_for(
            20,
            lambda: case.pipeline(
                [
                    (
                        (
                            "curl",
                            "--silent",
                            "--show-error",
                            "--fail",
                            "--user",
                            "ticdc:ticdc_secret",
                            f"http://127.0.0.1:8301/api/v2/changefeeds?keyspace={case.env['KEYSPACE_NAME']}",
                        ),
                        {},
                    ),
                    (("jq", "-e", '.total == 1 and .items[0].id == "test2"'), {"output": ("/dev/null", "wb")}),
                ],
                check=False,
            )
            == 0,
        )
        # same dml for table multi_cdc1
        case.sql("INSERT INTO test.multi_cdc1(id, val) VALUES (1, 1);")
        case.sql("INSERT INTO test.multi_cdc1(id, val) VALUES (2, 2);")
        case.sql("INSERT INTO test.multi_cdc1(id, val) VALUES (3, 3);")
        # same dml for table multi_cdc2
        case.sql("INSERT INTO test.multi_cdc2(id, val) VALUES (1, 1);")
        case.sql("INSERT INTO test.multi_cdc2(id, val) VALUES (2, 2);")
        case.sql("INSERT INTO test.multi_cdc2(id, val) VALUES (3, 3);")
        case.downstream_table("test.multi_cdc1")
        case.downstream_table("test.multi_cdc2")
        case.compare("conf/diff_config.toml")
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
