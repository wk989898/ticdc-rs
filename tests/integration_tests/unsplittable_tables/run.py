# this test case is used to test whether non-able split tables can be handled correctly

import time

from harness import Case


def main():
    with Case(__file__) as case:
        sink_uri = ""

        def run():
            nonlocal sink_uri
            # No need to test kafka and storage sink.
            if case.sink != "mysql":
                case.skip("unsupported configuration")
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.server()
            sink_uri = "mysql://root:@127.0.0.1:3306/"
            case.sql("use test;create table t1 (a int primary key, b int, unique key uk(b));")
            case.sql("use test;create table t1 (a int primary key, b int, unique key uk(b));", "DOWN")
            case.sql("split table test.t1 between (1) and (100000) regions 50;")
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--sink-uri={sink_uri}",
                "-c",
                "test",
                f"--config={str(case.directory) + '/conf/changefeed.toml'}",
            )
            time.sleep(60)
            # sleep enough for try to split table
            case.compare("conf/diff_config.toml", "50")
            case.call("query_dispatcher_count", "127.0.0.1:8300", "test", "2", "10")
            # table trigger + t1 (check whether t1 is split)
            case.call("cleanup_process", case.binary)
            case.call("stop_tidb_cluster")

        def run_for_force_split():
            nonlocal sink_uri
            # No need to test kafka and storage sink.
            if case.sink != "mysql":
                case.skip("unsupported configuration")
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.server()
            sink_uri = "mysql://root:@127.0.0.1:3306/"
            case.sql("use test;create table t1 (a int primary key, b int, unique key uk(b));")
            case.sql("use test;create table t1 (a int primary key, b int, unique key uk(b));", "DOWN")
            case.sql("split table test.t1 between (1) and (100000) regions 50;")
            time.sleep(10)
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--sink-uri={sink_uri}",
                "-c",
                "test2",
                f"--config={str(case.directory) + '/conf/changefeed2.toml'}",
            )
            case.compare("conf/diff_config.toml", "50")
            case.call("query_dispatcher_count", "127.0.0.1:8300", "test2", "6", "10")
            # table trigger + t1 (split to 5 regions)
            case.call("cleanup_process", case.binary)
            case.call("stop_tidb_cluster")

        run()
        run_for_force_split()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
