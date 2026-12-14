import time

from harness import Case


def main():
    with Case(__file__) as case:
        pd_addr = ""
        max_retries = "10"

        def check_capture_count(*args):
            pd = args[0]
            expected = args[1]
            count = case.pipeline(
                [
                    (("cdc", "cli", "capture", "list", f"--pd={pd}"), {"stderr": -2}),
                    (("jq", ".|length"), {}),
                ],
                capture=True,
            )
            if not (int(count) == int(expected)):
                print(f"count: {count} expected: {expected}", flush=True)
                return 1

        def kill_cdc_and_restart(*args):
            nonlocal max_retries, pd_addr
            pd_addr = args[0]
            work_dir = args[1]
            cdc_binary = args[2]
            max_retries = "10"
            cdc_pid = case.call("get_cdc_pid", case.env["CDC_HOST"], case.env["CDC_PORT"], capture=True)
            case.call("kill_cdc_pid", cdc_pid)
            case.wait_for(int(max_retries), lambda: check_capture_count(pd_addr, "0") in (None, 0))
            case.call(
                "run_cdc_server",
                "--workdir",
                work_dir,
                "--binary",
                cdc_binary,
                "--addr",
                "127.0.0.1:8300",
                "--pd",
                pd_addr,
            )
            case.wait_for(int(max_retries), lambda: check_capture_count(pd_addr, "1") in (None, 0))

        def run():
            nonlocal pd_addr
            # kafka is not supported yet.
            if case.sink != "mysql":
                case.skip("unsupported configuration")
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
            sink_uri = "mysql://normal:123456@127.0.0.1:3306/?max-txn-row=1"
            case.server("--addr", "127.0.0.1:8300", "--pd", pd_addr)
            case.call("cdc_cli_changefeed", "create", f"--pd={pd_addr}", f"--sink-uri={sink_uri}")
            case.sql("CREATE DATABASE kill_owner_with_ddl;")
            case.sql("CREATE table kill_owner_with_ddl.t1 (id int primary key auto_increment, val int);")
            case.downstream_table("kill_owner_with_ddl.t1")
            case.env["TICDC_RS_FAILPOINTS"] = (
                'ticdc-rs/sql/MySQLSinkExecDDLDelay=return("3600")'
            )
            kill_cdc_and_restart(pd_addr, case.work, case.binary)
            for i in range(2, 3 + 1):
                case.sql(f"CREATE table kill_owner_with_ddl.t{i} (id int primary key auto_increment, val int);")
            for i in range(1, 3 + 1):
                case.sql(f"INSERT INTO kill_owner_with_ddl.t{i} VALUES (),(),();")
            # sleep to ensure processor has consumed the DDL and flushed checkpoint
            time.sleep(5)
            for i in range(1, 3 + 1):
                kill_cdc_and_restart(pd_addr, case.work, case.binary)
                time.sleep(8)
            case.env["TICDC_RS_FAILPOINTS"] = ""
            kill_cdc_and_restart(pd_addr, case.work, case.binary)
            for i in range(1, 3 + 1):
                case.downstream_table(f"kill_owner_with_ddl.t{i}")
            case.compare("conf/diff_config.toml")
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
