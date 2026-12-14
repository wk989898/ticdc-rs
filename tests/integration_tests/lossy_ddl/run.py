from harness import Case


def main():
    with Case(__file__) as case:
        # Because we want the lossy DDL to not cause any data updates, so we can check the
        # data in the blackhole sink to see if any row is updated.

        def check_lossy_ddl(*args):
            # Check finish_mark is written to the log.
            is_finish_mark_exist = case.pipeline(
                [(("grep", "BlackHoleSink: DDL Event", f"{args[0]}/cdc.log"), {}), (("grep", "-c", "finish_mark"), {})],
                capture=True,
            )
            if int(is_finish_mark_exist) != 1:
                print("can't found finish mark", flush=True)
                return 1
            row_logs = case.call("grep", "BlackHoleSink: WriteEvents", f"{args[0]}/cdc.log", capture=True)
            print(row_logs, flush=True)
            row_logs_count = case.call("grep", "BlackHoleSink: WriteEvents", "-c", f"{args[0]}/cdc.log", capture=True)
            if int(row_logs_count) != 23:
                print(f"can't found 23 row logs, got {row_logs_count}", flush=True)
                return 1

        def run():
            # next-gen mode doesn't support lossy ddl
            if case.env["NEXT_GEN"] == "1":
                case.skip("unsupported configuration")
            # Use blackhole sink to check if the DDL is lossy.
            # So no need to run this test for other sinks.
            if case.sink != "storage":
                case.skip("unsupported configuration")
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
            sink_uri = "blackhole://"
            case.server("--addr", "127.0.0.1:8300", "--pd", pd_addr)
            case.call("cdc_cli_changefeed", "create", f"--pd={pd_addr}", f"--sink-uri={sink_uri}")
            case.sql_file("data/prepare.sql")
            case.wait_for(50, lambda: check_lossy_ddl(case.work) in (None, 0))
            case.call("cleanup_process", case.binary)

        run()
        case.success()


if __name__ == "__main__":
    main()
