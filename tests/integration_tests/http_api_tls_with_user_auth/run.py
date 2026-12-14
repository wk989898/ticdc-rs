from pathlib import Path
import time

from harness import Case


def main():
    with Case(__file__) as case:
        tls_dir = str(Path(f"{case.directory}/../_certificates").resolve())
        max_retries = "20"

        # storage and kafka are the same as mysql
        if case.sink != "mysql":
            case.skip("unsupported configuration")
        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.call("start_tls_tidb_cluster", "--workdir", case.work, "--tlsdir", tls_dir)
        case.call(
            "run_sql",
            "CREATE USER 'ticdc'@'%' IDENTIFIED BY 'ticdc_secret';",
            case.env["TLS_TIDB_HOST"],
            case.env["TLS_TIDB_PORT"],
            f"--ssl-ca={tls_dir}/ca.pem",
            f"--ssl-cert={tls_dir}/server.pem",
            f"--ssl-key={tls_dir}/server-key.pem",
        )
        case.pipeline(
            [
                (
                    (
                        "echo",
                        f'   [security]   ca-path = "{tls_dir}/ca.pem"   cert-path = "{tls_dir}/server.pem"   key-path = "{tls_dir}/server-key.pem"   cert-allowed-cn = ["fake_cn"]   client-user-required = true   client-allowed-user=["ticdc"]',
                    ),
                    {"output": (f"{case.work}/server.toml", "wb")},
                )
            ]
        )
        case.server(
            "--logsuffix",
            f"_{case.name}_tls1",
            "--pd",
            f"https://{case.env['TLS_PD_HOST']}:{case.env['TLS_PD_PORT']}",
            "--addr",
            "127.0.0.1:8300",
            "--config",
            f"{case.work}/server.toml",
            "--tlsdir",
            tls_dir,
            "--cert-allowed-cn",
            "client",
        )
        # The common name of client.pem
        time.sleep(2)
        case.server(
            "--logsuffix",
            f"_{case.name}_tls2",
            "--pd",
            f"https://{case.env['TLS_PD_HOST']}:{case.env['TLS_PD_PORT']}",
            "--addr",
            "127.0.0.1:8301",
            "--config",
            f"{case.work}/server.toml",
            "--tlsdir",
            tls_dir,
            "--cert-allowed-cn",
            "client",
        )
        # The common name of client.pem
        # wait for cdc run
        time.sleep(2)
        sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
        case.call("python3", f"{case.directory}/util/test_case.py", "check_health", tls_dir)
        case.call("python3", f"{case.directory}/util/test_case.py", "get_status", tls_dir)
        case.call(
            "run_sql",
            "CREATE table test.t1(id int primary key, val int);",
            case.env["TLS_TIDB_HOST"],
            case.env["TLS_TIDB_PORT"],
            f"--ssl-ca={tls_dir}/ca.pem",
            f"--ssl-cert={tls_dir}/server.pem",
            f"--ssl-key={tls_dir}/server-key.pem",
        )
        time.sleep(3)
        case.call("python3", f"{case.directory}/util/test_case.py", "create_changefeed", tls_dir, sink_uri)
        # wait for all changefeed created
        case.retry(
            int(max_retries),
            "check_changefeed_state",
            f"https://{case.env['TLS_PD_HOST']}:{case.env['TLS_PD_PORT']}",
            "changefeed-test1",
            "normal",
            "null",
            tls_dir,
        )
        case.retry(
            int(max_retries),
            "check_changefeed_state",
            f"https://{case.env['TLS_PD_HOST']}:{case.env['TLS_PD_PORT']}",
            "changefeed-test2",
            "normal",
            "null",
            tls_dir,
        )
        case.retry(
            int(max_retries),
            "check_changefeed_state",
            f"https://{case.env['TLS_PD_HOST']}:{case.env['TLS_PD_PORT']}",
            "changefeed-test3",
            "normal",
            "null",
            tls_dir,
        )
        case.retry(
            int(max_retries),
            "check_changefeed_state",
            f"https://{case.env['TLS_PD_HOST']}:{case.env['TLS_PD_PORT']}",
            "changefeed-test4",
            "normal",
            "null",
            tls_dir,
        )
        # test processor query with no attached tables
        # TODO: comment this test temporary
        # python $CUR/util/test_case.py get_processor $TLS_DIR
        case.sql("CREATE table test.simple0(id int primary key, val int);")
        case.sql("CREATE table test.`simple-dash`(id int primary key, val int);")
        case.call(
            "run_sql",
            "CREATE table test.simple1(id int primary key, val int);",
            case.env["TLS_TIDB_HOST"],
            case.env["TLS_TIDB_PORT"],
            f"--ssl-ca={tls_dir}/ca.pem",
            f"--ssl-cert={tls_dir}/server.pem",
            f"--ssl-key={tls_dir}/server-key.pem",
        )
        case.call(
            "run_sql",
            "CREATE table test.simple2(id int primary key, val int);",
            case.env["TLS_TIDB_HOST"],
            case.env["TLS_TIDB_PORT"],
            f"--ssl-ca={tls_dir}/ca.pem",
            f"--ssl-cert={tls_dir}/server.pem",
            f"--ssl-key={tls_dir}/server-key.pem",
        )
        case.call(
            "run_sql",
            "INSERT INTO test.simple1(id, val) VALUES (1, 1);",
            case.env["TLS_TIDB_HOST"],
            case.env["TLS_TIDB_PORT"],
            f"--ssl-ca={tls_dir}/ca.pem",
            f"--ssl-cert={tls_dir}/server.pem",
            f"--ssl-key={tls_dir}/server-key.pem",
        )
        case.call(
            "run_sql",
            "INSERT INTO test.simple1(id, val) VALUES (2, 2);",
            case.env["TLS_TIDB_HOST"],
            case.env["TLS_TIDB_PORT"],
            f"--ssl-ca={tls_dir}/ca.pem",
            f"--ssl-cert={tls_dir}/server.pem",
            f"--ssl-key={tls_dir}/server-key.pem",
        )
        case.call(
            "run_sql",
            "CREATE table test.verify_table_eligible(id int primary key, val int);",
            case.env["TLS_TIDB_HOST"],
            case.env["TLS_TIDB_PORT"],
            f"--ssl-ca={tls_dir}/ca.pem",
            f"--ssl-cert={tls_dir}/server.pem",
            f"--ssl-key={tls_dir}/server-key.pem",
        )
        case.call(
            "run_sql",
            "CREATE table test.verify_table_ineligible(id int, val int);",
            case.env["TLS_TIDB_HOST"],
            case.env["TLS_TIDB_PORT"],
            f"--ssl-ca={tls_dir}/ca.pem",
            f"--ssl-cert={tls_dir}/server.pem",
            f"--ssl-key={tls_dir}/server-key.pem",
        )
        # wait for above sql done in the up source
        time.sleep(2)
        case.downstream_table("test.simple1")
        sequential_cases = [
            "list_changefeed",
            "get_changefeed",
            "pause_changefeed",
            "update_changefeed",
            "resume_changefeed",
            "move_table",
            "set_log_level",
            "remove_changefeed",
            "resign_owner",
            "get_tso",
            "verify_table",
            "unsafe_apis",
        ]
        for api_case in (*sequential_cases,):
            print(f"running {api_case}", flush=True)
            case.call("python3", f"{case.directory}/util/test_case.py", api_case, tls_dir)
            time.sleep(1)
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
