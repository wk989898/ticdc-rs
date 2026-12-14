"""Check the server HTTPS health endpoint with a client certificate."""

from pathlib import Path

from harness import Case


def main():
    with Case(__file__) as case:
        tls_dir = str(Path(f"{case.directory}/../_certificates").resolve())

        # This case is only meaningful for the classic architecture tests.
        if case.env["NEXT_GEN"] == "1":
            case.skip("unsupported configuration")
        # storage and kafka are the same as mysql.
        if case.sink != "mysql":
            case.skip("unsupported configuration")
        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.call("start_tls_tidb_cluster", "--workdir", case.work, "--tlsdir", tls_dir)
        logsuffix = f"_{case.name}"
        case.pipeline(
            [
                (
                    (
                        "run_cdc_server",
                        "--workdir",
                        case.work,
                        "--binary",
                        case.binary,
                        "--logsuffix",
                        logsuffix,
                        "--pd",
                        f"https://{case.env['TLS_PD_HOST']}:{case.env['TLS_PD_PORT']}",
                        "--addr",
                        "127.0.0.1:8300",
                        "--tlsdir",
                        tls_dir,
                        "--cert-allowed-cn",
                        "client",
                    ),
                    {},
                )
            ]
        )
        # The common name of client.pem
        # Verify the server is actually serving HTTPS.
        health_code = case.call(
            "curl",
            "-o",
            "/dev/null",
            "-s",
            "-w",
            "%{http_code}",
            "--cacert",
            f"{tls_dir}/ca.pem",
            "--cert",
            f"{tls_dir}/client.pem",
            "--key",
            f"{tls_dir}/client-key.pem",
            "--user",
            "ticdc:ticdc_secret",
            "--max-time",
            "20",
            "https://127.0.0.1:8300/api/v2/health",
            capture=True,
        )
        if health_code != "200":
            print(f"unexpected /api/v2/health http code: {health_code}", flush=True)
            raise SystemExit(1)
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
