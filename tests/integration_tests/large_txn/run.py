#!/usr/bin/env python3
"""Verify TiCDC replicates the full large-transaction workload."""

from harness import Case


def main():
    case = Case(__file__)
    if case.sink != "mysql":
        return
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        for side in ("UP", "DOWN"):
            case.sql("CREATE DATABASE large_txn", side)
        pd = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
        case.server("--addr", "127.0.0.1:8300", "--pd", pd)
        uri = f"mysql://root@{case.env['DOWN_TIDB_HOST']}:{case.env['DOWN_TIDB_PORT']}/?transaction-atomicity=none"
        case.call("cdc_cli_changefeed", "create", f"--sink-uri={uri}")
        case.workload("large_txn.py", "--host", case.env["UP_TIDB_HOST"], "--port", case.env["UP_TIDB_PORT"],
                      "--database", "large_txn", "--rows=1000", "--txns=10")
        case.compare("diff_config.toml", 200, 3)
        case.finish(check_logs=False)


if __name__ == "__main__":
    main()
