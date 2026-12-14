#!/usr/bin/env python3
"""Run the HTTP lifecycle assertions against a real TiCDC capture."""

from harness import Case


def main():
    case = Case(__file__)
    if case.sink != "mysql":
        return
    with case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        for side in ("UP", "DOWN"):
            case.sql("CREATE DATABASE api_v2", side)
        case.sql("CREATE TABLE test.t1(id INT PRIMARY KEY, val INT)")
        case.server()
        case.call("cdc_cli_changefeed", "create", "-c=cf-blackhole", "--sink-uri=blackhole://")
        pd = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
        case.call("check_changefeed_state", pd, "cf-blackhole", "normal", "null", "")
        case.workload("api_v2.py")
        case.finish(check_logs=False)


if __name__ == "__main__":
    main()
