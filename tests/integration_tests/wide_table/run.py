#!/usr/bin/env python3
"""Replicate and compare wide rows, including updates after schema changes."""

from harness import Case


def main():
    with Case(__file__) as case:
        case.start_open_replication("ticdc-wide-table", "mysql+ssl://normal:123456@127.0.0.1:3306/")
        case.workload("wide_table.py", "--source-host", case.env["UP_TIDB_HOST"],
                      "--source-port", case.env["UP_TIDB_PORT"], log="wide_table_case.log")
        case.downstream_table("wide_table.finish_mark")
        case.compare("conf/diff_config.toml")
        case.finish()


if __name__ == "__main__":
    main()
