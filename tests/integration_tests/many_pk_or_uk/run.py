#!/usr/bin/env python3
"""Compare replicated primary and unique keys at integer type boundaries."""

from harness import Case


def main():
    case = Case(__file__)
    if case.sink not in {"mysql", "kafka"}:
        return
    with case:
        case.call("stop_tidb_cluster")
        case.start_open_replication("ticdc-many-pk-or-uk-test", "mysql://normal:123456@127.0.0.1:3306/")
        case.workload("key_boundaries.py", "--config", case.directory / "config.toml", log="tester.log")
        case.downstream_table("test.finish_mark")
        case.compare("diff_config.toml")
        case.finish()


if __name__ == "__main__":
    main()
