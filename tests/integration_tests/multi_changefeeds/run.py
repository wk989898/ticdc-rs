"""Verify writes continue across six feeds when one of three captures exits."""

import os
import signal
import time

from harness import Case


def write(case):
    sequence = 0
    while True:
        sequence += 1
        for index in range(1, 7):
            case.sql(f"INSERT INTO test{index}.t{index} (data) VALUES "
                     f"('round_{sequence}_data_{index}'), ('round_{sequence}_extra_{index}')")


def main():
    with Case(__file__) as case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.server("--addr", "127.0.0.1:8300", "--logsuffix", "server1")
        for index in range(1, 7):
            config = case.directory / f"conf/changefeed{index}.toml"
            if index == 1:
                uri = case.open_replication("ticdc-autorandom-test", "mysql://normal:123456@127.0.0.1:3306/",
                                            feed_id="test1", changefeed_config=config, consumer_config=config,
                                            consumer_use_sink_uri=True)
            else:
                case.call("cdc_cli_changefeed", "create", f"--sink-uri={uri}", f"--config={config}", "-c", f"test{index}")
        for index in range(1, 7):
            case.sql(f"CREATE DATABASE test{index}")
            case.sql(f"CREATE TABLE test{index}.t{index} (id INT PRIMARY KEY AUTO_INCREMENT, "
                     "data VARCHAR(255), created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)")

        writer = case.background(write, case)
        case.server("--addr", "127.0.0.1:8301", "--logsuffix", "server2")
        time.sleep(15)
        case.server("--addr", "127.0.0.1:8302", "--logsuffix", "server3")
        time.sleep(20)
        time.sleep(90)
        pid = int(case.call("get_cdc_pid", "127.0.0.1", 8301, capture=True).split()[0])
        if case.sink == "mysql":
            case.workload("multi_writer_witness.py", "before-kill", case.work, pid)
        os.kill(pid, signal.SIGTERM)
        print(f"Killed CDC server with PID: {pid}", flush=True)
        if case.sink == "mysql":
            case.workload("multi_writer_witness.py", "after-exit", case.work, pid)
        time.sleep(30)
        if case.sink == "mysql":
            case.workload("multi_writer_witness.py", "before-stop", case.work, pid)
        if not writer.is_alive():
            raise AssertionError("the workload stopped before the capture failover finished")
        writer.terminate()
        writer.join(timeout=10)
        if writer.is_alive():
            raise TimeoutError("the fixture writer did not stop")
        time.sleep(30)
        case.compare("conf/diff_config.toml", 500)
        case.finish()


if __name__ == "__main__":
    main()
