#!/usr/bin/env python3
"""Assert CDC's PD and TiKV calls cross its configured HTTP proxy."""

import socket
import subprocess
import sys
import time

from harness import Case, WORKLOADS


def records(path):
    return path.read_text().splitlines()


def main():
    case = Case(__file__)
    if case.sink != "mysql":
        return
    ip = socket.gethostbyname(socket.gethostname())
    if ip.startswith("127."):
        raise RuntimeError("the integration container must have a non-loopback address")
    hosts = ["UP_TIDB_HOST", *(f"UP_{service}_HOST_{n}" for service in ("PD", "TIKV") for n in range(1, 4))]
    case.env.update(dict.fromkeys(hosts, ip))
    with case:
        case.call("stop_tidb_cluster")
        case.call("start_tidb_cluster", "--workdir", case.work)
        ports = [case.env[f"UP_{service}_PORT_{n}"] for service in ("PD", "TIKV") for n in range(1, 4)]
        log = case.work / "test_proxy.log"
        with log.open("w") as output, subprocess.Popen(
                [sys.executable, "-B", str(WORKLOADS / "http_proxy.py"), "--host", ip, "--ports", *ports],
                stdout=output) as proxy:
            try:
                for _ in range(50):
                    lines = records(log)
                    if lines and lines[0].startswith("listening "):
                        break
                    if proxy.poll() is not None:
                        raise RuntimeError("fixture HTTP proxy exited during startup")
                    time.sleep(0.1)
                else:
                    raise TimeoutError("fixture HTTP proxy did not start")
                endpoint = "http://127.0.0.1:" + lines[0].split()[1]
                case.env.update(http_proxy=endpoint, https_proxy=endpoint,
                                no_proxy="127.0.0.1,localhost", NO_PROXY="127.0.0.1,localhost")
                case.call("ensure", 10, "curl", f"http://{ip}:{case.env['UP_PD_PORT_1']}/")
                timestamp = case.timestamp()
                case.server()
                case.call("cdc_cli_changefeed", "create", f"--start-ts={timestamp}", "--sink-uri=blackhole:///")
                for _ in range(30):
                    services = {line.rsplit("/", 1)[0] for line in records(log) if line.startswith("/")}
                    if {"/pdpb.PD", "/tikvpb.Tikv"} <= services:
                        break
                    time.sleep(1)
                else:
                    raise AssertionError(f"missing PD or TiKV proxy traffic: {services}")
                case.finish()
            finally:
                if proxy.poll() is None:
                    proxy.terminate()
                    try:
                        proxy.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        proxy.kill()
                        proxy.wait()


if __name__ == "__main__":
    main()
