# Copyright 2025 PingCAP, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# See the License for the specific language governing permissions and
# limitations under the License.

import random

from harness import Case


def main():
    with Case(__file__) as case:
        sink_uri = ""
        topic_name = ""
        changefeed_data = ""
        pd_addr = ""
        start_ts = ""
        state = ""

        def kill_cdc_and_restart(*args):
            nonlocal pd_addr
            pd_addr = args[0]
            work_dir = args[1]
            cdc_binary = args[2]
            cdc_pid = case.call("get_cdc_pid", case.env["CDC_HOST"], case.env["CDC_PORT"], capture=True)
            case.call("kill_cdc_pid", cdc_pid)
            case.call("run_cdc_server", "--workdir", work_dir, "--binary", cdc_binary, "--pd", pd_addr)

        def run_restart_and_check():
            nonlocal sink_uri, topic_name, changefeed_data, pd_addr, start_ts, state
            if case.sink != "mysql":
                case.skip("unsupported configuration")
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            start_ts = case.timestamp()
            case.sql("CREATE DATABASE restart_changefeed;")
            case.server()
            topic_name = f"ticdc-restart-changefeed-{random.randrange(32768)}"
            match str(case.sink):
                case _:
                    sink_uri = "mysql://normal:123456@127.0.0.1:3306/?max-txn-row=1"
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--start-ts={start_ts}",
                f"--sink-uri={sink_uri}",
                "-c",
                "changefeed-restart",
            )
            case.sql("CREATE TABLE restart_changefeed.finish_mark_1 (a int primary key);")
            case.downstream_table("restart_changefeed.finish_mark_1", "300")
            case.compare("conf/diff_config.toml", "300")
            case.sql("INSERT INTO restart_changefeed.finish_mark_1 VALUES (1);")
            case.compare("conf/diff_config.toml", "300")
            pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
            kill_cdc_and_restart(pd_addr, case.work, case.binary)
            changefeed_data = case.pipeline(
                [(("cdc_cli_changefeed", "query", "-c", "changefeed-restart", "-s"), {"stderr": "/dev/null"})],
                capture=True,
            )
            if not changefeed_data:
                raise SystemExit(1)
            state = case.pipeline([(("echo", changefeed_data), {}), (("jq", "-r", ".state"), {})], capture=True)
            if state != "normal":
                raise SystemExit(1)
            case.call("cleanup_process", case.binary)
            case.call("stop_tidb_cluster")

        def run_pause_restart_resume():
            nonlocal sink_uri, topic_name, changefeed_data, pd_addr, start_ts, state
            if case.sink != "mysql":
                case.skip("unsupported configuration")
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            start_ts = case.timestamp()
            case.server()
            topic_name = f"ticdc-restart-changefeed-{random.randrange(32768)}"
            match str(case.sink):
                case _:
                    sink_uri = "mysql://normal:123456@127.0.0.1:3306/?max-txn-row=1"
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--start-ts={start_ts}",
                f"--sink-uri={sink_uri}",
                "-c",
                "changefeed-restart",
            )
            case.call("cdc_cli_changefeed", "pause", "-c", "changefeed-restart")
            pd_addr = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
            kill_cdc_and_restart(pd_addr, case.work, case.binary)
            changefeed_data = case.pipeline(
                [(("cdc_cli_changefeed", "query", "-c", "changefeed-restart", "-s"), {"stderr": "/dev/null"})],
                capture=True,
            )
            if not changefeed_data:
                raise SystemExit(1)
            state = case.pipeline([(("echo", changefeed_data), {}), (("jq", "-r", ".state"), {})], capture=True)
            if state != "stopped":
                raise SystemExit(1)
            case.call("cdc_cli_changefeed", "resume", "-c", "changefeed-restart")
            changefeed_data = case.pipeline(
                [(("cdc_cli_changefeed", "query", "-c", "changefeed-restart", "-s"), {"stderr": "/dev/null"})],
                capture=True,
            )
            if not changefeed_data:
                raise SystemExit(1)
            state = case.pipeline([(("echo", changefeed_data), {}), (("jq", "-r", ".state"), {})], capture=True)
            if state != "normal":
                raise SystemExit(1)
            case.call("cleanup_process", case.binary)
            case.call("stop_tidb_cluster")

        run_restart_and_check()
        run_pause_restart_resume()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
