import time

from harness import Case


def main(name=None):
    with Case(__file__, name=name) as case:
        max_retries = "50"

        # storage and kafka are the same as mysql
        if case.sink != "mysql":
            case.skip("unsupported configuration")
        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work, "--multiple-upstream-pd", "true")
        case.server("--logsuffix", "1")
        # wait for cdc run
        case.wait_for(
            int(max_retries),
            lambda: case.pipeline(
                [((case.binary, "cli", "capture", "list"), {"stderr": -2}), (("grep", '"is-owner": true'), {})],
                check=False,
            )
            == 0,
        )
        owner_pid = case.call("get_cdc_pid", case.env["CDC_HOST"], case.env["CDC_PORT"], capture=True)
        owner_id = case.pipeline(
            [((case.binary, "cli", "capture", "list"), {"stderr": -2}), (("awk", "-F", '"', "/id/{print $4}"), {})],
            capture=True,
        )
        print("owner pid:", owner_pid, flush=True)
        print("owner id", owner_id, flush=True)
        case.server("--addr", "127.0.0.1:8301", "--logsuffix", "2")
        case.wait_for(
            int(max_retries),
            lambda: case.pipeline(
                [
                    ((case.binary, "cli", "capture", "list"), {"stderr": -2}),
                    (("grep", "-v", owner_id), {}),
                    (("grep", "id"), {}),
                ],
                check=False,
            )
            == 0,
        )
        capture_id = case.pipeline(
            [
                ((case.binary, "cli", "capture", "list"), {"stderr": -2}),
                (("awk", "-F", '"', '/\\"id/{print $4}'), {}),
                (("grep", "-v", owner_id), {}),
            ],
            capture=True,
        )
        print("capture_id:", capture_id, flush=True)
        case.call("python3", f"{case.directory}/util/test_case.py", "check_health")
        case.call("python3", f"{case.directory}/util/test_case.py", "get_status")
        if case.env["NEXT_GEN"] == "1":
            case.call("python3", f"{case.directory}/util/test_case.py", "check_keyspace_guidance")
        sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
        case.sql("CREATE table test.t1(id int primary key, val int);")
        time.sleep(3)
        case.call("python3", f"{case.directory}/util/test_case.py", "create_changefeed", sink_uri)
        case.sql("CREATE table test.simple(id int primary key, val int);")
        case.sql("CREATE table test.`simple-dash`(id int primary key, val int);")
        case.sql("CREATE table test.simple1(id int primary key, val int);")
        case.sql("CREATE table test.simple2(id int primary key, val int);")
        case.sql("INSERT INTO test.simple1(id, val) VALUES (1, 1);")
        case.sql("INSERT INTO test.simple1(id, val) VALUES (2, 2);")
        # wait for above sql done in the up source
        time.sleep(2)
        case.downstream_table("test.simple1")
        sequential_cases1 = ["list_changefeed", "get_changefeed", "pause_changefeed", "update_changefeed"]
        for api_case in (*sequential_cases1,):
            case.call("python3", f"{case.directory}/util/test_case.py", api_case)
        # kill the cdc owner server
        case.call("kill_cdc_pid", owner_pid)
        # check that the new owner is elected
        case.wait_for(
            int(max_retries),
            lambda: case.pipeline(
                [
                    ((case.binary, "cli", "capture", "list", "--server", "http://127.0.0.1:8301"), {"stderr": -2}),
                    (("grep", capture_id, "-A1"), {}),
                    (("grep", '"is-owner": true'), {}),
                ],
                check=False,
            )
            == 0,
        )
        # restart the old owner capture
        case.server()
        case.wait_for(
            int(max_retries),
            lambda: case.pipeline(
                [
                    ((case.binary, "cli", "capture", "list"), {"stderr": -2}),
                    (("grep", '"address": "127.0.0.1:8300"'), {}),
                ],
                check=False,
            )
            == 0,
        )
        # make sure api works well after one owner was killed and another owner was elected
        sequential_cases2 = [
            "list_changefeed",
            "get_changefeed",
            "pause_changefeed",
            "resume_changefeed",
            "move_table",
            "set_log_level",
            "remove_changefeed",
            "resign_owner",
            "get_tso",
        ]
        for api_case in (*sequential_cases2,):
            case.call("python3", f"{case.directory}/util/test_case.py", api_case)
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
