# Set error handler

import time

from harness import Case


def main():
    with Case(__file__) as case:
        capture_id = ""
        capture_pid = ""
        owner_id = ""
        owner_pid = ""
        # Set error handler
        max_retries = "10"

        def test_owner_ha():
            test_kill_owner()
            test_hang_up_owner()
            test_expire_owner()
            test_owner_retryable_error()
            test_delete_owner_key()

        # test_kill_owner starts two captures and kill the owner
        # we expect the live capture will be elected as the new
        # owner

        def test_kill_owner():
            nonlocal capture_id, owner_id, owner_pid
            print("run test case test_kill_owner", flush=True)
            # record tso before we create tables to skip the system table DDLs
            start_ts = case.timestamp()
            case.sql("CREATE table test.availability1(id int primary key, val int);")
            case.sql("CREATE table test.availability2(id int primary key, val int);")
            case.sql("CREATE table test.availability3(id int primary key, val int);")
            # start a capture server
            case.server("--logsuffix", "test_kill_owner.server1")
            # create changefeed after cdc is started
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--start-ts={start_ts}",
                "--sink-uri=mysql://normal:123456@127.0.0.1:3306/",
            )
            # ensure the server become the owner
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
                [
                    ((case.binary, "cli", "capture", "list"), {"stderr": -2}),
                    (("awk", "-F", '"', '/\\"id/{print $4}'), {}),
                ],
                capture=True,
            )
            print("owner pid:", owner_pid, flush=True)
            print("owner id", owner_id, flush=True)
            # run another server
            print("Start to run another server", flush=True)
            case.server("--addr", "127.0.0.1:8301", "--logsuffix", "test_kill_owner.server2")
            case.wait_for(
                int(max_retries),
                lambda: case.pipeline(
                    [
                        ((case.binary, "cli", "capture", "list"), {"stderr": -2}),
                        (("grep", "-v", owner_id), {}),
                        (("grep", "-v", "cluster_id"), {}),
                        (("grep", "id"), {}),
                    ],
                    check=False,
                )
                == 0,
            )
            capture_id = case.pipeline(
                [
                    ((case.binary, "cli", "capture", "list", "--server", "http://127.0.0.1:8301"), {"stderr": -2}),
                    (("awk", "-F", '"', '/\\"id/{print $4}'), {}),
                    (("grep", "-v", owner_id), {}),
                ],
                capture=True,
            )
            print("capture_id:", capture_id, flush=True)
            # kill the server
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
            print("test_kill_owner: pass", flush=True)
            case.call("cleanup_process", case.binary)

        # test_hang_up_owner starts two captures and stops the owner
        # by sending a SIGSTOP signal.
        # We expect another capture will be elected as the new owner

        def test_hang_up_owner():
            nonlocal capture_id, owner_id, owner_pid
            print("run test case test_hang_up_owner", flush=True)
            case.server("--logsuffix", "test_hang_up_owner.server1")
            # ensure the server become the owner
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
                [
                    ((case.binary, "cli", "capture", "list"), {"stderr": -2}),
                    (("awk", "-F", '"', '/\\"id/{print $4}'), {}),
                ],
                capture=True,
            )
            print("owner pid:", owner_pid, flush=True)
            print("owner id", owner_id, flush=True)
            # run another server
            print("Start to run another server", flush=True)
            case.server("--addr", "127.0.0.1:8301", "--logsuffix", "test_hang_up_owner.server2")
            case.wait_for(
                int(max_retries),
                lambda: case.pipeline(
                    [
                        ((case.binary, "cli", "capture", "list"), {"stderr": -2}),
                        (("grep", "-v", owner_id), {}),
                        (("grep", "-v", "cluster_id"), {}),
                        (("grep", "id"), {}),
                    ],
                    check=False,
                )
                == 0,
            )
            # ensure $MAX_RETRIES "$CDC_BINARY cli capture list --server 'http://127.0.0.1:8301'  2>&1 | grep -v \"$owner_id\" | grep id"
            # capture_id=$($CDC_BINARY cli capture list 2>&1 | awk -F '"' '/\"id/{print $4}' | grep -v "$owner_id")
            capture_id = case.pipeline(
                [
                    ((case.binary, "cli", "capture", "list", "--server", "http://127.0.0.1:8301"), {"stderr": -2}),
                    (("awk", "-F", '"', '/\\"id/{print $4}'), {}),
                    (("grep", "-v", owner_id), {}),
                ],
                capture=True,
            )
            print("capture_id:", capture_id, flush=True)
            # stop the owner
            case.call("kill", "-SIGSTOP", owner_pid)
            # check that the new owner is elected
            case.wait_for(
                int(max_retries),
                lambda: case.pipeline(
                    [
                        (
                            ("etcdctl", "get", "/tidb/cdc/default/__cdc_meta__/owner", "--prefix"),
                            {"env": {"ETCDCTL_API": "3"}},
                        ),
                        (("grep", capture_id), {}),
                    ],
                    check=False,
                )
                == 0,
            )
            # resume the original process
            case.call("kill", "-SIGCONT", owner_pid)
            print("test_hang_up_owner: pass", flush=True)
            case.call("cleanup_process", case.binary)

        # test_expire_owner stops the owner by sending
        # the SIGSTOP signal and wait until its session expires.
        # And then we resume the owner.
        # We expect the data to be replicated after resuming the owner.

        def test_expire_owner():
            nonlocal owner_id, owner_pid
            print("run test case test_expire_owner", flush=True)
            case.server("--logsuffix", "test_expire_owner.server1")
            # ensure the server become the owner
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
                [
                    ((case.binary, "cli", "capture", "list"), {"stderr": -2}),
                    (("awk", "-F", '"', '/\\"id/{print $4}'), {}),
                ],
                capture=True,
            )
            print("owner pid:", owner_pid, flush=True)
            print("owner id", owner_id, flush=True)
            # stop the owner
            case.call("kill", "-SIGSTOP", owner_pid)
            if str(case.call("uname", capture=True)) == "Darwin":
                print("process status:", case.call("ps", "-p", owner_pid, "-o", "state=", capture=True), flush=True)
            else:
                print("process status:", case.call("ps", "-h", "-p", owner_pid, "-o", "s", capture=True), flush=True)
            # ensure the session has expired
            case.wait_for(
                int(max_retries),
                lambda: case.pipeline(
                    [
                        (
                            ("etcdctl", "get", "/tidb/cdc/default/__cdc_meta__/owner", "--prefix"),
                            {"env": {"ETCDCTL_API": "3"}},
                        ),
                        (("grep", "-v", owner_id), {}),
                    ],
                    check=False,
                )
                == 0,
            )
            # resume the owner
            case.call("kill", "-SIGCONT", owner_pid)
            case.sql("REPLACE INTO test.availability1(id, val) VALUES (2, 22);")
            case.wait_for(
                int(max_retries),
                lambda: nonempty("select id, val from test.availability1 where id=2 and val=22") in (None, 0),
            )
            print("test_expire_owner pass", flush=True)
            case.call("cleanup_process", case.binary)

        # test some retryable error meeting in the campaign owner loop

        def test_owner_retryable_error():
            nonlocal capture_id, capture_pid, owner_id, owner_pid
            print("run test case test_owner_retryable_error", flush=True)
            case.env["TICDC_RS_FAILPOINTS"] = "ticdc-rs/server/campaign-compacted-error=1*return(true)"
            # start a capture server
            case.server("--logsuffix", "test_owner_retryable_error.server1")
            # ensure the server become the owner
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
                [
                    ((case.binary, "cli", "capture", "list"), {"stderr": -2}),
                    (("awk", "-F", '"', '/\\"id/{print $4}'), {}),
                ],
                capture=True,
            )
            print("owner pid:", owner_pid, flush=True)
            print("owner id", owner_id, flush=True)
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/coordinator/coordinator-run-with-error=1*return(true);ticdc-rs/server/resign-failed=1*return(true)"
            )
            # run another server
            case.server("--logsuffix", "test_owner_retryable_error.server2", "--addr", "127.0.0.1:8301")
            case.wait_for(
                int(max_retries),
                lambda: case.pipeline(
                    [
                        ((case.binary, "cli", "capture", "list"), {"stderr": -2}),
                        (("grep", "-v", owner_id), {}),
                        (("grep", "-v", "cluster_id"), {}),
                        (("grep", "id"), {}),
                    ],
                    check=False,
                )
                == 0,
            )
            capture_pid = case.call("get_cdc_pid", "127.0.0.1", "8301", capture=True)
            capture_id = case.pipeline(
                [
                    ((case.binary, "cli", "capture", "list", "--server", "http://127.0.0.1:8301"), {"stderr": -2}),
                    (("awk", "-F", '"', '/\\"id/{print $4}'), {}),
                    (("grep", "-v", owner_id), {}),
                ],
                capture=True,
            )
            print("capture_id:", capture_id, flush=True)
            # resign the first capture, the second capture campaigns to be owner.
            # However we have injected two failpoints, the second capture owner runs
            # with error and before it exits resign owner also failed, so the second
            # capture will restart and the first capture campaigns to be owner again.
            case.call("curl", "-X", "POST", "http://127.0.0.1:8300/api/v2/owner/resign")
            case.wait_for(
                int(max_retries),
                lambda: case.pipeline(
                    [
                        (
                            ("etcdctl", "get", "/tidb/cdc/default/__cdc_meta__/owner", "--prefix"),
                            {"env": {"ETCDCTL_API": "3"}},
                        ),
                        (("grep", owner_id), {}),
                    ],
                    check=False,
                )
                == 0,
            )
            print("test_owner_retryable_error pass", flush=True)
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.call("cleanup_process", case.binary)

        # make sure when owner key in etcd is deleted, the owner will resign,
        # and only one owner exists in the cluster at the same time.

        def test_delete_owner_key():
            nonlocal capture_id, capture_pid, owner_id, owner_pid
            print("run test case delete_owner_key", flush=True)
            # start a capture server
            case.server("--logsuffix", "test_gap_between_watch_capture.server1")
            # ensure the server become the owner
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
            owner_key = case.pipeline(
                [
                    (("etcdctl", "get", "/tidb/cdc/default/__cdc_meta__/owner", "--prefix"), {}),
                    (("grep", "-B", "1", owner_id), {}),
                    (("head", "-n", "1"), {}),
                ],
                capture=True,
            )
            print("owner pid:", owner_pid, flush=True)
            print("owner id", owner_id, flush=True)
            print("owner key", owner_key, flush=True)
            # run another server
            case.server("--addr", "127.0.0.1:8301", "--logsuffix", "test_gap_between_watch_capture.server2")
            case.wait_for(
                int(max_retries),
                lambda: case.pipeline(
                    [
                        ((case.binary, "cli", "capture", "list"), {"stderr": -2}),
                        (("grep", "-v", owner_id), {}),
                        (("grep", "-v", "cluster_id"), {}),
                        (("grep", "id"), {}),
                    ],
                    check=False,
                )
                == 0,
            )
            capture_pid = case.pipeline(
                [(("pgrep", case.binary), {}), (("awk", "{print $1}"), {}), (("grep", "-v", owner_pid), {})],
                capture=True,
            )
            capture_id = case.pipeline(
                [
                    ((case.binary, "cli", "capture", "list", "--server", "http://127.0.0.1:8301"), {"stderr": -2}),
                    (("awk", "-F", '"', '/\\"id/{print $4}'), {}),
                    (("grep", "-v", owner_id), {}),
                ],
                capture=True,
            )
            print("capture_id:", capture_id, flush=True)
            case.call("etcdctl", "del", owner_key)
            case.wait_for(
                int(max_retries),
                lambda: case.pipeline(
                    [
                        (
                            ("etcdctl", "get", "/tidb/cdc/default/__cdc_meta__/owner", "--prefix"),
                            {"env": {"ETCDCTL_API": "3"}},
                        ),
                        (("grep", capture_id), {}),
                    ],
                    check=False,
                )
                == 0,
            )
            print("owner key deleted", flush=True)
            # ensure the it's not the owner
            case.wait_for(
                int(max_retries),
                lambda: case.pipeline(
                    [(("curl", "-X", "GET", "http://127.0.0.1:8300/status"), {}), (("grep", '"is_owner": false'), {})],
                    check=False,
                )
                == 0,
            )
            time.sleep(3)
            for i in range(1, 3 + 1):
                case.sql(f"INSERT INTO test.availability{i}(id, val) VALUES (1, 1);")
                case.wait_for(
                    int(max_retries),
                    lambda: nonempty(f"select id, val from test.availability{i} where id=1 and val=1") in (None, 0),
                )
                case.sql(f"UPDATE test.availability{i} set val = 22 where id = 1;")
                case.wait_for(
                    int(max_retries),
                    lambda: nonempty(f"select id, val from test.availability{i} where id=1 and val=22") in (None, 0),
                )
                case.sql(f"DELETE from test.availability{i} where id=1;")
                case.wait_for(
                    int(max_retries), lambda: empty(f"select id, val from test.availability{i} where id=1") in (None, 0)
                )
            case.env["TICDC_RS_FAILPOINTS"] = ""
            print("delete_owner_key pass", flush=True)
            case.call("cleanup_process", case.binary)

        # Set error handler
        max_retries = "50"

        def sql_check():
            case.sql("SELECT id, val FROM test.availability1;", "DOWN")
            expected = ("id: 1", "val: 1", "id: 2", "val: 22")
            return all(case.call("check_contains", value, check=False) == 0 for value in expected) and (
                case.call("check_not_contains", "id: 3", check=False) == 0
            )

        def check_result():
            case.wait_for(int(max_retries), sql_check)

        def empty(query):
            case.sql(query, "DOWN")
            return case.call("check_not_contains", "id:", check=False)

        def nonempty(query):
            case.sql(query, "DOWN")
            return case.call("check_contains", "id:", check=False)

        def test_capture_ha():
            test_kill_capture()
            test_hang_up_capture()
            test_expire_capture()
            check_result()

        # test_kill_capture starts two servers and kills the working one
        # We expect the task is rebalanced to the live capture and the data
        # continues to replicate.

        def test_kill_capture():
            nonlocal capture_id, owner_id, owner_pid
            print("run test case test_kill_capture", flush=True)
            # start one server
            case.server("--logsuffix", "test_kill_capture.server1")
            # ensure the server become the owner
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
                [
                    ((case.binary, "cli", "capture", "list"), {"stderr": -2}),
                    (("awk", "-F", '"', '/\\"id/{print $4}'), {}),
                ],
                capture=True,
            )
            print("owner pid:", owner_pid, flush=True)
            print("owner id", owner_id, flush=True)
            # wait for the tables to appear
            case.downstream_table("test.availability1", "20")
            case.sql("REPLACE INTO test.availability1 (id, val) VALUES (1, 1);")
            case.wait_for(
                int(max_retries),
                lambda: nonempty("select id, val from test.availability1 where id=1 and val=1") in (None, 0),
            )
            # start the second capture
            print("Start to run another server in test_kill_capture case", flush=True)
            case.server("--addr", "127.0.0.1:8301", "--logsuffix", "test_kill_capture.server2")
            case.wait_for(
                int(max_retries),
                lambda: case.pipeline(
                    [
                        ((case.binary, "cli", "capture", "list"), {"stderr": -2}),
                        (("grep", "-v", owner_id), {}),
                        (("grep", "-v", "cluster_id"), {}),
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
            # kill the owner
            case.call("kill", "-9", owner_pid)
            case.sql("REPLACE INTO test.availability1(id, val) VALUES (2, 2);")
            case.wait_for(
                int(max_retries),
                lambda: nonempty("select id, val from test.availability1 where id=2 and val=2") in (None, 0),
            )
            print("test_kill_capture: pass", flush=True)
            case.call("cleanup_process", case.binary)

        # The successor must replicate while the original writer is still suspended.
        def test_hang_up_capture():
            nonlocal capture_id, owner_id, owner_pid
            print("run test case test_hang_up_capture", flush=True)
            # start one server
            case.server("--logsuffix", "test_hang_up_capture.server1")
            # ensure the server become the owner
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
                [
                    ((case.binary, "cli", "capture", "list"), {"stderr": -2}),
                    (("awk", "-F", '"', '/\\"id/{print $4}'), {}),
                ],
                capture=True,
            )
            print("owner pid:", owner_pid, flush=True)
            print("owner id", owner_id, flush=True)
            # Prove the first process has started replicating before suspending
            # it. Election alone can precede acquisition of the SQL writer lock.
            case.sql("UPDATE test.availability1 SET val=20 WHERE id=2;")
            case.wait_for(
                int(max_retries),
                lambda: nonempty("select id from test.availability1 where id=2 and val=20") in (None, 0),
            )
            # start the second capture
            print("Start to run another server", flush=True)
            case.server("--addr", "127.0.0.1:8301", "--logsuffix", "test_hang_up_capture.server2")
            case.wait_for(
                int(max_retries),
                lambda: case.pipeline(
                    [
                        ((case.binary, "cli", "capture", "list"), {"stderr": -2}),
                        (("grep", "-v", owner_id), {}),
                        (("grep", '"id"'), {}),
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
            case.call("kill", "-STOP", owner_pid)
            try:
                case.sql("REPLACE INTO test.availability1(id, val) VALUES (3, 3);")
                case.wait_for(
                    int(max_retries),
                    lambda: nonempty("select id, val from test.availability1 where id=3 and val=3") in (None, 0),
                )
            finally:
                case.call("kill", "-CONT", owner_pid)
            case.sql("UPDATE test.availability1 SET val=33 WHERE id=3;")
            case.wait_for(
                int(max_retries),
                lambda: nonempty("select id from test.availability1 where id=3 and val=33") in (None, 0),
            )
            print("test_hang_up_capture: pass", flush=True)
            case.call("cleanup_process", case.binary)

        # test_expire_capture start one server and then stop it until
        # the session expires, and then we resume the server.
        # We expect the data to be replicated after resuming the server.

        def test_expire_capture():
            nonlocal owner_id, owner_pid
            print("run test case test_expire_capture", flush=True)
            # start one server
            case.server("--logsuffix", "test_expire_capture.server1")
            # ensure the server become the owner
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
                [
                    ((case.binary, "cli", "capture", "list"), {"stderr": -2}),
                    (("awk", "-F", '"', '/\\"id/{print $4}'), {}),
                ],
                capture=True,
            )
            print("owner pid:", owner_pid, flush=True)
            print("owner id", owner_id, flush=True)
            # stop the owner
            case.call("kill", "-SIGSTOP", owner_pid)
            if str(case.call("uname", capture=True)) == "Darwin":
                print("process status:", case.call("ps", "-p", owner_pid, "-o", "state=", capture=True), flush=True)
            else:
                print("process status:", case.call("ps", "-h", "-p", owner_pid, "-o", "s", capture=True), flush=True)
            # ensure the session has expired
            case.wait_for(
                int(max_retries),
                lambda: case.pipeline(
                    [
                        (
                            ("etcdctl", "get", "/tidb/cdc/default/__cdc_meta__/owner", "--prefix"),
                            {"env": {"ETCDCTL_API": "3"}},
                        ),
                        (("grep", "-v", owner_id), {}),
                    ],
                    check=False,
                )
                == 0,
            )
            # resume the owner
            case.call("kill", "-SIGCONT", owner_pid)
            case.sql("UPDATE test.availability1 set val = 22 where id = 2;")
            case.sql("DELETE from test.availability1 where id = 3;")
            case.wait_for(
                int(max_retries),
                lambda: nonempty("select id, val from test.availability1 where id=2 and val=22") in (None, 0),
            )
            case.wait_for(int(max_retries), lambda: empty("select id from test.availability1 where id=3") in (None, 0))
            print("test_expire_capture: pass", flush=True)
            case.call("cleanup_process", case.binary)

        def prepare():
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)

        if case.sink != "mysql":
            case.skip("requires the SQL sink")
        if case.sink == "mysql":
            prepare()
            test_owner_ha()
            test_capture_ha()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
