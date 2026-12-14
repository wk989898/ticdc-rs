# [DESCRIPTION]:
#   This test verifies that redo log replay preserves table route target names.
#   It first runs a table_route-style SQL workload through normal replication,
#   then blocks MySQL DML writes, writes more source DML, and applies redo logs
#   to confirm the replayed rows still land in routed downstream tables.

import time

from harness import Case


def main():
    with Case(__file__) as case:
        redo_dir = "/tmp/tidb_cdc_test/redo_apply_table_route/redo"
        sql_res_file = f"{case.env['OUT_DIR']}/{case.name}/sql_res.{case.name}.log"

        def cleanup_redo_dir():
            case.call("rm", "-rf", redo_dir)
            case.call("mkdir", "-p", redo_dir)

        def query_count(sql, host, port):
            case.pipeline([(("run_sql", sql, host, port), {"output": ("/dev/null", "wb")})], pipefail=True)
            return case.pipeline(
                [
                    (("grep", "-oE", "cnt:[[:space:]]*[0-9]+", sql_res_file), {}),
                    (("grep", "-oE", "[0-9]+"), {}),
                ],
                capture=True,
                check=False,
                pipefail=True,
            ) or "0"

        def wait_query_count(*args):
            sql = args[0]
            host = args[1]
            port = args[2]
            expected = args[3]
            retries = (args[4] if len(args) >= 5 else "") or "30"
            while int(retries) > 0:
                actual = ""
                actual = query_count(sql, host, port)
                if actual == expected:
                    return 0
                retries = int(retries) - 1
                time.sleep(1)
            print(f"ERROR: timeout waiting for expected count ({expected}) for query: {sql}", flush=True)
            return 1

        def require_equal(actual, expected, message):

            if actual != expected:
                print(f"ERROR: {message}, expected {expected}, got {actual}", flush=True)
                raise SystemExit(1)

        def verify_normal_table_route():
            case.downstream_table("target_db.finish_mark_routed", "90")
            source_users_count = ""
            target_users_count = ""
            source_extra_count = ""
            target_extra_count = ""
            source_users_count = query_count(
                "SELECT COUNT(*) AS cnt FROM source_db.users;", case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"]
            )
            source_extra_count = query_count(
                "SELECT COUNT(*) AS cnt FROM source_extra_db.external_users;",
                case.env["UP_TIDB_HOST"],
                case.env["UP_TIDB_PORT"],
            )
            wait_query_count(
                "SELECT COUNT(*) AS cnt FROM target_db.users_routed;",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
                source_users_count,
                "90",
            )
            wait_query_count(
                "SELECT COUNT(*) AS cnt FROM target_extra_db.external_users_routed;",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
                source_extra_count,
                "90",
            )
            target_users_count = query_count(
                "SELECT COUNT(*) AS cnt FROM target_db.users_routed;",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            target_extra_count = query_count(
                "SELECT COUNT(*) AS cnt FROM target_extra_db.external_users_routed;",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            require_equal(target_users_count, source_users_count, "normal table route users count mismatch")
            require_equal(target_extra_count, source_extra_count, "normal table route external_users count mismatch")
            case.call(
                "check_table_not_exists", "source_db.users", case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"]
            )
            case.call(
                "check_table_not_exists",
                "source_extra_db.external_users",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            case.call(
                "check_table_not_exists",
                "target_db.temp_table_routed",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            case.call(
                "check_table_not_exists",
                "target_db.to_be_dropped_routed",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            case.sql("SHOW CREATE VIEW target_db.user_order_view_routed", "DOWN")
            case.call("check_contains", "user_order_view_routed")
            case.call("check_contains", "users_routed")
            case.call("check_contains", "orders_routed")

        def write_redo_only_dml():
            case.sql("INSERT INTO source_db.users VALUES (100, 'redo_user', 'redo_user@example.com');")
            case.sql("UPDATE source_db.users SET email = 'redo_alice@example.com' WHERE id = 1;")
            case.sql("INSERT INTO source_db.orders VALUES (100, 100, 1000.00);")
            case.sql(
                "INSERT INTO source_extra_db.external_users VALUES (100, 'redo_external', 'redo_external@example.com');"
            )
            case.sql(
                "UPDATE source_extra_db.external_users SET email = 'redo_external_alice@example.com' WHERE id = 1;"
            )
            case.sql("INSERT INTO source_db.finish_mark VALUES (2);")

        def verify_redo_apply_route():
            source_users_count = ""
            target_users_count = ""
            source_orders_count = ""
            target_orders_count = ""
            source_extra_count = ""
            target_extra_count = ""
            source_finish_count = ""
            target_finish_count = ""
            source_users_count = query_count(
                "SELECT COUNT(*) AS cnt FROM source_db.users;", case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"]
            )
            target_users_count = query_count(
                "SELECT COUNT(*) AS cnt FROM target_db.users_routed;",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            source_orders_count = query_count(
                "SELECT COUNT(*) AS cnt FROM source_db.orders;", case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"]
            )
            target_orders_count = query_count(
                "SELECT COUNT(*) AS cnt FROM target_db.orders_routed;",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            source_extra_count = query_count(
                "SELECT COUNT(*) AS cnt FROM source_extra_db.external_users;",
                case.env["UP_TIDB_HOST"],
                case.env["UP_TIDB_PORT"],
            )
            target_extra_count = query_count(
                "SELECT COUNT(*) AS cnt FROM target_extra_db.external_users_routed;",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            source_finish_count = query_count(
                "SELECT COUNT(*) AS cnt FROM source_db.finish_mark;", case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"]
            )
            target_finish_count = query_count(
                "SELECT COUNT(*) AS cnt FROM target_db.finish_mark_routed;",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            require_equal(target_users_count, source_users_count, "redo apply users count mismatch")
            require_equal(target_orders_count, source_orders_count, "redo apply orders count mismatch")
            require_equal(target_extra_count, source_extra_count, "redo apply external_users count mismatch")
            require_equal(target_finish_count, source_finish_count, "redo apply finish_mark count mismatch")
            case.sql("SELECT email AS routed_email FROM target_db.users_routed WHERE id = 1;", "DOWN")
            case.call("check_contains", "redo_alice@example.com")
            case.sql("SELECT name AS routed_name FROM target_db.users_routed WHERE id = 100;", "DOWN")
            case.call("check_contains", "redo_user")
            case.sql("SELECT email AS routed_email FROM target_extra_db.external_users_routed WHERE id = 1;", "DOWN")
            case.call("check_contains", "redo_external_alice@example.com")
            case.sql("SELECT name AS routed_name FROM target_extra_db.external_users_routed WHERE id = 100;", "DOWN")
            case.call("check_contains", "redo_external")
            case.call(
                "check_table_not_exists", "source_db.users", case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"]
            )
            case.call(
                "check_table_not_exists",
                "source_extra_db.external_users",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )

        def run():
            if case.sink != "mysql":
                print("skip redo apply table route test for non-mysql sink", flush=True)
                return
            case.reset_workdir()
            cleanup_redo_dir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            start_ts = case.timestamp()
            case.server("--cluster-id", case.env["KEYSPACE_NAME"])
            sink_uri = f"mysql://root@{case.env['DOWN_TIDB_HOST']}:{case.env['DOWN_TIDB_PORT']}/"
            changefeed_id = "redo-table-route-test"
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--start-ts={start_ts}",
                f"--sink-uri={sink_uri}",
                f"--changefeed-id={changefeed_id}",
                f"--config={str(case.directory) + '/conf/changefeed.toml'}",
            )
            case.sql_file("data/test.sql")
            verify_normal_table_route()
            pre_redo_users_count = ""
            pre_redo_users_count = query_count(
                "SELECT COUNT(*) AS cnt FROM target_db.users_routed;",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            case.call("cleanup_process", case.binary)
            case.env["TICDC_RS_FAILPOINTS"] = "ticdc-rs/sql/MySQLSinkHangLongTime=return(true)"
            case.server("--cluster-id", case.env["KEYSPACE_NAME"])
            write_redo_only_dml()
            storage_path = f"file://{redo_dir}"
            tmp_download_path = f"{case.work}/cdc_data/redo/{changefeed_id}"
            current_tso = ""
            current_tso = case.timestamp()
            case.retry(
                50, "check_redo_resolved_ts", changefeed_id, current_tso, storage_path, f"{tmp_download_path}/meta"
            )
            case.call("cleanup_process", case.binary)
            case.env["TICDC_RS_FAILPOINTS"] = ""
            target_users_before_redo = ""
            target_users_before_redo = query_count(
                "SELECT COUNT(*) AS cnt FROM target_db.users_routed;",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            require_equal(
                target_users_before_redo, pre_redo_users_count, "failpoint did not block MySQL DML before redo apply"
            )
            if not (
                case.pipeline(
                    [
                        (
                            (
                                case.binary,
                                "redo",
                                "apply",
                                f"--tmp-dir={str(tmp_download_path) + '/apply'}",
                                f"--storage={storage_path}",
                                f"--sink-uri=mysql://root@{case.env['DOWN_TIDB_HOST']}:{case.env['DOWN_TIDB_PORT']}/?safe-mode=true",
                            ),
                            {"stderr": -2},
                        ),
                        (("tee", f"{case.work}/redo_apply.log"), {}),
                    ],
                    check=False,
                    pipefail=True,
                )
                == 0
            ):
                print("Redo apply failed", flush=True)
                case.call("cat", f"{case.work}/redo_apply.log")
                raise SystemExit(1)
            verify_redo_apply_route()
            case.server("--cluster-id", case.env["KEYSPACE_NAME"])
            case.sql("INSERT INTO source_db.users VALUES (101, 'after_redo', 'after_redo@example.com');")
            wait_query_count(
                "SELECT COUNT(*) AS cnt FROM target_db.users_routed WHERE id = 101 AND name = 'after_redo';",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
                "1",
                "30",
            )
            case.call("cleanup_process", case.binary)

        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
