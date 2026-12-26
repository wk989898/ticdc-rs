from pathlib import Path
import random
import time

from harness import Case
from kafka_selection import registry


def query(case, side, database, sql):
    return case.call("mysql", "-uroot", "-NB", "-h", case.env[f"{side}_TIDB_HOST"],
                     "-P", case.env[f"{side}_TIDB_PORT"], "-D", database, "-e", sql, capture=True)


def verify_views(case, target, extra):
    users = f"`{target}`.`users_routed`"
    orders = f"`{target}`.`orders_routed`"
    views = {
        "correlated_users_view": [f"{orders}.`user_id`", f"{users}.`id`"],
        "aliased_correlated_view": [f"FROM {users} AS `u`", "`o`.`user_id`=`u`.`id`"],
        "nested_correlated_view": [f"{users}.`id`", f"`o1`.`user_id`={users}.`id`"],
    }
    for view, fragments in views.items():
        case.call("check_table_not_exists", f"source_extra_db.{view}",
                  case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"])
        definition = query(case, "DOWN", extra, f"SHOW CREATE VIEW {view}_routed")
        for fragment in fragments:
            if fragment not in definition:
                raise AssertionError(f"{view} lacks {fragment}: {definition}")
        sql = f"SELECT GROUP_CONCAT(id ORDER BY id) FROM {view}"
        for side, db, text in [("UP", "source_extra_db", sql), ("DOWN", extra, sql + "_routed")]:
            ids = query(case, side, db, text)
            if ids != "1,3":
                raise AssertionError(f"{side} {db}.{view} matched {ids!r}, expected '1,3'")

    # A wrong scope can silently bind a CTE, alias or LATERAL reference to
    # another real table. Check both ends against the ordered reference rows.
    sql = (case.directory / "data/cte_query.sql").read_text()
    expected = (case.directory / "data/cte_query.result").read_text().strip()
    for side, db, text in [("UP", "source_db", sql.replace("_routed", "")), ("DOWN", target, sql)]:
        actual = query(case, side, db, text)
        if actual != expected:
            raise AssertionError(f"{db} scoped views returned {actual!r}, expected {expected!r}")
    print(f"verified 3 correlated views and 11 scoped view queries in {target}", flush=True)


def check_flashback_database(case, uri):
    feed = "table-route-flashback-database"
    cases = [
        ("source_db", "target_db", "t1", "source_db", "target_db"),
        ("table_only_db", "table_only_db", "t2", "table_only_db", "table_only_db"),
        ("old_db", "old_target_db", "t2", "new_db", "new_target_db"),
    ]

    def cleanup():
        for side, indices in [("UP", (0, 3)), ("DOWN", (1, 4))]:
            for database in sorted({row[i] for row in cases for i in indices}):
                case.sql(f"DROP DATABASE IF EXISTS {database}", side)

    def dropped(database):
        case.call("check_db_not_exists", database, case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"], 120)

    def check_feed():
        status = case.cdc_json("cdc_cli_changefeed", "query", "-s", "-c", feed)
        return status["state"] == "normal" and not status.get("error")

    cleanup()
    case.call("cdc_cli_changefeed", "create", "-c", feed, f"--start-ts={case.timestamp()}",
              "--sink-uri", uri, "--config", case.directory / "conf/flashback_changefeed.toml")
    case.wait_for(30, check_feed, interval=1)
    for old, target, table, new, restored in cases:
        case.sql(f"CREATE DATABASE {old}; CREATE TABLE {old}.{table} (id INT PRIMARY KEY, value VARCHAR(50)); "
                 f"INSERT INTO {old}.{table} VALUES (1,'before')")
        routed = f"{table}_routed"
        read = f"SELECT GROUP_CONCAT(value ORDER BY id) FROM {routed}"
        case.downstream_table(f"{target}.{routed}", 120)
        case.wait_for(90, lambda: query(case, "DOWN", target, read) == "before", interval=1)
        case.sql(f"DROP DATABASE {old}")
        dropped(target)
        case.sql(f"FLASHBACK DATABASE {old}" + (f" TO {new}" if old != new else ""))
        case.downstream_table(f"{restored}.{routed}", 120)
        if restored != target:
            dropped(target)
        case.wait_for(90, lambda: query(case, "DOWN", restored, read) == "before", interval=1)
        case.sql(f"INSERT INTO {new}.{table} VALUES (2,'after')")
        case.wait_for(90, lambda: query(case, "DOWN", restored, read) == "before,after", interval=1)
        print(f"verified FLASHBACK DATABASE {old} to {new} routed into {restored}", flush=True)
    case.wait_for(30, check_feed, interval=1)
    case.call("cdc_cli_changefeed", "remove", "-c", feed)
    cleanup()


def main():
    with Case(__file__) as case:
        sink_uri = ""
        route_name_source_db = "route_name_src"
        route_name_extra_db = "route_name_extra"
        route_name_target_db = "route_name_target"
        route_name_extra_target_db = "route_name_extra_target"
        route_failpoint_block_before_write = (
            "ticdc-rs/dispatcher/BlockOrWaitBeforeWrite"
        )
        route_cdc_addrs = ["127.0.0.1:8300", "127.0.0.1:8301"]

        def verify_table_route_result(*args):
            work_dir = args[0]
            target_db = (args[1] if len(args) >= 2 else "") or "target_db"
            target_extra_db = (args[2] if len(args) >= 3 else "") or "target_extra_db"
            diff_config = (args[3] if len(args) >= 4 else "") or f"{case.directory}/conf/diff_config.toml"
            case.downstream_table(f"{target_db}.finish_mark_routed", "90")
            case.call("check_sync_diff", work_dir, diff_config, "120")
            case.call(
                "check_table_not_exists", "source_db.users", case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"]
            )
            case.call(
                "check_table_not_exists", "source_db.orders", case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"]
            )
            case.call(
                "check_table_not_exists",
                "source_extra_db.external_users",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            case.call(
                "check_table_not_exists",
                "source_extra_db.external_users_from_default",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            case.call(
                "check_table_not_exists",
                "source_extra_db.users_view_from_default",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            case.call(
                "check_table_not_exists",
                "source_extra_db.orders_column_view_from_default",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            case.call(
                "check_table_not_exists",
                "source_extra_db.partitioned_events_like_from_default",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            case.call(
                "check_table_not_exists",
                f"{target_db}.temp_table_routed",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            case.call(
                "check_table_not_exists",
                f"{target_db}.cross_move_source_routed",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            case.call(
                "check_table_not_exists",
                f"{target_db}.multi_rename_a_routed",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            case.call(
                "check_table_not_exists",
                f"{target_db}.multi_rename_b_routed",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            case.call(
                "check_table_not_exists",
                f"{target_db}.to_be_dropped_routed",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )
            case.sql(f"SHOW CREATE VIEW {target_db}.user_order_view_routed", "DOWN")
            case.call("check_contains", "user_order_view_routed")
            case.call("check_contains", "users_routed")
            case.call("check_contains", "orders_routed")
            case.sql(f"SHOW CREATE VIEW {target_extra_db}.users_view_from_default_routed", "DOWN")
            case.call("check_contains", "users_view_from_default_routed")
            case.call("check_contains", target_db)
            case.call("check_contains", "users_routed")
            case.sql(f"SHOW CREATE VIEW {target_extra_db}.orders_column_view_from_default_routed", "DOWN")
            case.call("check_contains", "orders_column_view_from_default_routed")
            case.call("check_contains", f"`{target_db}`.`orders_routed`.`id`")
            case.call("check_contains", f"FROM `{target_db}`.`orders_routed`")
            case.call(
                "check_table_not_exists",
                f"{target_db}.transient_view_routed",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
            )

            verify_views(case, target_db, target_extra_db)

        def drop_table_route_source_databases():
            case.sql("DROP DATABASE source_extra_db")
            case.sql("DROP DATABASE source_db")

        def verify_table_route_drop_database(*args):
            target_db = (args[0] if len(args) >= 1 else "") or "target_db"
            target_extra_db = (args[1] if len(args) >= 2 else "") or "target_extra_db"
            case.call(
                "check_db_not_exists", target_extra_db, case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"], "90"
            )
            case.call("check_db_not_exists", target_db, case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"], "90")

        def get_table_route_dispatcher_count(changefeed_id):

            addr = f"{case.env['CDC_HOST']}:{case.env['CDC_PORT']}"
            return case.pipeline(
                [
                    (
                        (
                            "curl",
                            "-s",
                            "-X",
                            "GET",
                            f"http://{addr}/api/v2/changefeeds/{changefeed_id}/get_dispatcher_count?mode=0&keyspace={case.env['KEYSPACE_NAME']}",
                        ),
                        {},
                    ),
                    (("jq", "-r", ".count"), {}),
                ],
                capture=True,
            )

        def render_table_route_split_config(changefeed_config):

            case.call("cp", f"{case.directory}/conf/changefeed.toml", changefeed_config)
            with Path(changefeed_config).open("a") as stream:
                stream.write(
                    "[scheduler]\nenable-table-across-nodes = true\nregion-threshold = 1\nregion-count-per-span = 10\nforce-split = true\n"
                )

        def verify_table_route_split_effective(changefeed_id):

            table_id = ""
            before_count = ""
            expected_count = ""
            case.call(
                "query_dispatcher_count", f"{case.env['CDC_HOST']}:{case.env['CDC_PORT']}", changefeed_id, "-1", "60"
            )
            before_count = get_table_route_dispatcher_count(changefeed_id)
            if (not before_count) or (before_count == "null"):
                print(f"failed to query dispatcher count before table route split, got: {before_count}", flush=True)
                raise SystemExit(1)
            case.sql("SPLIT TABLE source_db.users BETWEEN (1) AND (100000) REGIONS 20;")
            table_id = case.call("get_table_id", "source_db", "users", capture=True)
            case.call("split_table_with_retry", table_id, changefeed_id, "20")
            expected_count = int(before_count) + 1
            case.call(
                "query_dispatcher_count",
                f"{case.env['CDC_HOST']}:{case.env['CDC_PORT']}",
                changefeed_id,
                expected_count,
                "60",
                "ge",
            )

        def check_storage_files_use_target_names(storage_dir):

            case.retry(60, "test", "-d", f"{storage_dir}/target_db/users_routed/meta")
            case.retry(60, "test", "-d", f"{storage_dir}/target_extra_db/external_users_routed/meta")
            if (Path(f"{storage_dir}/source_db").exists()) or (Path(f"{storage_dir}/source_extra_db").exists()):
                print("storage table route wrote source table directories:", flush=True)
                case.pipeline([(("find", storage_dir, "-maxdepth", "2", "-type", "d"), {}), (("sort",), {})])
                raise SystemExit(1)

        def render_name_change_route_config(changefeed_config):

            Path(changefeed_config).write_text(
                f"[filter]\nrules = ['{route_name_source_db}.*', '{route_name_extra_db}.*']\n\n[sink]\n[[sink.dispatchers]]\nmatcher = ['{route_name_source_db}.*']\ntarget-schema = '{route_name_target_db}'\ntarget-table = '{{table}}_routed'\n\n[[sink.dispatchers]]\nmatcher = ['{route_name_extra_db}.*']\ntarget-schema = '{route_name_extra_target_db}'\ntarget-table = '{{table}}_routed'\n"
            )

        def cleanup_name_change_route_databases():
            case.sql(f"DROP DATABASE IF EXISTS {route_name_source_db};")
            case.sql(f"DROP DATABASE IF EXISTS {route_name_extra_db};")
            case.sql(f"DROP DATABASE IF EXISTS {route_name_target_db};", "DOWN")
            case.sql(f"DROP DATABASE IF EXISTS {route_name_extra_target_db};", "DOWN")

        def ensure_downstream_contains(*args):
            sql = args[0]
            expected = args[1]
            retry = (args[2] if len(args) >= 3 else "") or "60"
            case.wait_for(
                int(retry),
                lambda: (
                    case.call("run_sql", sql, case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"], check=False) == 0
                )
                and (case.call("check_contains", expected, check=False) == 0),
            )

        def verify_name_change_route_result():
            case.downstream_table(f"{route_name_target_db}.finish_name_change_routed", "120")
            case.downstream_table(f"{route_name_target_db}.batch_05_routed", "120")
            case.downstream_table(f"{route_name_target_db}.alt_renamed_routed", "120")
            case.call(
                "check_table_not_exists",
                f"{route_name_target_db}.alt_rename_routed",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
                "120",
            )
            case.downstream_table(f"{route_name_target_db}.multi_a_new_routed", "120")
            case.downstream_table(f"{route_name_target_db}.multi_b_new_routed", "120")
            case.call(
                "check_table_not_exists",
                f"{route_name_target_db}.multi_a_routed",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
                "120",
            )
            case.call(
                "check_table_not_exists",
                f"{route_name_target_db}.multi_b_routed",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
                "120",
            )
            case.downstream_table(f"{route_name_extra_target_db}.cross_moved_routed", "120")
            case.call(
                "check_table_not_exists",
                f"{route_name_target_db}.cross_move_routed",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
                "120",
            )
            case.downstream_table(f"{route_name_target_db}.swap_a_routed", "120")
            case.downstream_table(f"{route_name_target_db}.swap_b_routed", "120")
            case.call(
                "check_table_not_exists",
                f"{route_name_target_db}.drop_1_routed",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
                "120",
            )
            case.call(
                "check_table_not_exists",
                f"{route_name_target_db}.drop_2_routed",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
                "120",
            )
            case.downstream_table(f"{route_name_target_db}.recreate_old_routed", "120")
            case.downstream_table(f"{route_name_extra_target_db}.extra_seed_new_routed", "120")
            case.call(
                "check_table_not_exists",
                f"{route_name_extra_target_db}.extra_seed_routed",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
                "120",
            )
            ensure_downstream_contains(
                f"SELECT note FROM {route_name_target_db}.alt_renamed_routed WHERE id = 2;", "after alter rename"
            )
            ensure_downstream_contains(
                f"SELECT note FROM {route_name_target_db}.multi_a_new_routed WHERE id = 2;", "multi_a_after"
            )
            ensure_downstream_contains(
                f"SELECT note FROM {route_name_target_db}.recreate_old_routed WHERE id = 2;", "recreated"
            )
            ensure_downstream_contains(
                f"SELECT note FROM {route_name_target_db}.swap_a_routed WHERE id = 2;", "swap_b_original"
            )
            ensure_downstream_contains(
                f"SELECT note FROM {route_name_target_db}.swap_b_routed WHERE id = 1;", "swap_a_original"
            )
            ensure_downstream_contains(
                f"SELECT note FROM {route_name_extra_target_db}.cross_moved_routed WHERE id = 2;", "cross_move_after"
            )

        def run_pause_resume_name_change_case():
            changefeed_id = "table-route-pause-resume-name-change"
            changefeed_config = f"{case.work}/{changefeed_id}.toml"
            start_ts = ""
            print(f"[{time.strftime('%c')}] <<<<<< run table route pause/resume name-change case >>>>>>", flush=True)
            cleanup_name_change_route_databases()
            render_name_change_route_config(changefeed_config)
            start_ts = case.timestamp()
            case.call(
                "cdc_cli_changefeed",
                "create",
                "-c",
                changefeed_id,
                f"--start-ts={start_ts}",
                f"--sink-uri={sink_uri}",
                f"--config={changefeed_config}",
            )
            case.retry(
                20,
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                changefeed_id,
                "normal",
                "null",
                "",
            )
            case.call("cdc_cli_changefeed", "pause", "-c", changefeed_id)
            case.retry(
                20,
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                changefeed_id,
                "stopped",
                "null",
                "",
            )
            case.sql_file("data/name_change_prepare.sql")
            case.call("cdc_cli_changefeed", "resume", "-c", changefeed_id)
            case.retry(
                20,
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                changefeed_id,
                "normal",
                "null",
                "",
            )
            case.downstream_table(f"{route_name_target_db}.batch_05_routed", "120")
            case.sql_file("data/name_change_ddls.sql")
            verify_name_change_route_result()
            case.call("cdc_cli_changefeed", "remove", "-c", changefeed_id)
            cleanup_name_change_route_databases()

        def get_table_route_maintainer_addr(api_addr, changefeed_id):

            return case.pipeline(
                [
                    (
                        (
                            "curl",
                            "-s",
                            f"http://{api_addr}/api/v2/changefeeds/{changefeed_id}?keyspace={case.env['KEYSPACE_NAME']}",
                        ),
                        {},
                    ),
                    (("jq", "-r", ".maintainer_addr"), {}),
                ],
                capture=True,
            )

        def wait_for_table_route_maintainer_move(api_addr, changefeed_id, old_addr):

            for i in range(0, 30):
                new_addr = ""
                new_addr = get_table_route_maintainer_addr(api_addr, changefeed_id)
                if ((bool(new_addr)) and (new_addr != "null")) and (new_addr != old_addr):
                    return str(new_addr)
                    return 0
                time.sleep(2)
            case.pipeline([(("echo", f"maintainer did not move from {old_addr}"), {"output": ("/dev/stderr", "wb")})])
            return 1

        def pick_table_route_addr_excluding(excluded_addr):

            addr = ""
            for addr in (*route_cdc_addrs,):
                if addr != excluded_addr:
                    return str(addr)
                    return 0
            return 1

        def enable_route_write_failpoint_on_all_addrs():
            addr = ""
            for addr in (*route_cdc_addrs,):
                case.call(
                    "enable_failpoint", "--addr", addr, "--name", route_failpoint_block_before_write, "--expr", "pause"
                )

        def disable_route_write_failpoint_on_all_addrs_best_effort():
            addr = ""
            for addr in (*route_cdc_addrs,):
                case.call(
                    "disable_failpoint", "--addr", addr, "--name", route_failpoint_block_before_write, check=False
                )

        def run_route_admission_failover_case():
            changefeed_id = "table-route-admission-failover"
            changefeed_config = f"{case.work}/{changefeed_id}.toml"
            maintainer_addr = ""
            maintainer_host = ""
            maintainer_port = ""
            maintainer_pid = ""
            live_api_addr = ""
            new_maintainer_addr = ""
            start_ts = ""
            print(
                f"[{time.strftime('%c')}] <<<<<< run table route admission maintainer failover case >>>>>>", flush=True
            )
            cleanup_name_change_route_databases()
            render_name_change_route_config(changefeed_config)
            case.call("cleanup_process", case.binary)
            case.env["TICDC_RS_FAILPOINTS"] = (
                "ticdc-rs/scheduler/StopBalanceScheduler=return(true)"
            )
            case.server(
                "--cluster-id", case.env["KEYSPACE_NAME"], "--logsuffix", "route-failover-0", "--addr", "127.0.0.1:8300"
            )
            case.server(
                "--cluster-id", case.env["KEYSPACE_NAME"], "--logsuffix", "route-failover-1", "--addr", "127.0.0.1:8301"
            )
            case.env["TICDC_RS_FAILPOINTS"] = ""
            start_ts = case.timestamp()
            case.call(
                "cdc_cli_changefeed",
                "create",
                "-c",
                changefeed_id,
                f"--start-ts={start_ts}",
                f"--sink-uri={sink_uri}",
                f"--config={changefeed_config}",
            )
            case.retry(
                20,
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                changefeed_id,
                "normal",
                "null",
                "",
            )
            case.sql_file("data/name_change_prepare.sql")
            case.downstream_table(f"{route_name_target_db}.failover_old_routed", "120")
            maintainer_addr = get_table_route_maintainer_addr("127.0.0.1:8300", changefeed_id)
            if (not maintainer_addr) or (maintainer_addr == "null"):
                case.pipeline(
                    [
                        (
                            ("echo", f"failed to get maintainer address for {changefeed_id}"),
                            {"output": ("/dev/stderr", "wb")},
                        )
                    ]
                )
                raise SystemExit(1)
            live_api_addr = pick_table_route_addr_excluding(maintainer_addr)
            enable_route_write_failpoint_on_all_addrs()
            case.sql(f"RENAME TABLE {route_name_source_db}.failover_old TO {route_name_source_db}.failover_new;")
            # Keep this aligned with existing DDL failover tests: wait until the DDL has reached the blocked write point.
            time.sleep(20)
            maintainer_host = str(maintainer_addr).rpartition(":")[0]
            maintainer_port = str(maintainer_addr).partition(":")[2]
            maintainer_pid = case.call("get_cdc_pid", maintainer_host, maintainer_port, capture=True)
            case.call("kill_cdc_pid", maintainer_pid)
            new_maintainer_addr = wait_for_table_route_maintainer_move(live_api_addr, changefeed_id, maintainer_addr)
            print(f"maintainer moved from {maintainer_addr} to {new_maintainer_addr}", flush=True)
            disable_route_write_failpoint_on_all_addrs_best_effort()
            case.server(
                "--cluster-id",
                case.env["KEYSPACE_NAME"],
                "--logsuffix",
                "route-failover-restart",
                "--addr",
                maintainer_addr,
            )
            case.downstream_table(f"{route_name_target_db}.failover_new_routed", "180")
            case.call(
                "check_table_not_exists",
                f"{route_name_target_db}.failover_old_routed",
                case.env["DOWN_TIDB_HOST"],
                case.env["DOWN_TIDB_PORT"],
                "180",
            )
            case.sql(f"INSERT INTO {route_name_source_db}.failover_new VALUES (2, 'after failover');")
            ensure_downstream_contains(
                f"SELECT note FROM {route_name_target_db}.failover_new_routed WHERE id = 2;", "after failover", "90"
            )
            case.retry(
                20,
                "check_changefeed_state",
                f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}",
                changefeed_id,
                "normal",
                "null",
                "",
            )
            case.call("cdc_cli_changefeed", "remove", "-c", changefeed_id)
            case.call("cleanup_process", case.binary)
            cleanup_name_change_route_databases()

        def run_mysql():
            nonlocal sink_uri
            case.reset_workdir()
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.server("--cluster-id", case.env["KEYSPACE_NAME"])
            sink_uri = f"mysql://normal:123456@{case.env['DOWN_TIDB_HOST']}:{case.env['DOWN_TIDB_PORT']}/"
            normal_changefeed_id = "table-route-mysql"
            case.call(
                "cdc_cli_changefeed",
                "create",
                "-c",
                normal_changefeed_id,
                f"--sink-uri={sink_uri}",
                f"--config={str(case.directory) + '/conf/changefeed.toml'}",
            )
            case.sql_file("data/test.sql")
            verify_table_route_result(case.work)
            case.sql_file("data/exchange_partition.sql")
            case.compare("conf/diff_config.toml", "120")
            print("verified routed partition exchange and subsequent writes", flush=True)
            drop_table_route_source_databases()
            verify_table_route_drop_database()
            case.call("cdc_cli_changefeed", "remove", "-c", normal_changefeed_id)
            split_changefeed_id = "table-route-split"
            split_changefeed_config = f"{case.work}/table_route_split_changefeed.toml"
            render_table_route_split_config(split_changefeed_config)
            case.call(
                "cdc_cli_changefeed",
                "create",
                "-c",
                split_changefeed_id,
                f"--sink-uri={sink_uri}",
                f"--config={split_changefeed_config}",
            )
            case.sql_file("data/test.sql")
            verify_table_route_result(case.work)
            verify_table_route_split_effective(split_changefeed_id)
            case.sql("INSERT INTO source_db.users VALUES (6, 'Split', 'split@example.com');")
            case.compare("conf/diff_config.toml", "120")
            drop_table_route_source_databases()
            verify_table_route_drop_database()
            case.call("cdc_cli_changefeed", "remove", "-c", split_changefeed_id)
            run_pause_resume_name_change_case()
            check_flashback_database(case, sink_uri)
            run_route_admission_failover_case()
            case.call("cleanup_process", case.binary)
            case.call("check_logs", case.work)

        def run_storage_case(protocol):

            work_dir = f"{case.work}/{protocol}"
            storage_dir = f"{work_dir}/storage_test"
            sink_uri = f"file://{storage_dir}?flush-interval=5s&protocol={protocol}"
            if protocol == "canal-json":
                sink_uri = f"{sink_uri}&enable-tidb-extension=true"
            if case.call("rm", "-rf", work_dir, check=False) == 0:
                case.call("mkdir", "-p", work_dir)
            # Each protocol runs in its own cluster and needs its own diff output.
            changefeed_config = f"{work_dir}/changefeed.toml"
            diff_config = f"{work_dir}/diff_config.toml"
            render_table_route_configs(work_dir, "target_db", "target_extra_db", changefeed_config, diff_config)
            case.call("start_tidb_cluster", "--workdir", work_dir)
            case.call(
                "run_cdc_server",
                "--workdir",
                work_dir,
                "--binary",
                case.binary,
                "--cluster-id",
                case.env["KEYSPACE_NAME"],
            )
            case.call(
                "cdc_cli_changefeed",
                "create",
                f"--sink-uri={sink_uri}",
                f"--config={changefeed_config}",
            )
            case.sql_file("data/test.sql")
            case.call("run_storage_consumer", work_dir, sink_uri, changefeed_config, protocol)
            verify_table_route_result(work_dir, "target_db", "target_extra_db", diff_config)
            check_storage_files_use_target_names(storage_dir)
            drop_table_route_source_databases()
            verify_table_route_drop_database()
            case.call("stop_test", work_dir)
            case.call("check_logs", case.work)

        def run_storage():
            run_storage_case("canal-json")
            run_storage_case("csv")

        def render_table_route_configs(work_dir, target_db, target_extra_db, changefeed_config, diff_config):

            case.pipeline(
                [
                    (
                        (
                            "sed",
                            "-e",
                            f"s/target_extra_db/{target_extra_db}/g",
                            "-e",
                            f"s/target_db/{target_db}/g",
                            f"{case.directory}/conf/changefeed.toml",
                        ),
                        {"output": (changefeed_config, "wb")},
                    )
                ]
            )
            case.pipeline(
                [
                    (
                        (
                            "sed",
                            "-e",
                            f"s/target_extra_db/{target_extra_db}/g",
                            "-e",
                            f"s/target_db/{target_db}/g",
                            "-e",
                            f"s|/tmp/tidb_cdc_test/table_route/sync_diff/output|{work_dir}/sync_diff/output|g",
                            f"{case.directory}/conf/diff_config.toml",
                        ),
                        {"output": (diff_config, "wb")},
                    )
                ]
            )

        def kafka_sink_uri(topic_name, protocol, extra_params):

            sink_uri = f"kafka://127.0.0.1:9092/{topic_name}?protocol={protocol}&partition-num=1&kafka-version={case.env['KAFKA_VERSION']}&max-message-bytes=10485760"
            if extra_params != "":
                sink_uri = f"{sink_uri}&{extra_params}"
            return str(sink_uri)

        def run_table_route_kafka_consumer(*args):
            work_dir = args[0]
            sink_uri = args[1]
            changefeed_config = args[2]
            schema_registry_uri = args[3]
            log_suffix = args[4]
            protocol_case = args[5]
            downstream_uri = f"mysql://root@{case.env['DOWN_TIDB_HOST']}:{case.env['DOWN_TIDB_PORT']}/?safe-mode=true&batch-dml-enable=false&enable-ddl-ts=false"
            args = [
                "--log-file",
                f"{work_dir}/cdc_kafka_consumer{log_suffix}.log",
                "--log-level",
                "debug",
                "--upstream-uri",
                sink_uri,
                "--downstream-uri",
                downstream_uri,
                "--config",
                changefeed_config,
            ]
            if schema_registry_uri != "":
                args += ["--schema-registry-uri", schema_registry_uri]
            if protocol_case == "simple_*":
                args += ["--upstream-tidb-dsn", f"root@tcp({case.env['UP_TIDB_HOST']}:{case.env['UP_TIDB_PORT']})/?"]
            case.spawn(
                ("cdc_kafka_consumer", *args),
                {"output": (f"{work_dir}/cdc_kafka_consumer_stdout{log_suffix}.log", "ab"), "stderr": -2},
            )

        def run_kafka():
            schema_registry_uri = "http://127.0.0.1:8088"
            cases = [
                "canal_json|canal-json||enable-tidb-extension=true",
                "open_protocol|open-protocol||",
                "simple_json|simple||",
                "simple_avro|simple||encoding-format=avro",
                f"avro|avro|{schema_registry_uri}|enable-tidb-extension=true&avro-enable-watermark=true&avro-decimal-handling-mode=string&avro-bigint-unsigned-handling-mode=string",
                "debezium|debezium||enable-tidb-extension=true",
            ]
            case.reset_workdir()
            registry(case)
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.server("--cluster-id", case.env["KEYSPACE_NAME"])
            case_entry = ""
            for case_entry in (*cases,):
                protocol_case = ""
                protocol = ""
                schema_registry = ""
                extra_params = ""
                protocol_case, protocol, schema_registry, extra_params = str(case_entry).split("|", 3)
                work_dir = f"{case.work}/{protocol_case}"
                target_db = f"target_{protocol_case}_db"
                target_extra_db = f"target_{protocol_case}_extra_db"
                changefeed_config = f"{work_dir}/changefeed.toml"
                diff_config = f"{work_dir}/diff_config.toml"
                topic_case = str(protocol_case).replace("_", "-")
                topic_name = f"ticdc-table-route-{topic_case}-{random.randrange(32768)}"
                sink_uri = ""
                sink_uri = kafka_sink_uri(topic_name, protocol, extra_params)
                case.call("mkdir", "-p", work_dir)
                render_table_route_configs(work_dir, target_db, target_extra_db, changefeed_config, diff_config)
                if schema_registry != "":
                    case.call(
                        "cdc_cli_changefeed",
                        "create",
                        "-c",
                        f"table-route-{topic_case}",
                        f"--sink-uri={sink_uri}",
                        f"--config={changefeed_config}",
                        f"--schema-registry={schema_registry}",
                    )
                else:
                    case.call(
                        "cdc_cli_changefeed",
                        "create",
                        "-c",
                        f"table-route-{topic_case}",
                        f"--sink-uri={sink_uri}",
                        f"--config={changefeed_config}",
                    )
                run_table_route_kafka_consumer(
                    work_dir, sink_uri, changefeed_config, schema_registry, f"_{protocol_case}", protocol_case
                )
            case.sql_file("data/test.sql")
            for case_entry in (*cases,):
                protocol_case = ""
                protocol = ""
                schema_registry = ""
                extra_params = ""
                protocol_case, protocol, schema_registry, extra_params = str(case_entry).split("|", 3)
                work_dir = f"{case.work}/{protocol_case}"
                # Six feeds replay the DDL concurrently. Check progress after
                # the rename and partition DDL before waiting for the final marker.
                case.downstream_table(f"target_{protocol_case}_db.multi_rename_a_new_routed", "90")
                case.downstream_table(f"target_{protocol_case}_db.truncate_test_routed", "180")
                verify_table_route_result(
                    work_dir,
                    f"target_{protocol_case}_db",
                    f"target_{protocol_case}_extra_db",
                    f"{work_dir}/diff_config.toml",
                )
            drop_table_route_source_databases()
            for case_entry in (*cases,):
                protocol_case = ""
                protocol = ""
                schema_registry = ""
                extra_params = ""
                protocol_case, protocol, schema_registry, extra_params = str(case_entry).split("|", 3)
                verify_table_route_drop_database(f"target_{protocol_case}_db", f"target_{protocol_case}_extra_db")
            case.call("cleanup_process", case.binary)
            case.call("check_logs", case.work)

        def run():
            match str(case.sink):
                case "mysql":
                    run_mysql()
                case "kafka":
                    run_kafka()
                case "storage":
                    run_storage()
                case _:
                    return

        run()
        case.success()


if __name__ == "__main__":
    main()
