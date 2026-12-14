from harness import Case


DB = "mysql_conflict_keys"
TABLES = ("accent", "pad_space", "prefix", "virtual_generated", "stored_generated")
FEED = "mysql-conflict-keys"
HANG_WRITES = "ticdc-rs/sql/MySQLSinkHangLongTime=return(true)"


def generate_workload(case):
    initial = [f"USE {DB};"]
    replay = [f"USE {DB};", "SET autocommit = 1;"]
    for i in range(1, 129):
        values = (
            (f"'{i}e'", f"'{i}é'"),
            (f"'{i}key'", f"'{i}key '"),
            (f"'{i:04d}-a'", f"'{i:04d}-b'"),
            (f"REPEAT('a', {i})", f"REPEAT('b', {i})"),
            (f"REPEAT('a', {i})", f"REPEAT('b', {i})"),
        )
        first, middle, last = 3 * i - 2, 3 * i - 1, 3 * i
        for table, (old, new) in zip(TABLES, values, strict=True):
            initial.append(f"INSERT INTO {table} (id,u) VALUES ({first}, {old});")
            replay.extend((f"DELETE FROM {table} WHERE id = {first};",
                           f"INSERT INTO {table} (id,u) VALUES ({middle}, {new});",
                           f"DELETE FROM {table} WHERE id = {middle};",
                           f"INSERT INTO {table} (id,u) VALUES ({last}, {old});"))
    for name, statements in (("initial.sql", initial), ("replay.sql", replay)):
        (case.work / name).write_text("\n".join(statements) + "\n")


def check_rows(case, side, remainder):
    for table in TABLES:
        query = f"SELECT COUNT(*) = 128 AND SUM(MOD(id, 3) = {remainder}) = 128 FROM {DB}.{table}"
        actual = case.call("mysql", "-uroot", "-NB", "-h", case.env[f"{side}_TIDB_HOST"],
                           "-P", case.env[f"{side}_TIDB_PORT"], "-e", query, capture=True)
        assert actual == "1", (side, table, actual)


def run_case(case, *, redo):
    case.server()
    sink = ("mysql://normal:123456@127.0.0.1:3306/"
            "?safe-mode=true&worker-count=4&max-txn-row=1&batch-dml-enable=false")
    options = [f"--config={case.directory / 'conf/changefeed.toml'}"] if redo else []
    case.call("cdc_cli_changefeed", "create", "-c", FEED, f"--sink-uri={sink}", *options)
    case.sql_file("data/test.sql")
    case.sql_file(case.work / "initial.sql")
    for table in TABLES:
        case.downstream_table(f"{DB}.{table}")
    case.compare("conf/diff_config.toml")
    case.call("cdc_cli_changefeed", "pause", "-c", FEED)
    if redo:
        case.call("cleanup_process", case.binary)
        case.env["TICDC_RS_FAILPOINTS"] = HANG_WRITES
        case.server()
    case.sql_file(case.work / "replay.sql")
    check_rows(case, "UP", 0)
    finish_ts = int(case.timestamp())
    case.call("cdc_cli_changefeed", "resume", "-c", FEED)
    if redo:
        storage = (case.work / "redo").as_uri()
        case.retry(30, "check_redo_resolved_ts", FEED, finish_ts, storage, case.work / "redo_meta")
        case.call("cleanup_process", case.binary)
        case.env.pop("TICDC_RS_FAILPOINTS", None)
        check_rows(case, "DOWN", 1)
        case.call(case.binary, "redo", "apply", f"--tmp-dir={case.work / 'redo_apply'}",
                  f"--storage={storage}", f"--sink-uri={sink}")
        case.compare("conf/diff_config.toml", 1)
    else:
        def reached():
            state = case.cdc_json("cdc_cli_changefeed", "query", "-c", FEED)
            return int(state.get("checkpoint_tso") or 0) >= finish_ts

        case.wait_for(60, reached, interval=1)
        case.compare("conf/diff_config.toml")
        case.call("cdc_cli_changefeed", "remove", "-c", FEED)
        case.call("cleanup_process", case.binary)


def main():
    with Case(__file__) as case:
        case.call("start_tidb_cluster", "--workdir", case.work,
                  "--tidb-config", case.directory / "conf/tidb_config.toml")
        generate_workload(case)
        run_case(case, redo=False)
        for side in ("UP", "DOWN"):
            case.sql(f"DROP DATABASE {DB}", side)
        run_case(case, redo=True)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
