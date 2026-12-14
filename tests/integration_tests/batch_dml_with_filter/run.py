from itertools import product

from harness import Case


DB = "batch_dml_with_filter"
SCHEMA = "(id BIGINT PRIMARY KEY, biz_key VARCHAR(64) NOT NULL, biz_status TINYINT NOT NULL, " \
         "payload VARCHAR(64), UNIQUE KEY uk_biz (biz_key, biz_status))"


def run_case(case, safe_mode, scenario, filter_type):
    table = f"{scenario}_{safe_mode}_{filter_type}"
    control_table = f"{table}_control"
    feed = "batch-filter-" + table.replace("_", "-")
    config = case.work / f"{table}.toml"
    predicate = ('ignore-event = ["delete"]' if filter_type == "event"
                 else 'ignore-delete-value-expr = "id > 0"')
    config.write_text(f'[filter]\nrules = ["{DB}.{table}", "{DB}.{control_table}"]\n\n'
                      f'[[filter.event-filters]]\nmatcher = ["{DB}.{table}"]\n{predicate}\n')
    for side in ("UP", "DOWN"):
        case.sql(f"CREATE TABLE {DB}.{table} {SCHEMA}; CREATE TABLE {DB}.{control_table} {SCHEMA}", side)
    sink = (f"mysql://root@{case.env['DOWN_TIDB_HOST']}:{case.env['DOWN_TIDB_PORT']}/"
            f"?batch-dml-enable=true&safe-mode={safe_mode}&worker-count=1")
    case.call("cdc_cli_changefeed", "create", "-c", feed, f"--config={config}", f"--sink-uri={sink}")

    def rows_are(name, expected):
        query = (f"SELECT GROUP_CONCAT(CONCAT_WS(':', id, biz_key, biz_status, payload) "
                 f"ORDER BY id SEPARATOR ',') FROM {DB}.{name}")
        case.wait_for(60, lambda: case.call("mysql", "-uroot", "-NB",
                      "-h", case.env['DOWN_TIDB_HOST'], "-P", case.env['DOWN_TIDB_PORT'],
                      "-e", query, capture=True) == expected, interval=1)

    case.sql(f"INSERT INTO {DB}.{table} VALUES (99, 'retained', 0, 'kept')")
    rows_are(table, "99:retained:0:kept")
    if scenario == "update_insert":
        case.sql(f"INSERT INTO {DB}.{table} VALUES (1, 'business', 1, 'before')")
        rows_are(table, "1:business:1:before,99:retained:0:kept")
    case.sql(f"INSERT INTO {DB}.{control_table} VALUES (1, 'control', 0, 'before'), (99, 'retained', 0, 'kept')")
    rows_are(control_table, "1:control:0:before,99:retained:0:kept")

    log = case.work / "cdc.log"
    log_offset = log.stat().st_size
    workload = case.work / f"{table}.sql"
    with workload.open("w") as sql:
        print("SET autocommit = 1;", file=sql)
        for i in range(200):
            print(f"UPDATE {DB}.{control_table} SET payload = 'round{i}' WHERE id = 1;", file=sql)
            if scenario == "update_insert":
                print(f"UPDATE {DB}.{table} SET payload = 'updated' WHERE id = 1;", file=sql)
                print(f"DELETE FROM {DB}.{table} WHERE id = 1;", file=sql)
                print(f"INSERT INTO {DB}.{table} VALUES (1, 'business', 1, 'round');", file=sql)
            else:
                print(f"INSERT INTO {DB}.{table} VALUES (1, 'business', 1, 'first');", file=sql)
                print(f"DELETE FROM {DB}.{table} WHERE id = 1;", file=sql)
        if scenario == "update_insert":
            print(f"DELETE FROM {DB}.{table} WHERE id = 1;", file=sql)
        print(f"INSERT INTO {DB}.{table} VALUES (1, 'business', 1, 'last'), (2, 'other', 0, 'other');", file=sql)
    case.sql_file(workload)
    rows_are(table, "1:business:1:last,2:other:0:other,99:retained:0:kept")
    if safe_mode == "false":
        with log.open("rb") as stream:
            stream.seek(log_offset)
            assert b"meet duplicate entry error, retry the dmls in safemode" in stream.read().lower(), feed

    case.sql(f"DELETE FROM {DB}.{table} WHERE id = 99; UPDATE {DB}.{table} SET payload = 'continued' WHERE id = 2")
    rows_are(table, "1:business:1:last,2:other:0:continued,99:retained:0:kept")
    case.sql(f"INSERT INTO {DB}.{table} VALUES (3, 'reused', 0, 'old')")
    rows_are(table, "1:business:1:last,2:other:0:continued,3:reused:0:old,99:retained:0:kept")
    case.sql(f"DELETE FROM {DB}.{table} WHERE id = 3; INSERT INTO {DB}.{table} VALUES (4, 'reused', 0, 'new')")
    rows_are(table, "1:business:1:last,2:other:0:continued,4:reused:0:new,99:retained:0:kept")
    case.sql(f"DELETE FROM {DB}.{control_table} WHERE id = 99; "
             f"UPDATE {DB}.{control_table} SET payload = 'continued' WHERE id = 1")
    rows_are(control_table, "1:control:0:continued")
    pd = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
    case.call("check_changefeed_state", pd, feed, "normal", "null", "")
    case.call("cdc_cli_changefeed", "remove", "-c", feed)


def main():
    with Case(__file__) as case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.server()
        for side in ("UP", "DOWN"):
            case.sql(f"CREATE DATABASE {DB}", side)
        for arguments in product(("false", "true"), ("update_insert", "insert_insert"), ("event", "expr")):
            run_case(case, *arguments)
        case.finish()


if __name__ == "__main__":
    main()
