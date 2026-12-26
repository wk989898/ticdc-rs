"""An UPDATE in safe mode must recreate a missing row, including with DELETE filters."""

from itertools import product

from harness import Case


def run_case(case, filter_type, batch):
    feed = f"safe-mode-{filter_type}-{batch}"
    for side in ("UP", "DOWN"):
        case.sql_file("data/create_table.sql", side)
    case.sql_file("data/insert.sql")
    # Keep the original mixed INSERT/UPDATE case and also update four missing rows.
    pair = "INSERT INTO safe_mode.t VALUES (3, 'third'), (4, 'fourth')"
    if batch != "default":
        case.sql(pair)

    config = case.work / f"{feed}.toml"
    settings = '[filter]\nrules = ["safe_mode.t"]\n'
    if filter_type != "none":
        predicate = ('ignore-event = ["delete"]' if filter_type == "event"
                     else 'ignore-delete-value-expr = "id > 0"')
        settings += f'[[filter.event-filters]]\nmatcher = ["safe_mode.t"]\n{predicate}\n'
    config.write_text(settings)
    sink = f"mysql://normal:123456@{case.env['DOWN_TIDB_HOST']}:{case.env['DOWN_TIDB_PORT']}/?safe-mode=true"
    if batch != "default":
        sink += f"&batch-dml-enable={batch}"
    case.call("cdc_cli_changefeed", "create", "-c", feed, f"--config={config}", f"--sink-uri={sink}")
    state = ("check_changefeed_state", case.env["PD"], feed, "normal", "null", "")
    case.retry(20, *state)

    def rows():
        return case.call("mysql", "-uroot", "-NB", "-h", case.env["DOWN_TIDB_HOST"],
                         "-P", case.env["DOWN_TIDB_PORT"], "-e",
                         "SELECT GROUP_CONCAT(CONCAT(id, ':', a) ORDER BY id) FROM safe_mode.t", capture=True)

    if rows() != "NULL":
        raise AssertionError(f"{feed} must start with an empty downstream table")
    if batch == "default":
        case.sql(pair)
    case.sql_file("data/update.sql")
    if filter_type == "none":
        for key in (3, 4):
            case.sql(f"UPDATE safe_mode.t SET a = 'multi' WHERE id = {key}")
    else:
        case.sql("BEGIN; UPDATE safe_mode.t SET a = 'multi' WHERE id IN (3, 4); COMMIT")
    case.wait_for(60, lambda: rows() == "1:hello2,2:world2,3:multi,4:multi", interval=1)
    case.compare("conf/diff_config.toml")
    case.call(*state)
    case.call("cdc_cli_changefeed", "remove", "-c", feed)
    print(f"{feed} restored downstream rows", flush=True)


with Case(__file__) as case:
    if case.sink != "mysql":
        case.skip("requires a MySQL sink")
    case.call("start_tidb_cluster", "--workdir", case.work)
    case.server()
    run_case(case, "none", "default")
    for delete_filter, batch_dml in product(("none", "event", "expr"), ("false", "true")):
        run_case(case, delete_filter, batch_dml)
    case.finish()
