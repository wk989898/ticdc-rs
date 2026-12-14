from harness import Case


def route_config(case, phase):
    source_a = f"route_conflict_{phase}_a"
    source_b = f"route_conflict_{phase}_b"
    target = f"target_route_conflict_{phase}"
    feed = f"route-conflict-{phase.replace('_', '-')}"
    config = case.work / f"{feed}.toml"
    text = f"[filter]\nrules = ['{source_a}.*', '{source_b}.*']\n\n[sink]\n"
    for source in (source_a, source_b):
        text += (f"[[sink.dispatchers]]\nmatcher = ['{source}.*']\ntarget-schema = '{target}'\n"
                 "target-table = '{table}_routed'\n\n")
    config.write_text(text)
    return source_a, source_b, target, feed, config


def check_conflict(case, phase, sink_uri, pd):
    source_a, source_b, target, feed, config = route_config(case, phase)
    command = ("cdc_cli_changefeed", "create", "-c", feed, f"--sink-uri={sink_uri}", f"--config={config}")
    start = case.timestamp() if phase != "static" else None
    case.sql(f"CREATE DATABASE {source_a}; CREATE TABLE {source_a}.t (id INT PRIMARY KEY)")
    if phase == "static":
        case.sql(f"CREATE DATABASE {source_b}; CREATE TABLE {source_b}.t (id INT PRIMARY KEY)")
        result = case.result(*command)
        print(result.stdout, flush=True)
        if result.returncode == 0 or not any(message in result.stdout for message in
                                               ("ErrTableRouteConflict", "table route conflict")):
            raise AssertionError(f"expected a table route conflict when creating {feed}")
        return

    if phase == "multi_rename":
        case.sql(f"CREATE DATABASE {source_b}; CREATE TABLE {source_b}.tmp (id INT PRIMARY KEY);"
                 f"CREATE TABLE {source_b}.other_tmp (id INT PRIMARY KEY)")
    case.call(*command, f"--start-ts={start}")
    case.downstream_table(f"{target}.t_routed", 60)
    if phase == "multi_rename":
        for table in ("tmp", "other_tmp"):
            case.downstream_table(f"{target}.{table}_routed", 60)
        case.sql(f"RENAME TABLE {source_b}.tmp TO {source_b}.t, "
                 f"{source_b}.other_tmp TO {source_b}.other_new")
    else:
        case.sql(f"CREATE DATABASE {source_b}; CREATE TABLE {source_b}.t (id INT PRIMARY KEY)")
    case.retry(20, "check_changefeed_state", pd, feed, "failed", "ErrTableRouteConflict", "")
    case.call("cdc_cli_changefeed", "remove", "-c", feed, check=False)


def main():
    with Case(__file__) as case:
        if case.sink != "mysql":
            case.skip("requires the SQL sink")
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.server("--cluster-id", case.env["KEYSPACE_NAME"])
        uri = f"mysql://normal:123456@{case.env['DOWN_TIDB_HOST']}:{case.env['DOWN_TIDB_PORT']}/"
        pd = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
        for phase in ("static", "create", "multi_rename"):
            check_conflict(case, phase, uri, pd)
        case.finish()


if __name__ == "__main__":
    main()
