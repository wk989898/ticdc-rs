"""Default same-cluster rejection and explicitly isolated SQL routes."""

from harness import Case


def check_isolated_routes(case, uri):
    def query(sql):
        return case.call("mysql", "-uroot", "-NB", "-h", case.env["UP_TIDB_HOST"],
                         "-P", case.env["UP_TIDB_PORT"], "-e", sql, capture=True)

    def expect(sql, value):
        case.wait_for(90, lambda: query(sql) == value, interval=1)

    def state(feed, expected):
        def reached():
            status = case.cdc_json("cdc_cli_changefeed", "query", "-s", "-c", feed)
            if status.get("error"):
                raise AssertionError(f"{feed} reported {status['error']}")
            return status["state"] == expected
        case.wait_for(45, reached, interval=1)

    def create(feed, path):
        case.call("cdc_cli_changefeed", "create", "-c", feed, "--sink-uri", uri, "--config", path)
        state(feed, "normal")

    def pause(feed):
        case.call("cdc_cli_changefeed", "pause", "-c", feed)
        state(feed, "stopped")

    def reject(action, feed, path, expected):
        options = ["--sink-uri", uri] if action == "create" else ["--no-confirm"]
        result = case.result("cdc_cli_changefeed", action, "-c", feed, "--config", path, *options)
        if (not result.returncode or "CDC:ErrInvalidReplicaConfig" not in result.stdout
                or expected not in result.stdout):
            raise AssertionError(f"{action} {path.name} should reject with {expected!r}, got {result.stdout}")

    config = case.directory / "conf/allow_same_cluster.toml"
    source = "allow_same_cluster_src.t1"
    target = "allow_same_cluster_dst.t1_routed"
    sentinel = "allow_same_cluster_src_copy.t2"
    case.sql("CREATE DATABASE allow_same_cluster_src; CREATE DATABASE allow_same_cluster_dst; "
             f"CREATE TABLE {source}(id INT PRIMARY KEY, v VARCHAR(16)); CREATE TABLE {target} LIKE {source}")
    expect("SELECT @@lower_case_table_names", "2")
    case.sql("INSERT INTO ALLOW_SAME_CLUSTER_SRC.t1 VALUES (0,'case_alias')")
    expect(f"SELECT COUNT(*) FROM {source}", "1")
    case.sql(f"DELETE FROM {source} WHERE id=0")

    feed = "allow-same-cluster"
    create(feed, config)
    case.sql(f"INSERT INTO {source} VALUES (1,'a'),(2,'b')")
    values = f"SELECT GROUP_CONCAT(v ORDER BY id) FROM {target}"
    expect(values, "a,b")
    case.sql(f"CREATE DATABASE allow_same_cluster_src_copy; CREATE TABLE {sentinel}(id INT PRIMARY KEY); "
             f"INSERT INTO {sentinel} VALUES (1)")
    pause(feed)
    disabled = case.work / "disabled.toml"
    disabled.write_text("allow-same-cluster = false\n")
    result = case.result("cdc_cli_changefeed", "update", "-c", feed, "--config", disabled, "--no-confirm")
    if not result.returncode or "CDC:ErrSameUpstreamDownstream" not in result.stdout:
        raise AssertionError(f"cannot remove the opt-in while still targeting the source: {result.stdout}")
    state(feed, "stopped")
    errors = {
        "same_schema": "which the filter replicates",
        "case_sensitive": "which the filter replicates",
        "source_schema_chain": "which the filter replicates",
        "all_schemas": "which the filter replicates",
        "schema_ambiguity": "different target-schema expressions",
        "no_route": "requires table routing to be enabled",
        "narrow_route": "is not covered by any dispatch rule matcher",
        "unsupported": "does not support the filter rule",
    }
    for name, expected in errors.items():
        path = config.with_name(f"allow_same_cluster_{name}.toml")
        trial = "reject-" + name.replace("_", "-")
        reject("create", trial, path, expected)
        create(trial, config)
        pause(trial)
        reject("update", trial, path, expected)
        state(trial, "stopped")
        case.call("cdc_cli_changefeed", "remove", "-c", trial)
        print(f"same-cluster rejected {name} on create and update", flush=True)

    state(feed, "stopped")
    expect(f"SELECT id FROM {sentinel}", "1")
    case.call("cdc_cli_changefeed", "resume", "-c", feed)
    case.sql(f"INSERT INTO {source} VALUES (3,'c')")
    expect(values, "a,b,c")
    state(feed, "normal")
    future = "isolation_src_future"
    schemas = ("SELECT DEFAULT_COLLATION_NAME FROM information_schema.schemata "
               f"WHERE schema_name='copy_{future}'")
    case.sql(f"CREATE DATABASE {future} CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci; "
             f"CREATE TABLE {future}.t1(id INT PRIMARY KEY); INSERT INTO {future}.t1 VALUES (1)")
    case.call("check_table_exists", f"copy_{future}.t1_routed",
              case.env["UP_TIDB_HOST"], case.env["UP_TIDB_PORT"], 90)
    expect(f"SELECT id FROM copy_{future}.t1_routed", "1")
    expect(schemas, "utf8mb4_general_ci")
    case.sql(f"ALTER DATABASE {future} COLLATE utf8mb4_bin")
    expect(schemas, "utf8mb4_bin")
    case.sql(f"DROP DATABASE {future}")
    expect(schemas, "")
    expect(f"SELECT COUNT(*) FROM {source}", "3")
    expect(f"SELECT id FROM {sentinel}", "1")
    state(feed, "normal")
    case.call("cdc_cli_changefeed", "remove", "-c", feed)
    sensitive = case.work / "case_sensitive_safe.toml"
    sensitive.write_text(config.read_text().replace("case-sensitive = false", "case-sensitive = true"))
    feed = "allow-same-cluster-case-sensitive"
    create(feed, sensitive)
    case.sql(f"INSERT INTO {source} VALUES (4,'d')")
    expect(values, "a,b,c,d")
    state(feed, "normal")
    case.call("cdc_cli_changefeed", "remove", "-c", feed)
    print("same-cluster verified isolation through resume and future schema changes", flush=True)


def main():
    with Case(__file__) as case:

        # Only meaningful for MySQL/TiDB sink.
        if case.sink != "mysql":
            case.skip("unsupported configuration")
        case.reset_workdir()
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.server()
        up_sink_uri = f"mysql://root@{case.env['UP_TIDB_HOST']}:{case.env['UP_TIDB_PORT']}/"
        down_sink_uri = f"mysql://root@{case.env['DOWN_TIDB_HOST']}:{case.env['DOWN_TIDB_PORT']}/"
        up_pd_endpoints = f"{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
        # 1) Create should be rejected when sink points to upstream cluster.
        result = case.pipeline(
            [
                (
                    ("cdc_cli_changefeed", "create", f"--sink-uri={up_sink_uri}", "-c", "same-up-down-create"),
                    {"stderr": -2},
                )
            ],
            capture=True,
            check=False,
        )
        if ("CDC:ErrSameUpstreamDownstream" not in str(result)) or ("creating a changefeed" not in str(result)):
            print("Expected create to fail with ErrSameUpstreamDownstream, got:", flush=True)
            print(result, flush=True)
            raise SystemExit(1)
        # 2) Update should be rejected when updating sink to upstream cluster.
        changefeed_id = "same-up-down"
        case.call("cdc_cli_changefeed", "create", f"--sink-uri={down_sink_uri}", "-c", changefeed_id)
        case.call("cdc_cli_changefeed", "pause", "-c", changefeed_id)
        result = case.pipeline(
            [
                (
                    ("cdc_cli_changefeed", "update", "-c", changefeed_id, f"--sink-uri={up_sink_uri}", "--no-confirm"),
                    {"stderr": -2},
                )
            ],
            capture=True,
            check=False,
        )
        if ("CDC:ErrSameUpstreamDownstream" not in str(result)) or ("updating a changefeed" not in str(result)):
            print("Expected update to fail with ErrSameUpstreamDownstream, got:", flush=True)
            print(result, flush=True)
            raise SystemExit(1)
        # 3) Resume should be rejected even if the sink URI is modified via etcd directly (e.g. legacy metadata).
        info_key = f"/tidb/cdc/default/{case.env['KEYSPACE_NAME']}/changefeed/info/{changefeed_id}"
        info_value = case.pipeline(
            [
                (
                    ("etcdctl", f"--endpoints={up_pd_endpoints}", "get", info_key, "--print-value-only"),
                    {"env": {"ETCDCTL_API": "3"}},
                )
            ],
            capture=True,
        )
        new_info_value = case.pipeline(
            [(("echo", info_value), {}), (("jq", "-c", "--arg", "uri", up_sink_uri, '.["sink-uri"]=$uri'), {})],
            capture=True,
        )
        case.pipeline(
            [
                (
                    ("etcdctl", f"--endpoints={up_pd_endpoints}", "put", info_key, new_info_value),
                    {"env": {"ETCDCTL_API": "3"}},
                )
            ]
        )
        result = case.pipeline(
            [(("cdc_cli_changefeed", "resume", "-c", changefeed_id), {"stderr": -2})], capture=True, check=False
        )
        if ("CDC:ErrSameUpstreamDownstream" not in str(result)) or ("resuming a changefeed" not in str(result)):
            print("Expected resume to fail with ErrSameUpstreamDownstream, got:", flush=True)
            print(result, flush=True)
            raise SystemExit(1)
        check_isolated_routes(case, up_sink_uri)
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
