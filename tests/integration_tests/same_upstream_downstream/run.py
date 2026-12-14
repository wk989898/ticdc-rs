#
# Verify ticdc-rs rejects using the same TiDB cluster as both upstream and downstream.

from harness import Case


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
        case.call("cleanup_process", case.binary)
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
