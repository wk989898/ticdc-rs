#!/usr/bin/env python3
"""Verify the v2 HTTP contract against a real capture."""

from copy import deepcopy
import os
import time

from cdc_api import Client


DEFAULT_CONFIG = {
    "memory_quota": 1 << 30, "case_sensitive": False, "force_replicate": False,
    "ignore_ineligible_table": False, "check_gc_safe_point": True, "enable_sync_point": False,
    "bdr_mode": False, "sync_point_interval": 600_000_000_000, "sync_point_retention": 86_400_000_000_000,
    "filter": {"rules": ["*.*"], "ignore_txn_start_ts": None, "event_filters": None},
    "mounter": {"worker_num": 16},
    "sink": {
        "protocol": "", "schema_registry": "", "dispatchers": None, "column_selectors": None,
        "transaction_atomicity": "", "csv": {"quote": '"', "delimiter": ",", "null": "\\N", "include_commit_ts": False},
        "terminator": "\r\n", "date_separator": "day", "encoder_concurrency": 32,
        "enable_partition_separator": True, "content_compatible": False,
        "send_bootstrap_interval_in_sec": 120, "send_bootstrap_in_msg_count": 10000,
        "send_bootstrap_to_all_partition": True, "debezium_disable_schema": False,
        "open": {"output_old_value": True}, "debezium": {"output_old_value": True},
    },
    "scheduler": {"enable_table_across_nodes": False, "region_threshold": 10000, "write_key_threshold": 0},
    "integrity": {"integrity_check_level": "none", "corruption_handle_level": "warn"},
    "consistent": {"level": "none", "max_log_size": 64, "flush_interval": 2000,
                   "meta_flush_interval": 200, "encoding_worker_num": 16, "flush_worker_num": 8,
                   "storage": "", "use_file_backend": False},
}


def custom_config():
    config = deepcopy(DEFAULT_CONFIG)
    config.update(memory_quota=1123450, check_gc_safe_point=False,
        filter={"rules": ["a.d", "b.x"], "ignore_txn_start_ts": [1, 2, 3], "event_filters": [{
            "matcher": ["test.worker"], "ignore_event": ["update"], "ignore_sql": ["^drop", "add column"],
            "ignore_insert_value_expr": "id >= 100", "ignore_update_new_value_expr": "gender = 'male'",
            "ignore_update_old_value_expr": "age < 18", "ignore_delete_value_expr": "id > 100",
        }]}, mounter={"worker_num": 17})
    config["sink"].update(protocol="simple", transaction_atomicity="table", terminator="a",
        content_compatible=True, debezium_disable_schema=True,
        dispatchers=[{"matcher": ["*.*"], "partition": "columns", "columns": ["id"], "topic": ""}],
        column_selectors=[{"matcher": ["a.b"], "columns": ["c"]}])
    config["scheduler"]["region_threshold"] = 13
    config["consistent"].update(encoding_worker_num=31, flush_worker_num=18)
    return config


def compare(expected, found, path="config"):
    if isinstance(expected, dict):
        assert isinstance(found, dict), (path, found)
        for key, value in expected.items():
            # Omitted scalar fields decode to their zero values in the API contract.
            default = value if value is None or value is False or type(value) is int and value == 0 or value == "" else None
            compare(value, found.get(key, default), f"{path}.{key}")
    elif isinstance(expected, list):
        assert isinstance(found, list) and len(found) == len(expected), (path, found)
        for index, (wanted, value) in enumerate(zip(expected, found)):
            compare(wanted, value, f"{path}[{index}]")
    else:
        if path in ("config.sync_point_interval", "config.sync_point_retention"):
            found = {"10m0s": 600_000_000_000, "24h0m0s": 86_400_000_000_000}.get(found, found)
        assert type(found) is type(expected) and found == expected, (path, expected, found)


def main():
    client = Client()
    keyspace = os.environ.get("KEYSPACE_NAME", "default")

    def feed(method, path="", body=None, **query):
        return client.request(method, f"/changefeeds{path}", body, keyspace=keyspace, **query)

    def wait_state(path, state):
        info = None
        for _ in range(10):
            info = feed("GET", path, allow_error=True)
            if info is not None and info["state"] == state:
                return info
            time.sleep(2)
        raise AssertionError(f"{path} did not reach {state}: {info}")

    status = client.request("GET", "/status")
    assert isinstance(status["version"], str) and isinstance(status["pid"], int)
    print("pass test: get status")
    assert client.request("GET", "/health") == {}
    print("pass test: health")

    name = "changefeed-test-v2-black-hole-1"
    path = "/" + name
    info = feed("POST", body={"changefeed_id": name, "sink_uri": "blackhole://", "keyspace": keyspace})
    assert info["id"] == name
    compare(DEFAULT_CONFIG, wait_state(path, "normal")["config"])
    assert feed("POST", path + "/pause") == {}
    wait_state(path, "stopped")
    feed("PUT", path, {"sink_uri": "blackhole://?aa=bb", "replica_config": {"ignore_ineligible_table": True}})
    expected = custom_config()
    feed("PUT", path, {"replica_config": expected})
    time.sleep(2)
    compare(expected, feed("GET", path)["config"])
    assert [item["id"] for item in feed("GET", state="stopped")["items"]] == [name]
    assert feed("POST", path + "/resume", {"overwrite_checkpoint_ts": 0}) == {}
    wait_state(path, "normal")
    assert feed("DELETE", path) == {}
    assert feed("GET", path, allow_error=True) is None
    print("pass test: changefeed apis")

    name = "test-create-all"
    path = "/" + name
    feed("POST", body={"changefeed_id": name, "keyspace": "test", "sink_uri": "blackhole://create=test",
                       "replica_config": expected})
    compare(expected, wait_state(path, "normal")["config"])
    feed("DELETE", path)
    feed("DELETE", "/changefeed-not-exist")
    print("pass test: delete changefeed apis")

    captures = client.request("GET", "/captures")["items"]
    assert len(captures) == 1
    print("pass test: capture apis")
    client.request("POST", "/owner/resign")
    time.sleep(3)
    assert [capture["id"] for capture in client.request("GET", "/captures")["items"]] == [captures[0]["id"]]
    print("pass test: owner apis")
    for level in ("debug", "info"):
        assert client.request("POST", "/log", {"log_level": level}) == {}
    print("pass test: set log level")


if __name__ == "__main__":
    main()
