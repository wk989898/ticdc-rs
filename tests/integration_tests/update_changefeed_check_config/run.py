# Copyright 2025 PingCAP, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# See the License for the specific language governing permissions and
# limitations under the License.
from cdc_api import Client
from harness import Case


DEFAULT = {
    "balance_score_threshold": 20,
    "enable_splittable_check": False,
    "enable_table_across_nodes": False,
    "max_traffic_percentage": 1.25,
    "min_traffic_percentage": 0.8,
    "region_count_per_span": 100,
    "region_count_refresh_interval": 300000000000,
    "region_threshold": 10000,
    "scheduling_task_count_per_node": 20,
    "write_key_threshold": 0,
    "force_split": False,
}


def main():
    with Case(__file__) as case:
        case.call("start_tidb_cluster", "--workdir", case.work)
        case.cwd = case.work
        case.server()
        feed = "cfid"
        case.open_replication("ticdc-autorandom-test", "mysql://normal:123456@127.0.0.1:3306/",
                              feed_id=feed, consumer_use_sink_uri=True)
        client = Client()
        keyspace = case.env["KEYSPACE_NAME"]
        path = f"/changefeeds/{feed}"

        def scheduler():
            return client.request("GET", path, keyspace=keyspace)["config"]["scheduler"]

        actual = scheduler()
        if actual != DEFAULT:
            raise AssertionError(f"initial scheduler settings: expected {DEFAULT}, got {actual}")
        client.request("POST", path + "/pause", keyspace=keyspace)
        client.request("PUT", path, keyspace=keyspace,
                       body={"replica_config": {"scheduler": {"enable_table_across_nodes": True}}})
        expected = DEFAULT | {"enable_table_across_nodes": True, "enable_splittable_check": case.sink == "mysql"}
        actual = scheduler()
        if actual != expected:
            raise AssertionError(f"updated scheduler settings: expected {expected}, got {actual}")
        case.finish()


if __name__ == "__main__":
    main()
