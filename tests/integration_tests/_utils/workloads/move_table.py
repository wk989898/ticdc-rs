#!/usr/bin/env python3
"""Move user tables through the public API and positively verify capture ownership."""

import argparse
import json
import time
import urllib.parse

from cdc_api import Client


def snapshot(client):
    captures = client.request("GET", "/captures")["items"]
    tables = {entry["id"]: set() for entry in captures}
    for feed in client.request("GET", "/changefeeds", keyspace="default", state="all")["items"]:
        keyspace, name = feed["keyspace"], feed["id"]
        path = "/changefeeds/" + urllib.parse.quote(name, safe="")
        for placement in client.request("GET", path + "/tables", keyspace=keyspace)["items"]:
            for table_id in placement["table_ids"]:
                if table_id > 0:
                    tables[placement["node_id"]].add((keyspace, name, table_id))
    return tables


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cdc-addr", default="127.0.0.1:8300")
    args = parser.parse_args()
    client = Client(args.cdc_addr)
    for _ in range(10):
        placements = snapshot(client)
        sources = [capture for capture in sorted(placements) if placements[capture]]
        if len(placements) > 1 and sources:
            break
        time.sleep(1)
    else:
        raise RuntimeError("expected a multi-capture cluster with at least one assigned user table")
    source = sources[0]
    target = min(set(placements) - {source})
    requested = set()
    for _ in range(10):
        # A table created immediately before the workload can receive its
        # initial assignment while the first move is in progress.
        for keyspace, feed, table_id in sorted(placements[source]):
            path = f"/changefeeds/{urllib.parse.quote(feed, safe='')}/move_table"
            client.request("POST", path, keyspace=keyspace, tableID=table_id, targetNodeID=target,
                           mode=0, wait="true")
            requested.add((keyspace, feed, table_id))
        placements = snapshot(client)
        active = set().union(*placements.values())
        moved = requested & active
        if source in placements and not placements[source] and moved and moved <= placements.get(target, set()):
            print(json.dumps({"move_table": "all tables moved", "source": source, "target": target,
                              "table_count": len(moved)}), flush=True)
            print(json.dumps({"move_table": "source capture empty", "source": source, "target": target}), flush=True)
            return
        time.sleep(1)
    raise RuntimeError(f"source capture {source} did not release its tables to {target}: {placements}")


if __name__ == "__main__":
    main()
