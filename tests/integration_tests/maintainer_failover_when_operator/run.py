"""Interrupt a durable merge, split and table moves with a maintainer failover."""

import json
import re
import time
from urllib.error import URLError
from urllib.request import urlopen

from harness import Case
from sql import connect, endpoint, rows


CLOSE = "ticdc-rs/dispatcher/NotReadyToCloseDispatcher"
CREATE = "ticdc-rs/dispatcher-manager/BlockCreateDispatcher"
PUBLISH = "ticdc-rs/server/MQTopologyBeforePublish"
OPERATION = re.compile(
    r"source topology (\w+) feed=\S+ parent=(\d+) table=(\d+) kind=(\w+) operation=([a-f0-9-]+)"
)


def wait(description, read, matches=bool, seconds=120):
    deadline = time.monotonic() + seconds
    while True:
        try:
            value = read()
            if matches(value):
                return value
        except (URLError, TimeoutError) as error:
            # Inventory requests can race a routing epoch or coordinator change.
            value = error
        if time.monotonic() >= deadline:
            raise AssertionError(f"timed out waiting for {description}, last result: {value!r}")
        time.sleep(1)


def diff_config(case):
    text = (case.directory / "conf/diff_config.toml").read_text()
    text = re.sub(r'output-dir = ".*"', f'output-dir = "{case.work}/sync_diff/output"', text)
    for source, side in (("mysql1", "UP"), ("tidb0", "DOWN")):
        host, port = case.env[f"{side}_TIDB_HOST"], case.env[f"{side}_TIDB_PORT"]
        text = re.sub(rf'(\[data-sources\.{source}\]\s+)host = ".*"\s+port = \d+',
                      rf'\1host = "{host}"' + f"\n    port = {port}", text)
    config = case.work / "diff_config.toml"
    config.write_text(text)
    return config


def run(case, mode):
    addrs = (case.env.get("CDC_ADDRS_OVERRIDE") or "127.0.0.1:8300 127.0.0.1:8301 127.0.0.1:8302").split()
    if len(set(addrs)) != 3 or len(addrs) != 3:
        raise ValueError("CDC_ADDRS_OVERRIDE must contain exactly 3 distinct addresses")
    case.env["CDC_HOST"], case.env["CDC_PORT"] = addrs[0].rsplit(":", 1)
    case.env["CDC_API_SERVER"] = f"http://{addrs[0]}"
    case.reset_workdir()
    case.call("start_tidb_cluster", "--workdir", case.work)
    pd = f"http://{case.env['UP_PD_HOST_1']}:{case.env['UP_PD_PORT_1']}"
    case.env["TICDC_RS_FAILPOINTS"] = "ticdc-rs/scheduler/StopBalanceScheduler=return(true)"
    for index, addr in enumerate(addrs, 1):
        case.server("--logsuffix", index, "--addr", addr, "--pd", pd)
    case.env["TICDC_RS_FAILPOINTS"] = ""
    config = case.work / "changefeed.toml"
    text = (case.directory / "conf/changefeed.toml").read_text()
    if mode == 1:
        text += f'\n[consistent]\nlevel = "eventual"\nstorage = "file://{case.work}/redo"\n'
    config.write_text(text)
    feed = f"operator-failover-{mode}"
    sql = case.sink == "mysql"
    case.open_replication("operator-failover", f"mysql://normal:123456@127.0.0.1:{case.env['DOWN_TIDB_PORT']}/?max-txn-row=1",
                          feed_id=feed, changefeed_config=config, consumer_config=config, consumer_use_sink_uri=True)
    ids = {}

    def create(tables):
        for t in tables:
            case.sql(f"CREATE TABLE {case.name}.t{t}(id INT PRIMARY KEY, val VARCHAR(20));")
            if t in (2, 6):
                case.sql(f"SPLIT TABLE {case.name}.t{t} BETWEEN (1) AND (100000) REGIONS 20;")
            case.sql(f"INSERT INTO {case.name}.t{t} VALUES (1, 'a'), (2, 'b');")
            ids[t] = int(case.call("get_table_id", case.name, f"t{t}", capture=True))

    def get(path):
        with urlopen(f"http://{api}/api/v2/{path}", timeout=10) as response:
            return json.load(response)

    def maintainer():
        return get(f"changefeeds/{feed}?keyspace={case.env['KEYSPACE_NAME']}").get("maintainer_addr")

    def owners(t):
        data = get(f"changefeeds/{feed}/tables?keyspace={case.env['KEYSPACE_NAME']}&mode={mode}")
        return [item["node_id"] for item in data["items"] for table in item["table_ids"] if table == ids[t]]

    def placement(t, condition):
        return wait(f"t{t} placement (mode {mode})", lambda: owners(t), condition)

    def logs():
        return "\n".join(path.read_text(errors="replace") for path in case.work.glob("cdc*.log"))

    def operations(event):
        return {op: (parent, int(table), kind) for phase, parent, table, kind, op in OPERATION.findall(logs())
                if phase == event}

    def enable(point, addresses, expr="return(true)"):
        for addr in addresses:
            case.call("enable_failpoint", "--addr", addr, "--name", point, "--expr", expr)

    case.sql(f"CREATE DATABASE {case.name};")
    create((1, 2, 3, 6))
    for t in ids:
        case.downstream_table(f"{case.name}.t{t}", 300)
    api = addrs[0]
    old = wait("initial maintainer", maintainer, lambda addr: addr in addrs)
    origin, target = survivors = [addr for addr in addrs if addr != old]
    api = origin
    nodes = {item["address"]: item["id"] for item in get("captures")["items"]}
    for t in ids:
        for step in range(20):
            before = len(wait(f"t{t} scheduled", lambda: owners(t)))
            if before == 1:
                break
            case.call("merge_table_with_retry", ids[t], feed, 3, mode)
            placement(t, lambda items: 0 < len(items) < before)
            if sql:
                # The tables API counts a preparing merge before it can accept
                # writes. Prove delivery on the new layout before another merge
                # or move. The later, deliberately blocked merge stays in flight.
                marker = f"merged-{step}"
                case.sql(f"UPDATE {case.name}.t{t} SET val = '{marker}' WHERE id = 2;")
                with connect(*endpoint("DOWN")) as down:
                    query = f"SELECT val FROM {case.name}.t{t} WHERE id = 2"
                    wait(f"t{t} merged delivery", lambda: rows(down, query), lambda data: data == ((marker,),))
                print(f"t{t} delivered {marker} before move (mode {mode})", flush=True)
        placement(t, lambda items: len(items) == 1)
        case.call("move_table_with_retry", origin, ids[t], feed, 10, mode)
        placement(t, lambda items: items == [nodes[origin]])

    case.call("split_table_with_retry", ids[6], feed, 10, mode)
    placement(6, lambda items: len(items) >= 2)
    case.call("move_split_table_with_retry", origin, ids[6], feed, 10, mode)
    count = len(placement(6, lambda items: len(items) >= 2 and set(items) == {nodes[origin]}))
    if sql:
        enable(CLOSE, [origin])
        # A SQL merge creates an additional dispatcher before retiring its parents.
        merge = case.spawn(("merge_table_with_retry", ids[6], feed, 1, mode))
        placement(6, lambda items: len(items) == count + 1)
        enable(CREATE, addrs, "pause")

    create((4, 5))
    case.call("query_dispatcher_count", api, feed, 6, 60, "ge", mode)
    new = {t: placement(t, lambda items: len(items) == 1 and items[0] in nodes.values())[0] for t in (4, 5)}
    if sql:
        for t in new:
            wait(f"t{t} add operator", lambda: bool(re.search(
                rf"store current working add operator.*TableID\D*{ids[t]}\b", logs())))
        split = case.spawn(("split_table_with_retry", ids[2], feed, 1, mode))
        case.call("move_table_with_retry", target, ids[1], feed, 10, mode, "false")
    else:
        # Ordered delivery has no SQL span actors. Keep all five Source
        # layout changes staged, including placement of the two new tables.
        previous = set(operations("staged"))
        enable(PUBLISH, addrs)
        case.call("merge_table_with_retry", ids[6], feed, 1, mode)
        case.call("split_table_with_retry", ids[2], feed, 1, mode)
        destinations = {1: target, **{t: next(a for a in survivors if nodes[a] != node) for t, node in new.items()}}
        for t, addr in destinations.items():
            case.call("move_split_table_with_retry", addr, ids[t], feed, 10, mode)
        expected = {(ids[6], "merge"), (ids[2], "split")} | {(ids[t], "move") for t in destinations}
        staged = wait("persisted source operations",
                      lambda: {k: v for k, v in operations("staged").items() if k not in previous},
                      lambda ops: len(ops) == len(expected) and {v[1:] for v in ops.values()} == expected)
        placement(6, lambda items: len(items) == count)
        placement(2, lambda items: len(items) == 1)
        if set(staged) & operations("committed").keys():
            raise AssertionError(f"operations completed before failover: {staged}")

    placement(1, lambda items: items == [nodes[origin]])
    case.sql(f"DROP TABLE {case.name}.t3;")
    pid = case.call("get_cdc_pid", *old.rsplit(":", 1), capture=True)
    case.call("kill_cdc_pid", pid)
    current = wait("maintainer failover", maintainer, lambda addr: addr in survivors)
    print(f"maintainer moved from {old} to {current} (mode {mode})", flush=True)
    if sql:
        for addr in survivors:
            case.call("disable_failpoint", "--addr", addr, "--name", CREATE)
        case.call("disable_failpoint", "--addr", origin, "--name", CLOSE)
        wait("restored merge dispatcher", lambda: "restore merge operator" in logs())
        case.wait(split.pid, merge.pid)
    else:
        restored = wait("restoration under a new maintainer", lambda: operations("restored"),
                        lambda ops: all(key in ops and ops[key][0] != value[0] and ops[key][1:] == value[1:]
                                        for key, value in staged.items()))
        for addr in survivors:
            case.call("disable_failpoint", "--addr", addr, "--name", PUBLISH)
        wait("commit of restored operations", lambda: operations("committed"),
             lambda ops: all(ops.get(key) == restored[key] for key in staged))
        for t, dest in destinations.items():
            placement(t, lambda items: items == [nodes[dest]])
    placement(6, lambda items: len(items) == count - 1)
    placement(1, lambda items: len(items) == 1 and items[0] in {nodes[a] for a in survivors})
    for t in (4, 5, 6):
        case.downstream_table(f"{case.name}.t{t}", 300)
    case.call("check_table_not_exists", f"{case.name}.t3", case.env["DOWN_TIDB_HOST"], case.env["DOWN_TIDB_PORT"], 300)
    case.sql(f"ALTER TABLE {case.name}.t1 ADD COLUMN c2 INT DEFAULT 0;")
    case.sql(f"UPDATE {case.name}.t1 SET c2 = 1 WHERE id = 1;")
    case.sql(f"INSERT INTO {case.name}.t1 VALUES (3, 'c', 2);")
    for t in (2, 4, 5, 6):
        case.sql(f"INSERT INTO {case.name}.t{t} VALUES (3, 'c');")
    case.call("check_sync_diff", case.work, diff_config(case))
    case.call("cleanup_process", case.binary)
    case.call("check_logs", case.work)


with Case(__file__) as case:
    run(case, 0)
    if case.sink == "mysql":
        case.call("stop_test", case.work)
        run(case, 1)
    case.success()
