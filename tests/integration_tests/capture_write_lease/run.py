"""Fence live captures on delayed, dropped and replayed grants, then recover from redo."""

from contextlib import contextmanager
import re
import time

from harness import Case
from sql import connect, endpoint, rows


PORTS = (8301, 8302, 8303)
PROBES = [f"capture_write_lease_redo.lease_probe_{n}" for n in range(1, 4)]
SINK = "mysql://normal:123456@127.0.0.1:3306/"
REDO = "capture-write-lease-redo-test"
DIFF = "conf/write_lease_diff_config.toml"


def metric(case, port, name):
    text = case.call("curl", "-fsS", "--max-time", 5, f"http://127.0.0.1:{port}/metrics", capture=True)
    prefix = "ticdc_server_capture_" + name + " "
    return next((float(line.split()[1]) for line in text.splitlines() if line.startswith(prefix)), 0)


def expired(case):
    return [p for p in PORTS if metric(case, p, 'write_gate_state{state="p2p_expired"}') == 1]


def rejected(case, *reasons):
    return sum(metric(case, p, f'lease_response_rejected_total{{reason="{reason}"}}')
               for p in PORTS for reason in reasons)


@contextmanager
def fault(case, action, expr="return(true)"):
    name = f"ticdc-rs/coordinator/{action}CaptureWriteLeaseResponse"
    enabled = []
    try:
        for port in PORTS:
            address = f"127.0.0.1:{port}"
            case.call("enable_failpoint", "--addr", address, "--name", name, "--expr", expr)
            enabled.append(address)
        yield
    finally:
        for address in enabled:
            case.call("disable_failpoint", "--addr", address, "--name", name)


def insert(case, start):
    values = ",".join(f"({i},{i})" for i in range(start, start + 100))
    for table in PROBES:
        case.sql(f"INSERT INTO {table} VALUES {values}")


def count():
    with connect(*endpoint("DOWN")) as db:
        return sum(rows(db, f"SELECT COUNT(*) FROM {table}")[0][0] for table in PROBES)


def resolved(case, storage, ts):
    case.retry(12, "check_redo_resolved_ts", REDO, ts, storage, case.work / "meta")


def exercise(case, storage, round_no):
    drop = round_no == 3
    reasons = ("unknown_sequence", "replayed_sequence")
    before = rejected(case, *reasons)
    with fault(case, "Drop" if drop else "Delay", "return(true)" if drop else "return(7000)"):
        started = time.monotonic()
        case.wait_for(30, lambda: len(expired(case)) >= (3 if drop else 1), interval=0.25)
        blocked = expired(case)[0]
        if drop:
            time.sleep(1)
        insert(case, 1 + (round_no - 1) * 100)
        if drop:
            ts = int(case.timestamp())
            for _ in range(3):
                meta = case.call(case.binary, "redo", "meta", "--storage", storage,
                                 "--tmp-dir", case.work / "meta", capture=True)
                match = re.search(r"resolved-ts:(\d+)", meta)
                if not match or int(match[1]) >= ts:
                    raise AssertionError(f"redo advanced while fenced: {meta}")
                time.sleep(1)
        time.sleep(2)
        if count() >= round_no * 300:
            raise AssertionError("all probes crossed the closed write gate")
        time.sleep(max(0, started + (15 if drop else 9) - time.monotonic()))
    if not drop:
        case.wait_for(30, lambda: rejected(case, *reasons) > before, interval=1)
    case.wait_for(30, lambda: metric(case, blocked, 'write_gate_state{state="writable"}') == 1, interval=1)
    case.wait_for(60, lambda: count() == round_no * 300, interval=1)
    if drop:
        resolved(case, storage, ts)


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    start = case.timestamp()
    conf = case.directory / "conf"
    names = [f"capture_write_lease_{i}" for i in range(1, 5)]
    for name in names:
        case.sql(f"CREATE DATABASE {name}")
        case.ycsb("load", conf / "workload1", name)
    for port in PORTS:
        case.server("--addr", f"127.0.0.1:{port}", "--logsuffix", port,
                    "--failpoint", "ticdc-rs/collector/InjectDropEvent=10%return(true)")
    case.env["CDC_API_SERVER"] = "127.0.0.1:8301"
    case.open_replication("lease", SINK, timestamp=start, feed_id="capture-write-lease-main-test",
                          changefeed_config=conf / "changefeed-main.toml")
    try:
        case.wait_for(30, lambda: all(
            metric(case, p, "p2p_lease_remaining_seconds") > 0
            and metric(case, p, "etcd_proof_remaining_seconds") > 0
            and metric(case, p, 'write_gate_state{state="writable"}') == 1
            for p in PORTS), interval=1)
    except AssertionError as error:
        raise AssertionError("expected fresh etcd and coordinator write proofs "
                             "on all three captures") from error
    for name in names:
        case.downstream_table(f"{name}.usertable")
    case.compare("conf/diff_config.toml")
    for name in names:
        case.ycsb("load", conf / "workload2", name)
    case.compare("conf/diff_config.toml")
    case.sql("CREATE DATABASE capture_write_lease; CREATE DATABASE capture_write_lease_redo")
    for table in PROBES:
        case.sql(f"CREATE TABLE {table} (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)")
    case.open_replication("lease-redo", SINK, timestamp=start, feed_id=REDO,
                          changefeed_config=conf / "changefeed-redo.toml")
    for table in PROBES:
        case.downstream_table(table)
    workload = case.work / "mixed"
    workload.write_text((conf / "write_lease_workload").read_text() +
                        "\nrecordcount=10000\noperationcount=28500\ntarget=100\n")
    case.ycsb("load", workload, case.name)
    case.downstream_table("capture_write_lease.usertable")
    case.compare(DIFF, 120)
    storage = (case.work / "redo").as_uri()
    resolved(case, storage, case.timestamp())
    worker = case.background(case.ycsb, "run", workload, case.name)
    for n in (1, 2, 3):
        time.sleep(30)
        if not worker.is_alive():
            raise AssertionError("mixed workload ended before lease fault")
        exercise(case, storage, n)
    previous = rejected(case, "replayed_sequence")
    with fault(case, "Duplicate"):
        case.wait_for(30, lambda: rejected(case, "replayed_sequence") > previous, interval=1)
    case.wait(worker.pid)
    case.compare(DIFF, 120)
    for port in PORTS:
        case.call("enable_failpoint", "--addr", f"127.0.0.1:{port}",
                  "--name", "ticdc-rs/sql/MySQLSinkHangLongTime", "--expr", "return(true)")
    insert(case, 1001)
    resolved(case, storage, case.timestamp())
    if count() >= 1200:
        raise AssertionError("MySQL sink was not blocked before redo recovery")
    case.call("cleanup_process", case.binary)
    case.call(case.binary, "redo", "apply", "--tmp-dir", case.work / "apply", "--storage", storage, "--sink-uri", SINK)
    case.compare(DIFF, 120)
    case.finish()
