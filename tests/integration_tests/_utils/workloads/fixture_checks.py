"""Assertions shared by the Python integration cases and their service launchers."""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time


def sql_contains(needle, *, expected):
    name = os.environ["TEST_NAME"]
    work = Path(os.environ.get("OUT_DIR", "/tmp/tidb_cdc_test")) / name
    log = work / f"sql_res.{name}.log"
    matched = subprocess.run(["grep", "-Fq", "--", needle, log]).returncode == 0
    if matched == expected:
        return 0
    result = "DOES NOT CONTAIN" if expected else "CONTAINS"
    print(f"TEST FAILED: OUTPUT {result} {needle!r}", flush=True)
    print("____________________________________")
    print(log.read_text(errors="replace"), end="")
    print("^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^")
    return 1


def object_exists(kind, expected, name, host, port, attempts="60"):
    command = ["mysql", f"-h{host}", f"-P{port}", "-uroot", "-e", f"show create {kind} {name}"]
    for attempt in range(1, int(attempts) + 1):
        status = subprocess.run(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        present = status.returncode == 0
        if present == expected:
            print(f"{kind} {name} {'exists' if expected else 'does not exists'}", flush=True)
            return 0
        observed = "exists" if present else "not exists"
        print(f"{kind} {name} {observed} for {attempt}-th check, retry later", flush=True)
        time.sleep(2)
    observed = "not exists" if expected else "exists"
    print(f"{kind} {name} {observed} at last check", flush=True)
    return 1


def logs_contain(directory, pattern, suffix=""):
    log = Path(directory) / f"cdc{suffix}.log"
    if subprocess.run(["grep", "-Eq", "--", pattern, log]).returncode == 0:
        return 0
    print(f"TEST FAILED: LOGS DOES NOT CONTAIN {pattern!r}\n____________________________________")
    return 1


def usage_tips(path, expected=""):
    log = Path(path)
    if not log.is_file():
        print("stdout log file does not exist")
        return 0
    with log.open("rb") as content:
        matches = any(b"Usage:" in line for line in content)
    if expected in ("true", "false") and matches == (expected == "false"):
        return 0
    print("Check Usage Tips Failed!")
    return 1


def logs(directory):
    paths = sorted(Path(directory).glob("stdout*.log"))
    if not paths:
        print("no stdout log found")
        return 0
    print("log files:", "\n".join(map(str, paths)))
    found_race = False
    for path in paths:
        with path.open("rb") as content:
            race = False
            kv_client = False
            for line in content:
                lower = line.lower()
                race |= b"data race" in lower
                kv_client |= b"reportstorereplicaflows" in lower
                if race and kv_client:
                    break
            if race:
                found_race = True
                if not kv_client:
                    print(f"found DATA RACE in {path}, please check the logs")
                    return 1
    if found_race:
        print("found DATA RACE, but it is not a TiCDC issue, please check the logs")
    else:
        print("no DATA RACE found")
    return 0


def changefeed_state(endpoint, name, expected, error="", *tls_options):
    options = []
    if "https" in endpoint:
        tls_dir = Path(tls_options[-1])
        options = [
            f"--ca={tls_dir / 'ca.pem'}",
            f"--cert={tls_dir / 'client.pem'}",
            f"--key={tls_dir / 'client-key.pem'}",
        ]
    result = subprocess.check_output(["cdc_cli_changefeed", "query", *options, "-c", name, "-s"], text=True)
    info = result
    print(info, flush=True)
    data = json.loads(info)
    if not correct_state(data, expected):
        return 1
    return error_message(data, "error", error)


def correct_state(data, expected):
    state = data.get("state")
    if state == expected:
        return True
    print(f"changefeed state {state} does not equal to {expected}")
    return False


def error_message(data, field, expected):
    message = (data.get(field) or {}).get("message")
    rendered = "null" if message is None else message
    if expected in rendered:
        return 0
    print(f"error message {rendered!r} is not as expected {expected!r}")
    return 1


def changefeed_status(endpoint, name, expected, field="", error=""):
    keyspace = os.environ["KEYSPACE_NAME"]
    url = f"{endpoint}/api/v2/changefeeds/{name}/status?keyspace={keyspace}"
    info = subprocess.check_output(["curl", url], text=True)
    print(info.rstrip(), flush=True)
    data = json.loads(info)
    if not correct_state(data, expected):
        return 1
    if field:
        return error_message(data, field, error)
    for name in ("last_error", "last_warning"):
        if data.get(name) is not None:
            print(f"{name} should be empty as expected")
            return 1
    return 0


def etcd_meta_not_exist(prefix, message):
    info = subprocess.check_output(["etcdctl", "get", prefix, "--prefix", "--keys-only"], text=True)
    if message in info:
        print(f"{message} contains in etcd {info.rstrip()}\ncheck failed")
        return 1
    print("check pass")
    return 0


def coordinator_and_maintainer(address, name, retries):
    print("check coordinator and maintainer", flush=True)
    return subprocess.run(["query_dispatcher_count", address, name, "-1", retries]).returncode


def redo_resolved_ts(_changefeed, checkpoint, storage, directory):
    result = subprocess.check_output(
        ["cdc", "redo", "meta", f"--storage={storage}", f"--tmp-dir={directory}"], text=True
    )
    match = re.search(r"resolved-ts:(\d+)", result)
    if match and int(match[1]) > int(checkpoint):
        return 0
    print(f"global resolved ts {match[1] if match else 'missing'} not forward to {checkpoint}")
    return 1


CHECKS = {
    "check_contains": lambda value: sql_contains(value, expected=True),
    "check_not_contains": lambda value: sql_contains(value, expected=False),
    "check_logs_contains": logs_contain,
    "check_usage_tips": usage_tips,
    "check_logs": logs,
    "check_table_exists": lambda *args: object_exists("table", True, *args),
    "check_table_not_exists": lambda *args: object_exists("table", False, *args),
    "check_db_exists": lambda *args: object_exists("database", True, *args),
    "check_db_not_exists": lambda *args: object_exists("database", False, *args),
    "check_changefeed_state": changefeed_state,
    "check_changefeed_status": changefeed_status,
    "check_etcd_meta_not_exist": etcd_meta_not_exist,
    "check_coordinator_and_maintainer": coordinator_and_maintainer,
    "check_redo_resolved_ts": redo_resolved_ts,
}


def main():
    raise SystemExit(CHECKS[Path(sys.argv[0]).name](*sys.argv[1:]))
