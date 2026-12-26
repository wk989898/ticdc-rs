"""Assertions shared by the Python integration cases and their service launchers."""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from urllib.parse import unquote, urlsplit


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
        print(f"missing CDC output: {log}", file=sys.stderr)
        return 1
    with log.open("rb") as content:
        matches = any(b"Usage:" in line for line in content)
    if expected in ("true", "false") and matches == (expected == "false"):
        return 0
    print("Check Usage Tips Failed!")
    return 1


# The server redirects both stdout and stderr to stdout<suffix>.log.
# A worker panic can leave the process running and the workload looking healthy.
RUNTIME_FAILURE = re.compile(
    rb"^thread '.+' (?:\(\d+\) )?(?:panicked at\b|has overflowed its stack\b)"
    rb"|^fatal runtime error:|^memory allocation of \d+ bytes failed\b"
    rb"|^(?:==\d+==)?(?:WARNING|ERROR|SUMMARY): (?:Thread|Address|Memory|Leak)Sanitizer:"
)

CONSUMER_FAILURE = re.compile(rb"^Traceback \(most recent call last\):|^cdc_\w+_consumer: error:")


def check_output_files(paths, label, *failures):
    for path in sorted(paths):
        with path.open("rb") as content:
            for number, line in enumerate(content, 1):
                if any(pattern.match(line) for pattern in failures):
                    print(f"{label} failure in {path}:{number}", file=sys.stderr)
                    return 1
    return 0


def consumer_logs(directory):
    # Consumers run in the background. A comparison can still succeed if
    # another feed delivered the rows or the consumer died after a write.
    paths = Path(directory).glob("cdc_*_consumer_stdout*.log")
    return check_output_files(paths, "Consumer", CONSUMER_FAILURE, RUNTIME_FAILURE)


def logs(directory):
    paths = Path(directory).glob("stdout*.log")
    return check_output_files(paths, "CDC runtime", RUNTIME_FAILURE) or consumer_logs(directory)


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
    # A local redo writer creates its directories before publishing any files.
    # Return a failed probe until there is something for the CLI to inspect.
    uri = urlsplit(storage)
    if uri.scheme == "file" and not uri.netloc and uri.path.startswith("/"):
        root = Path(unquote(uri.path))
        if not any(entry.is_file() for entry in root.rglob("*")):
            print(f"Waiting for the first local redo file before checking resolved ts against {checkpoint}")
            return 1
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
