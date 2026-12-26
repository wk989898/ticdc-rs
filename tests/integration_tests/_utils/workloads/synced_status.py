"""Assertions shared by the normal and redo synced-status cases."""

import json
from pathlib import Path


def check_coordinator_shutdown(log):
    # The HTTP server deliberately outlives the write paths during PD loss.
    # A closed listener alone does not prove the elected tasks were drained.
    _, elected, term = log.read_bytes().rpartition(b"became coordinator")
    _, stopped, tail = term.partition(b"coordinator tasks stopped")
    if not elected or not stopped or b"server closed" not in tail:
        raise AssertionError("coordinator did not stop before server closure")
    if b"coordinator scheduling:" in tail:
        raise AssertionError("coordinator kept scheduling after shutdown")


def check_pd_loss(case, feed):
    host, port = case.env["CDC_HOST"], case.env["CDC_PORT"]
    pid = case.call("get_cdc_pid", host, port, capture=True)
    if not pid.isdecimal() or int(pid) <= 1:
        raise AssertionError(f"invalid capture PID {pid!r}")
    process = Path("/proc") / pid
    if not process.exists():
        raise AssertionError(f"capture {pid} exited before PD loss")
    case.kill_process_by_ports("[p]d-server", *(case.env[f"UP_PD_PORT_{i}"] for i in (1, 2, 3)))

    # Once fenced, the server keeps only failure diagnostics available for
    # up to 30 seconds. A cached "synced" value would be unsafe here.
    log = case.work / "cdc.log"
    case.wait_for(20, lambda: b"PD unavailable after local fence" in log.read_bytes(), interval=1)
    case.call("check_logs_contains", case.work, "stopping dispatcher manager write path")
    url = f"http://{host}:{port}/api/v2/changefeeds/{feed}"
    query = f"?keyspace={case.env['KEYSPACE_NAME']}"
    body, status = case.call(
        "curl", "-sS", "--max-time", 10, "-w", "\\n%{http_code}", url + "/synced" + query, capture=True,
    ).rsplit("\n", 1)
    result = json.loads(body)
    if (status != "500" or not isinstance(result, dict)
            or result.get("error_code") != "CDC:ErrPDEtcdAPIError" or "synced" in result):
        raise AssertionError(f"unexpected synced response after PD loss: HTTP {status} {body}")
    read = case.call(
        "curl", "-sS", "--max-time", 10, "-o", "/dev/null", "-w", "%{http_code}", url + query, capture=True,
    )
    if read != "503":
        raise AssertionError(f"fenced capture served a changefeed read with HTTP {read}")

    # Do not signal the capture. It must stop on its own before teardown.
    case.wait_for(45, lambda: not process.exists(), interval=1)
    case.call("check_logs_contains", case.work, "server closed")
    check_coordinator_shutdown(log)
    case.call("check_logs", case.work)
    print(f"PD loss fenced capture {pid}, synced HTTP {status}, feed HTTP {read}, exited without cleanup", flush=True)
