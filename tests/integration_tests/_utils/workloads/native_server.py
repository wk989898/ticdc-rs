"""Start a local, isolated Go TiCDC server for comparison cases."""
import base64
from contextlib import contextmanager
import json
from pathlib import Path
import subprocess
from urllib.error import URLError
from urllib.request import Request, urlopen


def request(url, method="GET", body=None):
    data = None if body is None else json.dumps(body).encode()
    req = Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=10) as response:
        return json.loads(response.read() or "{}")


def metadata(case, kind, name, keyspace="default"):
    path = f"/tidb/cdc/default/{keyspace}/changefeed/{kind}/{name}".encode()
    if case.env["NEXT_GEN"] == "1":
        # The NextGen PD bundle does not expose the etcd HTTP gateway.
        value = subprocess.check_output(["etcdctl", "--endpoints", case.env["PD"],
                                         "get", path.decode(), "--print-value-only"], env=case.env)
        return json.loads(value)
    result = request(case.env["PD"] + "/v3/kv/range", "POST", {"key": base64.b64encode(path).decode()})
    return json.loads(base64.b64decode(result["kvs"][0]["value"]))


def ready(server, keyspace):
    try:
        request(server + f"/api/v2/changefeeds?keyspace={keyspace}")
        return True
    except (URLError, TimeoutError):
        return False


@contextmanager
def native_server(case, server, keyspace="default"):
    native = Path("/opt/bin/native-cdc")
    if not native.is_file():
        raise RuntimeError("Add the Go TiCDC new-architecture binary as native-cdc in --bin-dir")
    case.call(str(native), "version")
    with (case.work / "native.log").open("w") as log:
        go = subprocess.Popen([native, "server", "--pd", case.env["PD"], "--addr", "127.0.0.1:8300",
                               "--data-dir", case.work / "go", "--cluster-id", "default"],
                              env={**case.env, "TICDC_NEWARCH": "true"}, stdout=log, stderr=subprocess.STDOUT)
        try:
            case.wait_for(60, lambda: ready(server, keyspace), interval=1)
            yield go
        finally:
            if go.poll() is None:
                go.terminate()
            try:
                go.wait(timeout=40)
            except subprocess.TimeoutExpired:
                go.kill()
                go.wait()
                raise
    assert "Running TiCDC server in new architecture" in (case.work / "native.log").read_text()
