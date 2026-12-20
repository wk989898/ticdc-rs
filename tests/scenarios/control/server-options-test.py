#!/usr/bin/env python3
"""Live startup, logging and durable identity checks in a private PD container."""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid


def inside():
    work = Path("/work")
    processes = []
    logs = []
    checks = []
    result = {"completed": False, "checks": checks}

    def check(name, condition):
        assert condition, name
        checks.append(name)
        print("PASS", name, flush=True)

    def spawn(args, env=None):
        output = open(work / f"process-{len(processes)}.log", "w")
        logs.append(output)
        p = subprocess.Popen(args, stdout=output, stderr=output, env=env)
        processes.append(p)
        return p

    def stop(p):
        if p.poll() is None:
            p.terminate()
            try:
                p.wait(timeout=15)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(timeout=5)
        return p.returncode

    def request(path, method="GET", body=None, expected=200, timeout=2):
        req = urllib.request.Request("http://127.0.0.1:8320" + path, method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers={"Content-Type": "application/json"})
        try:
            response = urllib.request.urlopen(req, timeout=timeout)
        except urllib.error.HTTPError as error:
            response = error
        assert response.code == expected, (path, response.code, response.read())
        return json.load(response)

    def ready(p):
        for _ in range(150):
            assert p.poll() is None, ("server exited", p.returncode)
            try:
                # After PD restarts, the old capture's lease may still be
                # visible. Retry HTTP errors until the new coordinator is ready.
                with urllib.request.urlopen("http://127.0.0.1:8320/api/v2/health", timeout=2) as response:
                    return json.load(response)
            except (OSError, urllib.error.URLError):
                time.sleep(0.1)
        raise AssertionError("server readiness timeout")

    env = dict(os.environ, PD="http://127.0.0.1:1",
        UPSTREAM="mysql://root@127.0.0.1:1", DOWNSTREAM="mysql://root@127.0.0.1:2")
    base = ["/opt/ticdc-rs", "server", "--pd=http://127.0.0.1:2379"]
    state = work / "state"
    log_file = work / "nested/cdc.log"
    primary = ["--addr=0.0.0.0:8320", "--advertise-addr=cdc.example:9320",
        "--cluster-id=lab-blue", f"--data-dir={state}", f"--log-file={log_file}",
        "--log-level=DeBuG"]
    def start_pd():
        pd = spawn(["/opt/pd-server", "--name=options-pd",
            "--client-urls=http://127.0.0.1:2379",
            "--advertise-client-urls=http://127.0.0.1:2379",
            "--peer-urls=http://127.0.0.1:2380",
            "--advertise-peer-urls=http://127.0.0.1:2380",
            "--initial-cluster=options-pd=http://127.0.0.1:2380",
            f"--data-dir={work / 'pd'}", f"--config={work / 'pd.toml'}",
            f"--log-file={work / 'pd.log'}"])
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            assert pd.poll() is None, "PD exited"
            try:
                response = subprocess.run(["/opt/ticdc-rs", "cli", "tso", "query",
                    "--pd=http://127.0.0.1:2379"], capture_output=True, text=True, timeout=2)
                if response.returncode == 0 and response.stdout.strip().isdigit():
                    break
            except subprocess.TimeoutExpired:
                pass
            time.sleep(0.1)
        else:
            raise AssertionError("PD readiness timeout")
        # Overriding PD triggers TiDB endpoint discovery. This isolated test
        # never executes SQL, so provide the topology records in its private PD.
        for suffix, value in (("info", '{"status_port":10080}'), ("ttl", str(time.time_ns()))):
            key = f"/topology/tidb/127.0.0.1:4000/{suffix}"
            payload = {"key": base64.b64encode(key.encode()).decode(),
                       "value": base64.b64encode(value.encode()).decode()}
            req = urllib.request.Request("http://127.0.0.1:2379/v3/kv/put",
                data=json.dumps(payload).encode(), headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=5) as response:
                assert "header" in json.load(response)
        return pd

    try:
        (work / "pd.toml").write_text("[replication]\nmax-replicas = 1\n")
        pd = start_pd()
        server = spawn(base + primary, env)
        ready(server)
        capture = request("/api/v2/captures")["items"][0]
        manifest = json.loads((state / "changefeeds.json").read_text())
        check("explicit --pd overrides an unusable environment endpoint",
            manifest["binding"]["cluster_id"] > 0)
        check("native address and identity flags drive captures and persistent binding",
            capture["cluster_id"] == manifest["binding"]["cdc_cluster_id"] == "lab-blue"
            and capture["address"] == "cdc.example:9320"
            and capture["id"] != manifest["controller_id"])
        stop(pd)
        # Once fenced, the server keeps HTTP diagnostics available for up to 30s.
        check("PD loss fences the controller", server.wait(timeout=45) == 1)
        check("debug/info/warn application records go to the configured log file",
            all(level in log_file.read_text() for level in (" DEBUG ", " INFO ", " WARN ")))
        pd = start_pd()
        server=spawn(base+primary,env);ready(server)
        check("recovery keeps the durable namespace while changing process identity",
            request("/api/v2/captures")["items"][0]["id"]!=capture["id"]
            and json.loads((state/"changefeeds.json").read_text())["controller_id"]==manifest["controller_id"])
        check("native startup terminates gracefully", stop(server) == 0)

        # Keep the same directory, changing only transport/logging options.
        start = log_file.stat().st_size
        restart = ["/opt/ticdc-rs", "server", "--pd", "http://127.0.0.1:2379",
            "--listen", "127.0.0.1:8320", "--cluster-id", "lab-blue",
            "--data-dir", str(state), "--log-file", str(log_file), "--log-level", "error"]
        server = spawn(restart, env)
        ready(server)
        again = request("/api/v2/captures")["items"][0]
        check("restart creates a native capture identity and the --listen alias remains usable",
            again["id"] != capture["id"] and again["address"] == "127.0.0.1:8320")
        check("error logging suppresses startup debug/info and request warnings",
            log_file.stat().st_size == start)
        locked = subprocess.run(base + ["--addr=127.0.0.1:8321", "--cluster-id=lab-blue",
            f"--data-dir={state}", f"--log-file={log_file}", "--log-level=error"],
            env=env, capture_output=True, text=True, timeout=15)
        suffix = log_file.read_text()[start:]
        check("log files append across restarts and include fatal startup errors",
            locked.returncode != 0 and " ERROR " in suffix and
            "another server owns" in suffix and " INFO " not in suffix and " DEBUG " not in suffix)
        check("restarted server terminates gracefully", stop(server) == 0)

        before = (state / "changefeeds.json").read_bytes()
        different = subprocess.run(base + ["--addr=127.0.0.1:8320", "--cluster-id=lab-red",
            f"--data-dir={state}"], env=env, capture_output=True, text=True, timeout=15)
        check("a different CDC cluster ID cannot reuse or overwrite the manifest",
            different.returncode != 0 and "data directory belongs to different" in different.stderr
            and before == (state / "changefeeds.json").read_bytes())

        legacy = work / "legacy"
        options = base + ["--addr=127.0.0.1:8320", f"--data-dir={legacy}"]
        server = spawn(options, env)
        ready(server)
        legacy_capture = request("/api/v2/captures")["items"][0]
        check("omitted cluster ID retains the native default",
            legacy_capture["cluster_id"] == "default")
        stop(server)
        old = json.loads((legacy / "changefeeds.json").read_text())
        del old["binding"]["cdc_cluster_id"]
        (legacy / "changefeeds.json").write_text(json.dumps(old))
        server = spawn(options, env)
        ready(server)
        check("manifests written before CDC cluster binding remain readable",
            request("/api/v2/captures")["items"][0]["id"] != legacy_capture["id"]
            and json.loads((legacy / "changefeeds.json").read_text())["binding"]["cdc_cluster_id"] == "default")
        stop(server)

        negative = [
            ["--cluster-id=owner"], ["--cluster-id=a_b"], ["--cluster-id=a--b"],
            ["--log-level=trace"], ["--pd=https://127.0.0.1:2379"],
            ["--pd=http://127.0.0.1:2379,http://127.0.0.1:2389"],
            ["--addr="],
            ["--addr=0.0.0.0:8320"], ["--config=unsupported.toml"], ["--addr"],
        ]
        for options in negative:
            response = subprocess.run(base + options, env=env, capture_output=True, text=True, timeout=10)
            check("unsupported or invalid startup is rejected: " + " ".join(options),
                response.returncode != 0 and not response.stdout)
        for flag in ("--newarch", "--newarch=true", "--newarch=false", "-x"):
            response = subprocess.run(base + [flag, "--help"], env=env,
                capture_output=True, text=True, timeout=10)
            key = flag.split("=")[0]
            check("removed architecture option is rejected: " + flag,
                response.returncode != 0 and f"unsupported option {key} for server" in response.stderr)
        result["completed"] = True
    except BaseException as error:
        result["error"] = str(error)
        raise
    finally:
        for p in reversed(processes):
            stop(p)
        for output in logs:
            output.close()
        result["process_exit_codes"] = [p.returncode for p in processes]
        result["owned_processes_stopped"] = all(p.poll() is not None for p in processes)
        (work / "verification.json").write_text(json.dumps(result, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--pd-binary", type=Path, help="PD executable (also available via UPSTREAM_BIN_DIR)")
    parser.add_argument("--image", default=os.environ.get("TICDC_TEST_IMAGE", "ticdc-rs-integration-tests:local"))
    args = parser.parse_args()
    if args.inside:
        return inside()
    root = Path(__file__).resolve().parents[3]
    if args.binary is None:
        args.binary = root / "target/debug/ticdc-rs"
    if args.pd_binary is None:
        sys.path.insert(0, str(root / "scripts"))
        from services import upstream
        args.pd_binary = upstream.bundle_dir() / "pd-server"
    pd_binary = args.pd_binary.resolve()
    if not pd_binary.is_file() or not os.access(pd_binary, os.X_OK):
        parser.error(f"missing executable: {pd_binary}")
    out = Path(tempfile.mkdtemp(prefix="server-options-", dir=root / "target"))
    name = "ticdc-rs-server-options-" + uuid.uuid4().hex[:12]
    image = subprocess.check_output(["docker", "image", "inspect", args.image,
        "--format", "{{.Id}}"], text=True).strip()
    command = ["docker", "run", "--init", "--name", name, "--cpus=2", "--memory=2g",
        "--mount", f"type=bind,src={args.binary.resolve(strict=True)},dst=/opt/ticdc-rs,readonly",
        "--mount", f"type=bind,src={pd_binary},dst=/opt/pd-server,readonly",
        "--mount", f"type=bind,src={Path(__file__).resolve()},dst=/opt/test.py,readonly",
        "--mount", f"type=bind,src={out},dst=/work",
        "--entrypoint", "/usr/bin/python3", image, "/opt/test.py", "--inside"]
    print("Logs:", out, flush=True)
    exit_code = 1
    try:
        with (out / "runner.log").open("w") as output:
            exit_code = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT,
                timeout=240, check=False).returncode
    finally:
        cleanup = subprocess.run(["docker", "rm", "-f", name], capture_output=True, text=True)
        remaining = subprocess.check_output(["docker", "ps", "-aq", "--filter", f"name=^{name}$"], text=True)
        receipt = out / "verification.json"
        data = json.loads(receipt.read_text()) if receipt.exists() else {"completed": False}
        data.update({"container": name, "container_removed": cleanup.returncode == 0 and not remaining.strip(),
            "exit_code": exit_code, "image_id": image,
            "binary_sha256": hashlib.sha256(args.binary.read_bytes()).hexdigest()})
        receipt.write_text(json.dumps(data, indent=2) + "\n")
    print("Receipt:", receipt, flush=True)
    if exit_code or not data["container_removed"]:
        raise SystemExit(exit_code or 1)


if __name__ == "__main__":
    main()
