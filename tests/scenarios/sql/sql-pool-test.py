#!/usr/bin/env python3
"""Verify the Rust DML pool over real observed SQL sessions."""
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys

import control_test as c
import shared_sql_target as target
from sql_pool_audit import audit_wire


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def run():
    binary = Path(os.environ["SQL_POOL_TEST_BINARY"]).resolve()
    digest = os.environ["SQL_POOL_TEST_SHA256"]
    assert sha(binary) == digest
    receipt = dict(completed=False, backend=c.label, rust_test_binary=dict(path=str(binary), sha256=digest))
    proxy = None
    control, wire, proof = (c.run / name for name in ("control.json", "wire.jsonl", "rust.json"))
    try:
        target.start()
        port = 17120 + c.offset
        with socket.socket() as sock:
            assert sock.connect_ex(("127.0.0.1", port)) != 0
        observer = c.root / "tests/scenarios/support/sql_pool_proxy.py"
        with (c.run / "proxy.log").open("w") as log:
            proxy = subprocess.Popen([sys.executable, str(observer), str(port), str(c.down_port),
                                      str(control), str(wire)], stdout=log, stderr=log)
            try:
                c.wait(lambda: proxy.poll() is None and wire.exists() and "listening" in wire.read_text(), "pool observer")
                uri = f'mysql://root:{"ticdc-rs-demo" if c.is_mysql else ""}@127.0.0.1:{port}'
                env = dict(os.environ, SQL_POOL_TARGET=uri, SQL_POOL_CONTROL=str(control), SQL_POOL_PROOF=str(proof))
                command = [str(binary), "--ignored", "--exact", "sql_pool::tests::real_native_statement_lifetimes",
                           "--nocapture", "--test-threads=1"]
                output = c.run / "rust.log"
                with output.open("w") as stream:
                    result = subprocess.run(command, env=env, stdout=stream, stderr=stream, timeout=600)
                receipt["attempt"] = dict(command=command, exit_code=result.returncode, log=str(output))
                assert result.returncode == 0 and "1 passed; 0 failed; 0 ignored" in output.read_text(), output
            finally:
                if proxy.poll() is None:
                    proxy.terminate()
                    try:
                        proxy.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        proxy.kill()
                        proxy.wait(timeout=10)
        value = json.loads(proof.read_text())
        assert value["completed"] and len(value["proofs"]) == 7 and value["committed_rows"] == 6
        events = [json.loads(line) for line in wire.read_text().splitlines()]
        findings = audit_wire(value, events, require_config=False)
        assert value["binding_guards"]["committed_guard_rows"] == 1
        assert all(v is True for k, v in value["binding_guards"].items() if k != "committed_guard_rows")
        metadata = [v for v in events if v["kind"] == "request" and "pool-metadata_params" in v["sql"]]
        assert len(metadata) == 1 and metadata[0]["command"] == 3, metadata
        for marker, expected in (("pool-binding_guards", (1, 1, 1)), ("pool-binding_abort", (1, 0, 0)),
                                 ("pool-replacement", (2, 2, 1))):
            commands = [v["command"] for v in events if v["kind"] == "request" and marker in v["sql"]]
            assert tuple(commands.count(command) for command in (22, 23, 25)) == expected, (marker, commands)
        assert sha(binary) == digest
        receipt.update(completed=True, findings=findings, binding_guards=value["binding_guards"],
                       proof=dict(path=str(proof), sha256=sha(proof)), wire=dict(path=str(wire), sha256=sha(wire)),
                       observer=dict(path=str(observer), sha256=sha(observer)))
        print(f"PASS: {c.label}: 7 real statement and pool lifecycles", flush=True)
    finally:
        target.stop()
        receipt["owned_processes_stopped"] = (proxy is None or proxy.poll() is not None) and target.proc is None and target.cid is None
        (c.run / "verification.json").write_text(json.dumps(receipt, indent=2) + "\n")
        print("Receipt", c.run / "verification.json", flush=True)


if __name__ == "__main__":
    run()
