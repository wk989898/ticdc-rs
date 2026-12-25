"""Fixture lifecycle for the local single-table Rust CDC integration tests."""

import base64
import difflib
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[3]


class StreamFixture:
    def __init__(
        self, name, logical, batch_size, *, mysql_flag=None, mysql=False, raw=False, utf8=True, workdir=None
    ):
        offset = int(os.environ.get("PORT_OFFSET") or 0)
        self.mysql = mysql or bool(mysql_flag and os.environ.get(mysql_flag) == "1")
        self.label = "MySQL" if self.mysql else "TiDB"
        down_port = (13306 if self.mysql else 4001) + offset
        password = "ticdc-rs-demo" if self.mysql else ""
        self.up_port = 4000 + offset
        self.down_port = down_port
        self.password = password
        auth = f"root:{password}" if mysql or mysql_flag else "root"
        self.env = os.environ | {
            "UPSTREAM": f"mysql://root@127.0.0.1:{self.up_port}",
            "DOWNSTREAM": f"mysql://{auth}@127.0.0.1:{down_port}",
            "PD": f"http://127.0.0.1:{2379 + offset}",
            "STATUS": f"http://127.0.0.1:{10080 + offset}",
        }
        if workdir is None:
            log_parent = ROOT / ".demo"
            log_parent.mkdir(exist_ok=True)
            workdir = Path(tempfile.mkdtemp(prefix=f"{name}.", dir=log_parent))
        self.work = workdir
        self.log = self.work / "cdc.log"
        self.logical = logical
        self.batch_size = batch_size
        self.raw = raw
        self.utf8 = utf8
        self.process = None
        self.locks = []

    def __enter__(self):
        self.signals = {sig: signal.signal(sig, self.interrupt) for sig in (signal.SIGINT, signal.SIGTERM)}
        return self

    def __exit__(self, *_):
        try:
            self.stop()
            for process, connection_id in list(self.locks):
                self.release(process, connection_id)
        finally:
            for sig, handler in self.signals.items():
                signal.signal(sig, handler)

    @staticmethod
    def interrupt(signum, _frame):
        raise SystemExit(128 + signum)

    def sql_command(self, downstream):
        port = self.down_port if downstream else self.up_port
        command = ["mysql", "--protocol=tcp", "-h127.0.0.1", f"-P{port}", "-uroot", "-NB"]
        if self.utf8:
            command.append("--default-character-set=utf8mb4")
        if self.raw:
            command.append("--raw")
        env = self.env | {"MYSQL_PWD": self.password if downstream else ""}
        return command, env

    def sql(self, query, *, downstream, check=True, from_file=False):
        command, env = self.sql_command(downstream)
        completed = subprocess.run(
            command if from_file else [*command, "-e", query],
            input=query.encode() if from_file else None,
            cwd=ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if completed.returncode and check:
            raise AssertionError(completed.stderr.decode(errors="replace").strip())
        return completed

    def up(self, query, *, check=True, from_file=False):
        return (
            self.sql(query, downstream=False, check=check, from_file=from_file).stdout.decode().rstrip("\n")
        )

    def down(self, query, *, check=True, from_file=False):
        return self.sql(query, downstream=True, check=check, from_file=from_file).stdout.decode().rstrip("\n")

    def start(self, snapshot=1):
        assert self.process is None
        env = self.env | {"TABLE": self.logical}
        if self.batch_size is not None:
            env.update(SNAPSHOT=str(snapshot), SNAPSHOT_BATCH_SIZE=str(self.batch_size))
        with self.log.open("ab") as output:
            self.process = subprocess.Popen(
                [ROOT / "target/debug/ticdc-rs"],
                cwd=ROOT,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=subprocess.STDOUT,
            )
        return self.process

    def stop(self):
        if self.process is not None:
            if self.process.poll() is None:
                self.process.kill()
            self.process.wait()
            self.process = None

    def fail(self, reason):
        if self.log.exists():
            print(self.log.read_text(errors="replace"), file=sys.stderr, end="")
        raise AssertionError(f"{reason} (logs: {self.work})")

    def alive(self):
        if self.process is None or self.process.poll() is not None:
            self.fail("CDC exited unexpectedly")

    def expect_failure(self, reason, *, timeout=10):
        assert self.process is not None
        try:
            status = self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.fail(f"{reason}: CDC kept running")
        self.process = None
        if status == 0:
            self.fail(f"{reason}: CDC exited successfully")

    def log_contains(self, pattern):
        if not re.search(pattern, self.log.read_text(errors="replace")):
            self.fail(f"CDC log is missing {pattern!r}")

    def where_feed(self):
        return f"WHERE SUBSTRING_INDEX(CAST(feed AS CHAR),':',-1)='{self.logical}'"

    def checkpoint(self, from_snapshot=True):
        # Match standalone::Standalone::open. The SQL timestamp can remain
        # at the last schema barrier for the entire incremental test.
        row = self.down(
            "SELECT CAST(c.feed AS CHAR), c.ts, s.ts, i.token FROM tidb_cdc.checkpoints c "
            "LEFT JOIN tidb_cdc.snapshots s USING(feed) CROSS JOIN tidb_cdc.sink_identity i "
            + self.where_feed() + (" AND s.done=1" if from_snapshot else ""),
            check=False,
        )
        if not row:
            return 0
        feed, barrier, baseline, token = row.split("\t")
        identity = [feed, list(uuid.UUID(token).bytes), None if baseline == "NULL" else int(baseline)]
        encoded = json.dumps(identity, separators=(",", ":"), ensure_ascii=False).encode()
        key = "/tidb/ticdc-rs/standalone/" + hashlib.sha256(encoded).hexdigest()
        request = urllib.request.Request(
            self.env["PD"] + "/v3/kv/range",
            data=json.dumps({"key": base64.b64encode(key.encode()).decode()}).encode(),
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(request, timeout=5) as response:
            records = json.load(response).get("kvs", [])
        saved = int(base64.b64decode(records[0]["value"])) if records else 0
        return max(int(barrier), saved)

    def observe_partial_snapshot(self, maximum):
        for _ in range(1000):
            self.alive()
            copied = self.down(
                f"SELECT rows_copied FROM tidb_cdc.snapshots {self.where_feed()} AND done=0",
                check=False,
            )
            if copied.isdecimal() and 0 < int(copied) < maximum:
                return
            time.sleep(0.02)
        self.fail("did not observe a partial snapshot")

    def compare(
        self,
        query,
        description,
        *,
        barrier=False,
        from_snapshot=True,
        compare=None,
        pending=False,
        attempts=120,
        interval=0.5,
        label=True,
    ):
        if barrier:
            target = int(self.up("BEGIN; SELECT @@tidb_current_ts; ROLLBACK"))
        for _ in range(attempts):
            self.alive()
            if barrier:
                if self.checkpoint(from_snapshot) < target:
                    time.sleep(interval)
                    continue
            expected = self.sql(query, downstream=False).stdout
            result = self.sql(query, downstream=True, check=False)
            actual = result.stdout
            (self.work / "expected.tsv").write_bytes(expected)
            (self.work / "actual.tsv").write_bytes(actual)
            (self.work / "query-error.log").write_bytes(result.stderr)
            if result.returncode == 0:
                same = compare(expected, actual) if compare else expected == actual
                if same and (not pending or self.down("SELECT COUNT(*) FROM tidb_cdc.pending_ddl") == "0"):
                    print(f"PASS: {self.label + ' ' if label else ''}{description}", flush=True)
                    return
            if barrier and from_snapshot:
                break
            time.sleep(interval)
        expected = self.work / "expected.tsv"
        actual = self.work / "actual.tsv"
        if expected.exists() and actual.exists():
            difference = difflib.unified_diff(
                expected.read_text().splitlines(),
                actual.read_text().splitlines(),
                str(expected),
                str(actual),
                lineterm="",
            )
            for index, line in enumerate(difference):
                if index >= 50:
                    break
                print(line, file=sys.stderr)
        self.fail(description)

    def hold(self, query, log_name, *, attempts=100, interval=0.1, waiting_for="SELECT SLEEP(120)"):
        command, env = self.sql_command(True)
        log = self.work / log_name
        with log.open("wb") as output:
            process = subprocess.Popen(
                [*command, "--unbuffered", "-e", f"SELECT CONNECTION_ID(); {query}"],
                cwd=ROOT,
                env=env,
                stdout=output,
                stderr=subprocess.STDOUT,
            )
        connection_id = None
        try:
            for _ in range(attempts):
                first_line = log.read_text(errors="replace").partition("\n")[0]
                if first_line.isdecimal():
                    connection_id = int(first_line)
                    if (
                        self.down(
                            f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={connection_id} "
                            f"AND INFO='{waiting_for}'"
                        )
                        == "1"
                    ):
                        self.locks.append((process, connection_id))
                        return process, connection_id
                if process.poll() is not None:
                    break
                time.sleep(interval)
            self.fail(f"MySQL session did not reach {waiting_for!r} (see {log})")
        except BaseException:
            self.release(process, connection_id)
            raise

    def release(self, process, connection_id):
        try:
            if connection_id is not None and process.poll() is None:
                self.down(f"KILL CONNECTION {connection_id}", check=False)
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        finally:
            entry = (process, connection_id)
            if entry in self.locks:
                self.locks.remove(entry)

    def crash_ddl(self, ddl, visible, description, *, query):
        table_lock = self.hold(f"LOCK TABLES {self.logical} READ; SELECT SLEEP(120)", "table-lock.log")
        self.up(ddl)
        for _ in range(100):
            pending = self.down(f"SELECT ts FROM tidb_cdc.pending_ddl {self.where_feed()}")
            if pending.isdecimal():
                break
            self.alive()
            time.sleep(0.1)
        assert pending.isdecimal(), "DDL did not reach its pending checkpoint"
        checkpoint_lock = self.hold(
            f"BEGIN; SELECT ts FROM tidb_cdc.checkpoints {self.where_feed()} FOR UPDATE; SELECT SLEEP(120); ROLLBACK",
            "checkpoint-lock.log",
        )
        self.release(*table_lock)
        for _ in range(100):
            if self.down(visible) == "1":
                break
            self.alive()
            time.sleep(0.1)
        assert self.down(visible) == "1", "downstream DDL did not commit"
        self.stop()
        self.release(*checkpoint_lock)
        assert self.down(f"SELECT ts FROM tidb_cdc.checkpoints {self.where_feed()}") == str(int(pending) - 1)
        assert self.down(f"SELECT ts FROM tidb_cdc.pending_ddl {self.where_feed()}") == pending
        self.start()
        self.compare(query, f"{description} commit/checkpoint crash recovery", barrier=True, attempts=160)
        assert self.down(f"SELECT COUNT(*) FROM tidb_cdc.pending_ddl {self.where_feed()}") == "0"
