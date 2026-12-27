"""Python fixture orchestration over the suite's shared service utilities."""

from contextlib import ExitStack, contextmanager
from glob import glob
import json
from multiprocessing import get_context
from multiprocessing.connection import wait as wait_for_workers
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time
import uuid


WORKLOADS = Path(__file__).resolve().parent
UTILS = WORKLOADS.parent
TESTS = UTILS.parents[1]


class Case:
    def __init__(self, path, *, name=None):
        self.directory = Path(path).resolve().parent
        self.name = name or self.directory.name
        self.sink = sys.argv[1]
        if self.sink not in {"mysql", "kafka", "pulsar", "storage"}:
            raise ValueError(f"unsupported sink {self.sink!r}")
        self.binary = os.environ.get("CDC_BINARY", "ticdc-rs")
        self.work = Path(os.environ["OUT_DIR"]) / self.name
        output = subprocess.check_output(
            ["bash", "-c", 'source "$1"; env -0', "fixture-defaults", str(UTILS / "test_prepare")])
        self.env = dict(os.fsdecode(entry).split("=", 1) for entry in output.split(b"\0") if entry)
        self.children = []
        self.workers = []
        self.cwd = TESTS.parent
        self.cleanup = None
        self.env.update(TEST_NAME=self.name, CDC_BINARY=self.binary,
                        PATH=f"{UTILS}:{self.env['PATH']}")

    def __enter__(self):
        self.reset_workdir()
        return self

    def reset_workdir(self):
        if self.work.exists():
            shutil.rmtree(self.work)
        self.work.mkdir(parents=True)

    def __exit__(self, exception_type, _exception, _traceback):
        try:
            if self.cleanup is None:
                self.call("stop_test", self.work, check=exception_type is None)
            else:
                self.cleanup()
        finally:
            for worker in self.workers:
                if worker.is_alive():
                    worker.terminate()
            for worker in self.workers:
                worker.join(timeout=3)
                if worker.is_alive():
                    worker.kill()
                    worker.join()
            for process in self.children:
                if process.poll() is None:
                    process.terminate()
            for process in self.children:
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
        # Some fixtures stop workers themselves with TERM or KILL and never
        # call wait(). An uncaught exception in such a worker must fail the case.
        if exception_type is None:
            for worker in self.workers:
                if worker.exitcode not in (0, -signal.SIGTERM, -signal.SIGKILL):
                    raise RuntimeError(f"fixture worker {worker.name} exited with {worker.exitcode}")

    def call(self, name, *arguments, capture=False, check=True):
        process = subprocess.run([name, *map(str, arguments)], env=self.env, cwd=self.cwd,
                                 stdout=subprocess.PIPE if capture else None,
                                 text=True, check=check)
        return process.stdout.strip() if capture else process.returncode

    def glob(self, pattern):
        return sorted(glob(pattern, root_dir=self.cwd)) or [pattern]

    def result(self, *arguments):
        return subprocess.run(list(map(str, arguments)), cwd=self.cwd, env=self.env,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

    def cdc_json(self, executable, *arguments):
        output = self.call(executable, *arguments, capture=True)
        return json.loads(output)

    def pipeline(self, commands, *, cwd=None, capture=False, check=True, pipefail=False):
        """Connect fixture tools directly, including redirection and environment overlays."""
        with ExitStack() as stack:
            previous = None
            processes = []
            try:
                for index, entry in enumerate(commands):
                    arguments, options = entry
                    target, mode = options.get("output", (None, None))
                    next_process = index + 1 < len(commands)
                    output = sys.stderr if target == "/dev/stderr" else stack.enter_context(open(target, mode)) if target else (
                        subprocess.PIPE if next_process or capture else None)
                    source = options.get("input")
                    if source:
                        source = stack.enter_context(open(source, "rb"))
                    elif previous is not None:
                        source = previous.stdout
                    stderr = options.get("stderr")
                    if isinstance(stderr, (str, Path)):
                        stderr = stack.enter_context(open(stderr, "ab"))
                    process = subprocess.Popen(list(map(str, arguments)), cwd=cwd or self.cwd,
                                               env=self.env | options.get("env", {}),
                                               stdin=source, stdout=output, stderr=stderr)
                    if previous is not None and previous.stdout is not None:
                        previous.stdout.close()
                    processes.append(process)
                    previous = process
                stdout, _ = processes[-1].communicate()
                for process in reversed(processes[:-1]):
                    process.wait()
                final = processes[-1]
                if pipefail:
                    final = next((process for process in reversed(processes) if process.returncode), final)
                if check and final.returncode:
                    raise subprocess.CalledProcessError(final.returncode, final.args, stdout)
                return stdout.decode(errors="replace").rstrip("\n") if capture and stdout is not None else (
                    "" if capture else final.returncode)
            finally:
                for process in processes:
                    if process.poll() is None:
                        process.kill()
                        process.wait()

    def spawn(self, arguments, options=None, *, cwd=None):
        options = options or {}
        with ExitStack() as stack:
            target, mode = options.get("output", (None, None))

            output = sys.stderr if target == "/dev/stderr" else stack.enter_context(open(target, mode)) if target else None
            source = options.get("input")
            source = stack.enter_context(open(source, "rb")) if source else subprocess.DEVNULL
            stderr = options.get("stderr")
            if isinstance(stderr, (str, Path)):
                stderr = stack.enter_context(open(stderr, "ab"))
            process = subprocess.Popen(list(map(str, arguments)), cwd=cwd or self.cwd,
                                       env=self.env | options.get("env", {}),
                                       stdin=source, stdout=output, stderr=stderr)
        self.children.append(process)
        return process

    @contextmanager
    def minio(self):
        """Run MinIO after cluster startup and reap it before stop_test calls killall -w."""
        endpoint = "127.0.0.1:24927"
        self.env.update(MINIO_BROWSER="off", S3_ENDPOINT=endpoint,
                        AWS_ACCESS_KEY_ID=self.env["MINIO_ACCESS_KEY"],
                        AWS_SECRET_ACCESS_KEY=self.env["MINIO_SECRET_KEY"])
        server = self.spawn(("bin/minio", "server", "--address", endpoint, self.work / "s3"))
        try:
            self.call("check_minio", endpoint)
            self.call("s3cmd", f"--access_key={self.env['MINIO_ACCESS_KEY']}",
                      f"--secret_key={self.env['MINIO_SECRET_KEY']}", f"--host={endpoint}",
                      f"--host-bucket={endpoint}", "--no-ssl", "mb", "s3://logbucket")
            yield
        finally:
            server.terminate()
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()

    def background(self, workload, *arguments):
        worker = get_context("fork").Process(target=workload, args=arguments)
        worker.start()
        self.workers.append(worker)
        return worker

    def run_workers_for(self, seconds, *jobs):
        """Require every continuous workload to stay alive for the full interval."""
        workers = []
        try:
            for job in jobs:
                workers.append(self.background(*job))
            exited = wait_for_workers([worker.sentinel for worker in workers], timeout=seconds)
        finally:
            # A kill by PID can succeed for a zombie. Join each worker and
            # distinguish our scheduled shutdown from an earlier SQL failure.
            for worker in workers:
                if worker.is_alive():
                    worker.kill()
            for worker in workers:
                worker.join()
        for worker, job in zip(workers, jobs):
            if worker.sentinel in exited or worker.exitcode != -signal.SIGKILL:
                raise RuntimeError(f"{job[0].__name__}{job[1:]} exited early with status {worker.exitcode}")
        print(f"Ran {len(workers)} background workers for {seconds} seconds", flush=True)

    def write_security_config(self, *, tls_dir=None, require_user=False):
        lines = ["[security]"]
        if tls_dir:
            lines.extend([f'ca-path = "{tls_dir}/ca.pem"', f'cert-path = "{tls_dir}/server.pem"',
                          f'key-path = "{tls_dir}/server-key.pem"', 'cert-allowed-cn = ["fake_cn"]'])
        if require_user:
            lines.extend(["client-user-required = true", 'client-allowed-user = ["ticdc"]'])
        (self.work / "server.toml").write_text("\n".join(lines) + "\n")

    def server(self, *options):
        self.call("run_cdc_server", "--workdir", self.work, "--binary", self.binary, *options)

    def sql(self, query, side="UP"):
        self.call("run_sql", query, self.env[f"{side}_TIDB_HOST"], self.env[f"{side}_TIDB_PORT"])

    def sql_file(self, name, side="UP"):
        self.call("run_sql_file", self.directory / name,
                  self.env[f"{side}_TIDB_HOST"], self.env[f"{side}_TIDB_PORT"])

    def start_consumer(self, uri, *, kafka_uri=None, config="", schema_registry=""):
        if self.sink == "kafka":
            self.call("run_kafka_consumer", self.work, kafka_uri or uri, config, schema_registry)
        elif self.sink == "storage":
            self.call("run_storage_consumer", self.work, uri, config, "")
        elif self.sink == "pulsar":
            self.call("run_pulsar_consumer", "--upstream-uri", uri, *(("--config", config) if config else ()))

    def kill_process_by_ports(self, process_pattern, *ports):
        port_pattern = "|".join(port for port in ports if port)
        if not port_pattern:
            return
        self.pipeline(
            [
                (("ps", "aux"), {}),
                (("grep", process_pattern), {}),
                (("grep", "-E", port_pattern), {}),
                (("awk", "{print $2}"), {}),
                (("xargs", "-I{}", "kill", "-9", "{}"), {}),
            ],
            check=False,
        )

    def capture_keys(self, pd_addr):
        # The capture list API is unavailable after the last server exits.
        # Check the lease-backed registrations directly, including their removal.
        return self.call(
            "etcdctl", f"--endpoints={pd_addr}", "get", "--prefix", "--keys-only",
            "/tidb/cdc/default/__cdc_meta__/capture/", capture=True,
        ).split()

    def timestamp(self):
        return self.call("run_cdc_cli_tso_query", self.env["UP_PD_HOST_1"], self.env["UP_PD_PORT_1"], capture=True)

    def ycsb(self, action, config, database):
        self.workload("ycsb.py", action, "-P", config, "-p", f"mysql.host={self.env['UP_TIDB_HOST']}",
                      "-p", f"mysql.port={self.env['UP_TIDB_PORT']}", "-p", "mysql.user=root", "-p", f"mysql.db={database}")

    def open_replication(self, topic_prefix, mysql, *, timestamp=None, consumer_config="",
                         versioned=True, max_bytes=10485760, retry=False, feed_id=None, changefeed_config=None,
                         consumer_use_sink_uri=False, target_ts=None):
        topic = f"{topic_prefix}-{uuid.uuid4().hex[:8]}"
        kafka = f"kafka://127.0.0.1:9092/{topic}?protocol=open-protocol&partition-num=4"
        if max_bytes is not None:
            kafka += f"&max-message-bytes={max_bytes}"
        version = self.env["KAFKA_VERSION"]
        kafka_sink = f"{kafka}&kafka-version={version}" if versioned else kafka
        storage = f"file://{self.work}/storage_test/{topic}?protocol=canal-json&enable-tidb-extension=true"
        pulsar = f"pulsar://127.0.0.1:6650/{topic}?protocol=canal-json&enable-tidb-extension=true"
        uri = {"mysql": mysql, "kafka": kafka_sink,
               "pulsar": pulsar, "storage": storage}[self.sink]
        if self.sink == "pulsar":
            self.call("run_pulsar_cluster", self.work, "normal")
        start = [] if timestamp is None else [f"--start-ts={timestamp}"]
        command = ["cdc_cli_changefeed", "create", *start, f"--sink-uri={uri}"]
        if target_ts is not None:
            command.append(f"--target-ts={target_ts}")
        if changefeed_config is not None:
            command.append(f"--config={changefeed_config}")
        if feed_id is not None:
            command += ["-c", feed_id]
        if retry:
            self.call("do_retry", 5, 3, *command)
        else:
            self.call(*command)
        consumer_uri = kafka_sink if consumer_use_sink_uri else f"{kafka}&version={version}" if versioned else kafka
        self.start_consumer(uri, kafka_uri=consumer_uri,
                            config=consumer_config if self.sink in {"storage", "pulsar"} or changefeed_config is not None else "")
        return uri

    def start_open_replication(self, topic_prefix, mysql):
        self.call("start_tidb_cluster", "--workdir", self.work)
        timestamp = self.timestamp()
        self.server()
        self.open_replication(topic_prefix, mysql, timestamp=timestamp)

    def workload(self, name, *arguments, log=None):
        command = [sys.executable, "-B", str(WORKLOADS / name), *map(str, arguments)]
        if log is None:
            subprocess.run(command, env=self.env, cwd=self.directory, check=True)
            return
        with (self.work / log).open("w") as output, subprocess.Popen(
                command, env=self.env, cwd=self.directory, stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT, text=True) as process:
            for line in process.stdout:
                output.write(line)
                print(line, end="", flush=True)
            if process.wait() != 0:
                raise subprocess.CalledProcessError(process.returncode, command)

    def compare(self, config, *options):
        self.call("check_sync_diff", self.work, self.directory / config, *options)

    def downstream_table(self, table, *options):
        self.call("check_table_exists", table, self.env["DOWN_TIDB_HOST"], self.env["DOWN_TIDB_PORT"], *options)

    def retry(self, attempts, name, *arguments):
        for trial in range(1, attempts + 1):
            if self.call(name, *arguments, check=False) == 0:
                return
            if trial < attempts:
                time.sleep(2 * trial)
        raise RuntimeError(f"{name} failed after {attempts} attempts")

    def wait_for(self, attempts, predicate, *, interval=None):
        last_error = None
        for trial in range(1, attempts + 1):
            try:
                if predicate():
                    return
            except subprocess.CalledProcessError as error:
                last_error = error
            if trial < attempts:
                time.sleep(2 * trial if interval is None else interval)
        raise AssertionError(f"condition failed after {attempts} attempts") from last_error

    def wait(self, *pids, check=True):
        wanted = {int(pid) for pid in pids}
        processes = [process for process in self.children if not wanted or process.pid in wanted]
        for worker in self.workers:
            if not wanted or worker.pid in wanted:
                worker.join()
                if check and worker.exitcode:
                    raise RuntimeError(f"fixture worker {worker.name} exited with {worker.exitcode}")
        for process in processes:
            if process.wait() != 0 and check:
                raise subprocess.CalledProcessError(process.returncode, process.args)

    def skip(self, reason):
        print(f"skip {self.name}: {reason}", flush=True)
        raise SystemExit(0)

    def success(self):
        print(f"[{time.strftime('%c')}] <<<<<< run test case {self.name} success! >>>>>>", flush=True)

    def finish(self, *, check_logs=True):
        self.call("cleanup_process", self.binary)
        if check_logs:
            self.call("check_logs", self.work)
        self.success()
