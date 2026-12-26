#!/usr/bin/env python3
"""Verify or run the local integration suite."""
import argparse
import ast
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

from services import debezium_services, upstream

ROOT = Path(__file__).resolve().parent.parent
WORKLOADS = ROOT / "tests/integration_tests/_utils/workloads"
IMAGE = os.environ.get("TICDC_TEST_IMAGE", "ticdc-rs-integration-tests:local")
KAFKA_MESSAGE_MAX_BYTES = 11 * 1024 * 1024


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def build_source_digest():
    sources = [ROOT / name for name in ("Cargo.toml", "Cargo.lock", "build.rs")]
    for name in ("src", "proto", "vendor"):
        for directory, children, files in os.walk(ROOT / name):
            children[:] = [child for child in children if child not in {"target", ".git"}]
            sources.extend(Path(directory) / file for file in files)
    sources.extend(path for pattern in ("rust-toolchain*", ".cargo/config*")
                   for path in ROOT.glob(pattern) if path.is_file())
    checksum = hashlib.sha256()
    for path in sorted(sources):
        checksum.update(os.fsencode(path.relative_to(ROOT).as_posix()) + b"\0")
        checksum.update(bytes.fromhex(digest(path)))
    return checksum.hexdigest()


def build_integration_binary(destination, *, nextgen=False, sorter_txn=False):
    source = build_source_digest()
    cargo = shlex.split(os.environ.get("TICDC_TEST_CARGO") or "cargo")
    features = "failpoints,nextgen" if nextgen else "failpoints"
    if sorter_txn:
        features += ",sorter-txn"
    build = subprocess.run(
        [*cargo, "build", "--locked", "--features", features, "--bin", "ticdc-rs",
         "--message-format=json-render-diagnostics"],
        cwd=ROOT, stdout=subprocess.PIPE, text=True,
        env={**os.environ, "TICDC_RS_INTEGRATION_SOURCE": source},
    )
    messages = [json.loads(line) for line in build.stdout.splitlines()]
    if build.returncode:
        for diagnostic in messages:
            if diagnostic["reason"] == "compiler-message" and diagnostic["message"]["rendered"]:
                print(diagnostic["message"]["rendered"], file=sys.stderr, end="")
        build.check_returncode()
    artifacts = [message["executable"] for message in messages
                 if message["reason"] == "compiler-artifact"
                 and message.get("executable") and message["target"]["name"] == "ticdc-rs"]
    if len(artifacts) != 1:
        raise RuntimeError("Cargo did not report one ticdc-rs executable")
    shutil.copy2(artifacts[0], destination)
    version = command(str(destination), "version", capture_output=True,
                      env={**os.environ, "TICDC_RS_FAILPOINTS": ""}).stdout.splitlines()
    if (build_source_digest() != source or f"Integration Source SHA-256: {source}" not in version
            or "Failpoint Build: true" not in version):
        raise RuntimeError("integration binary does not match the current checkout build")
    return source


def verify():
    integration = ROOT / "tests/integration_tests"
    fixtures = {directory.name for directory in integration.iterdir()
                if directory.is_dir() and not directory.name.startswith((".", "_")) and directory.name != "util"}
    cases = {path.parent.name for path in integration.glob("*/run.py")}
    if fixtures - cases:
        raise ValueError(f"integration directories missing run.py: {sorted(fixtures - cases)}")
    profiles = classic_profiles()
    nextgen = nextgen_profiles()
    if set(profiles) != {"mysql", "kafka", "pulsar", "storage"} or set(nextgen) != {"mysql"}:
        raise ValueError("invalid integration sink profiles")
    for kernel, matrix in [("Classic", profiles), ("Next Generation", nextgen)]:
        for sink, names in matrix.items():
            if names != sorted(set(names)):
                raise ValueError(f"duplicate or unsorted cases in the {kernel} {sink} profile")
    selected = {name for names in profiles.values() for name in names}
    next_cases = set(nextgen["mysql"])
    mismatch = (selected | next_cases) ^ cases
    if mismatch:
        raise ValueError(f"integration profiles disagree with local cases: {sorted(mismatch)}")
    shell_cases = sorted(path.parent.name for path in integration.glob("*/run.sh"))
    if shell_cases:
        raise ValueError(f"integration cases must use Python entrypoints: {shell_cases}")
    return {"verified": True, "python_entrypoints": len(cases), "classic_cases": len(selected),
            "classic_profiles": sum(map(len, profiles.values())), "nextgen_cases": len(next_cases)}


def classic_profiles():
    return json.loads((ROOT / "tests/integration_tests/classic-profiles.json").read_text())


def nextgen_profiles():
    return json.loads((ROOT / "tests/integration_tests/nextgen-profiles.json").read_text())


def command(*args, **kwargs):
    return subprocess.run(args, check=True, text=True, **kwargs)


def start_kafka(name, image, cpuset_cpus, *, tls=False, credential_updates=False):
    """Start a broker at localhost:9092 in the case's network namespace."""
    controller_port = 9094 if tls else 9093
    environment = dict(KAFKA_CFG_MESSAGE_MAX_BYTES=str(KAFKA_MESSAGE_MAX_BYTES),
        KAFKA_CFG_REPLICA_FETCH_MAX_BYTES=str(KAFKA_MESSAGE_MAX_BYTES), KAFKA_ENABLE_KRAFT='yes', KAFKA_CFG_NODE_ID='1',
        KAFKA_CFG_PROCESS_ROLES='broker,controller',
        KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=f'1@127.0.0.1:{controller_port}',
        KAFKA_CFG_LISTENERS=f'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:{controller_port}',
        KAFKA_CFG_ADVERTISED_LISTENERS='PLAINTEXT://127.0.0.1:9092',
        KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP='CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT',
        KAFKA_CFG_CONTROLLER_LISTENER_NAMES='CONTROLLER', ALLOW_PLAINTEXT_LISTENER='yes',
        KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE='false', KAFKA_CFG_OFFSETS_TOPIC_REPLICATION_FACTOR='1',
        KAFKA_CFG_TRANSACTION_STATE_LOG_REPLICATION_FACTOR='1',
        KAFKA_CFG_TRANSACTION_STATE_LOG_MIN_ISR='1', KAFKA_HEAP_OPTS='-Xms256m -Xmx512m')
    args = ['docker', 'run', '-d', '--name', name, '--cpus=2', '--memory=1g']
    if tls:
        certs = ROOT / "tests/integration_tests/_certificates"
        for store in ("keystore", "truststore"):
            path = f"/bitnami/kafka/config/certs/kafka.{store}.jks"
            args += ["--volume", f"{certs}/kafka.server.{store}.jks:{path}:ro"]
            environment[f"KAFKA_CFG_SSL_{store.upper()}_LOCATION"] = path
            environment[f"KAFKA_CFG_SSL_{store.upper()}_PASSWORD"] = "test1234"
        environment["KAFKA_CFG_LISTENERS"] += ",SSL://0.0.0.0:9093"
        environment["KAFKA_CFG_ADVERTISED_LISTENERS"] += ",SSL://127.0.0.1:9093"
        environment["KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP"] += ",SSL:SSL"
        environment["KAFKA_CFG_SSL_KEY_PASSWORD"] = "test1234"
    if credential_updates:
        # Keep the topic and broker fixed throughout the test. Each fixture
        # user requires a different password, including two literal masks.
        environment["KAFKA_CFG_LISTENERS"] += ",FIXTURE://127.0.0.1:19092"
        environment["KAFKA_CFG_ADVERTISED_LISTENERS"] += ",FIXTURE://127.0.0.1:19092"
        environment["KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP"] += ",FIXTURE:SASL_PLAINTEXT"
        environment["KAFKA_CFG_SASL_ENABLED_MECHANISMS"] = "PLAIN,OAUTHBEARER"
        environment["KAFKA_CFG_LISTENER_NAME_FIXTURE_PLAIN_SASL_JAAS_CONFIG"] = (
            'org.apache.kafka.common.security.plain.PlainLoginModule required '
            'user_alice="credential-sentinel-p1" user_bob="credential-sentinel-p2" '
            'user_stars="******" user_mask="xxxxx";')
        environment["KAFKA_CFG_LISTENER_NAME_FIXTURE_OAUTHBEARER_SASL_JAAS_CONFIG"] = (
            'org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required '
            'unsecuredLoginStringClaim_sub="fixture";')
    if cpuset_cpus is not None:
        args += ['--cpuset-cpus=' + cpuset_cpus]
    for key, value in environment.items():
        args += ['--env', key + '=' + value]
    command(*args, image, capture_output=True)
    for _ in range(90):
        logs = command('docker', 'logs', name, capture_output=True)
        if 'Kafka Server started' in logs.stdout + logs.stderr:
            return
        running = command('docker', 'inspect', name, '--format', '{{.State.Running}}', capture_output=True)
        if running.stdout.strip() != 'true':
            raise RuntimeError('Kafka broker exited during startup')
        time.sleep(1)
    raise TimeoutError('Kafka broker did not become ready')


def ycsb_load_evidence(case, text):
    cases={'move_table','consistent_replicate_ddl','consistent_replicate_nfs','consistent_replicate_storage_file','changefeed_error',
           'consistent_replicate_storage_file_large_value','consistent_replicate_storage_s3'}
    if case not in cases:return None
    properties={}
    for line in (ROOT/'tests/integration_tests'/case/'conf/workload').read_text().splitlines():
        key,sep,value=line.partition('=')
        if sep:properties[key.strip()]=value.strip()
    errors=[];successful=[]
    for line in text.splitlines() if isinstance(text,str) else text:
        if re.search(r'^\s*[A-Z][A-Z0-9_]*_ERROR\s+-.*Count:\s*[1-9]\d*',line):errors.append(line[:1000].rstrip())
        match=re.search(r'^\s*INSERT\s+-.*?Count:\s*(\d+)',line)
        if match:successful.append(int(match.group(1)))
    requested=int(properties['recordcount'])
    return dict(requested_rows=requested,field_count=int(properties.get('fieldcount','10')),
                field_length=int(properties.get('fieldlength','100')),successful_insert_max=max(successful,default=0),
                errors=errors,passed=not errors and max(successful,default=0)==requested)


def complex_workload_evidence(case, runner_log):
    if case != "complex_transaction":
        return None
    expected = dict(concurrency=20, total_txns=200_000, products=200, users=2000)
    required = {"create_order", "cancel_order", "bank_transfer", "bank_multi_transfer", "social_create_post",
                "social_interact", "inventory_adjust", "user_activity", "complex_mixed"}
    starts, totals = [], []
    compared = False
    with runner_log.open(errors="replace") as stream:
        for line in stream:
            if line.startswith("Workload parameters "):
                starts.append(json.loads(line.removeprefix("Workload parameters ")))
            elif line.startswith("Workload statistics "):
                totals.append(json.loads(line.removeprefix("Workload statistics ")))
                compared = False
            elif totals and line.rstrip() == "check diff successfully":
                compared = True
    counts = totals[0] if len(totals) == 1 else {}
    permitted = required | {"no_effect"}
    passed = (starts == [expected] and compared and required <= counts.keys() <= permitted
              and all(isinstance(value, int) and value > 0 for value in counts.values())
              and sum(counts.values()) == expected["total_txns"])
    return dict(observed_parameters=starts, transaction_counts=counts, diff_after_statistics=compared, passed=passed)


def equivalent_tables(diff):
    summary = diff / "summary.txt"
    if not summary.is_file():
        return []
    equivalent = "The table structure and data in following tables are equivalent"
    return re.findall(r'^\|\s*`([^`]+)`\.`([^`]+)`\s*\|\s*(\d+)\s*\|\s*(\d+)\s*\|$',
                      summary.read_text(errors="replace").partition(equivalent)[2], re.MULTILINE)


def final_table_diff_evidence(case, artifacts, runner_log):
    if case == "simple":
        expected = {("test", "simple1"), ("test", "simple2")}
    elif case == "wide_table":
        expected = {("wide_table", "finish_mark"), ("wide_table", "wide_rows")}
    elif case == "complex_transaction":
        expected = {("complex_txn", name) for name in (
            "accounts", "comments", "follows", "inventory", "likes", "order_items", "orders",
            "post_tags", "posts", "transaction_history", "txn_sequence", "users")}
    elif case == "multi_changefeeds":
        expected = {(f"test{i}", f"t{i}") for i in range(1, 7)}
    elif case == "changefeed_error":
        expected = {("changefeed_error", "usertable")}
    else:
        return None
    work = artifacts / case
    diff = work / "sync_diff/output"

    def log(path):
        return path.read_text(errors="replace") if path.is_file() else ""

    matches = equivalent_tables(diff)
    tables = {(schema, table) for schema, table, _, _ in matches}
    # The summary counters can be sampled while replication is catching up.
    # The final inspector and detailed diff provide the equality verdict.
    diff_ok = "check pass!!!" in log(diff / "sync_diff.log")
    exits = []
    if case == "multi_changefeeds":
        with runner_log.open(errors="replace") as stream:
            exits = [int(m[1]) for line in stream
                     if (m := re.fullmatch(r"Killed CDC server with PID: ([1-9]\d*)\n?", line))]
    valid_counts = all(int(up) > 0 and int(down) > 0 for _, _, up, down in matches)
    return dict(tables=[dict(schema=db, table=name, upstream_count=int(up), downstream_count=int(down))
                        for db, name, up, down in matches],
                capture_termination_requests=exits,
                passed=(len(matches) == len(expected) and tables == expected and diff_ok
                        and valid_counts and (case != "multi_changefeeds" or len(exits) == 1)))


def multi_writer_continuity_evidence(artifacts, diff):
    path = artifacts / "multi_changefeeds/multi-writer-continuity.json"
    if not path.is_file():
        # The original stop helper appends .log to retained files.
        path = path.with_suffix(".json.log")
    try:
        journal = json.loads(path.read_text())
        before = journal["before_kill"]
        survivors = journal["surviving"]
        killed = journal["killed_pid"]
        after_exit = journal["rows_after_exit"]
        before_stop = journal["rows_before_stop"]
        final = {(entry["schema"], entry["table"]): entry for entry in diff["tables"]}
        matched_tables = len(after_exit) == len(before_stop) == 6 and all(
            0 < low < high <= min(final[(f"test{index}", f"t{index}")][side]
                                  for side in ("upstream_count", "downstream_count"))
            for index, (low, high) in enumerate(zip(after_exit, before_stop), 1)
        )
        passed = (diff["passed"] and matched_tables and diff["capture_termination_requests"] == [killed]
                  and set(before) == {"8300", "8301", "8302"} and len(set(before.values())) == 3
                  and before["8301"] == killed
                  and survivors == {port: before[port] for port in ("8300", "8302")})
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return dict(path=str(path), passed=False)
    return dict(path=str(path), killed_pid=killed, before_kill=before, surviving=survivors,
                rows_after_exit=after_exit, rows_before_stop=before_stop, passed=passed)


def changefeed_listing_evidence(runner_log):
    lists = []
    phases = []
    unchecked_endpoints = []
    listing_errors = []
    checking_original_list = False
    original_command = "command: check_no_changefeed "
    with runner_log.open(errors="replace") as stream:
        for line in stream:
            line = line.rstrip("\n")
            if line.startswith("command: "):
                checking_original_list = line.startswith(original_command)
                if checking_original_list:
                    unchecked_endpoints.append(line.removeprefix(original_command))
            elif line == "run task successfully":
                checking_original_list = False
            elif checking_original_list and line.startswith("Error:"):
                listing_errors.append(line)
            if line.startswith("VERIFIED_CHANGEFEED_LIST "):
                try:
                    lists.append(json.loads(line.split(" ", 1)[1]))
                except ValueError:
                    lists.append(None)
            if match := re.fullmatch(r"Pass case ([1-3])", line):
                phases.append(int(match[1]))
    passed = False
    if len(lists) == 2 and lists[1] == [] and isinstance(lists[0], list) and len(lists[0]) == 1:
        survivor = lists[0][0]
        summary = survivor.get("summary") if isinstance(survivor, dict) else None
        passed = (isinstance(summary, dict) and summary.get("state") == "warning"
                  and survivor.get("id") == "changefeed-error-2")
    return dict(lists=lists, phases=phases, unchecked_endpoints=unchecked_endpoints,
                listing_errors=listing_errors,
                passed=passed and phases == [1, 2, 3] and not unchecked_endpoints)


def sql_execution_evidence(case, artifacts):
    # Check the retained SQL logs even when a stage's exit status is lost.
    if case not in {'move_table','consistent_replicate_ddl','consistent_replicate_nfs',
                    'complex_transaction','multi_changefeeds','changefeed_error',
                    'consistent_replicate_storage_file','consistent_replicate_storage_file_large_value',
                    'consistent_replicate_storage_s3','split_region','region_merge','kv_client_stream_reconnect','ddl_wait',
                    'conflict_key_generated_column','batch_add_table','restart_changefeed','batch_update_to_no_batch',
                    'correctness_for_shared_column_schema','new_ci_collation','multi_tables_ddl','common_1','sql_mode','vector','event_filter','safe_mode','mysql_sink_retry',
                    'pause_changefeed_with_long_time_ddl','kill_owner_with_ddl','ddl_reentrant',
                    'ddl_default_current_timestamp','syncpoint','syncpoint_check_ts','overwrite_resume_with_syncpoint'}:
        return None
    logs=sorted(artifacts.rglob('sql_res.*.remain.log*'))
    # These cases recreate their work directory between stages. The outer log
    # retains SQL errors even when the first stage's SQL files have been removed.
    if case in {'batch_add_table','restart_changefeed'}:logs.append(artifacts.parent/'runner.log')
    errors=[]
    for path in logs:
        with path.open(errors='replace') as lines:
            for number,line in enumerate(lines,1):
                # mysql -vv can interleave its separator with stderr.
                if re.search(r'^\[[^\]]+\]\s+(?:-+\s*)?ERROR\s+\d+\s+\(',line):
                    errors.append(dict(path=str(path),line=number,message=line[:1000].rstrip()))
    return dict(logs=[str(p) for p in logs],errors=errors,passed=bool(logs) and not errors)


def syncpoint_evidence(case, log):
    if case not in {'syncpoint','syncpoint_check_ts','overwrite_resume_with_syncpoint'}:return None
    text=log.read_text(errors='replace')
    if case=='syncpoint_check_ts':
        values=re.findall(r'primary_ts is\s+(\d+)\s+start_ts is\s+(\d+)',text)
        pairs=[(int(point),int(start)) for point,start in values]
        return dict(first_points=pairs,passed=len(pairs)==1 and 'check successfully' in text
                    and all(point>=start and point&((1<<18)-1)==0 and (point>>18)%30000==0
                            and (((point>>18)-30000)<<18)<start for point,start in pairs))
    if case=='overwrite_resume_with_syncpoint':
        # set -x prints the echo command too; count the actual output only.
        advances=re.findall(r'^changefeed is working normally rts: (\d+)->(\d+) checkpoint: (\d+)->(\d+)$',text,re.M)
        return dict(advances=advances,passed=len(advances)==2 and all(int(a)>0 and (a!=b or c!=d)for a,b,c,d in advances))
    pairs=[(int(a),int(b))for a,b in re.findall(r'^check syncpoint primary_ts: (\d+), secondary_ts: (\d+)$',text,re.M)]
    skipped=re.findall(r'^skip invalid syncpoint primary_ts: \d+, first_ddl_ts: \d+$',text,re.M)
    diffs=text.count('check diff successfully')
    loads=[int(count)for count in re.findall(r'^\s*INSERT\s+-.*?Count:\s*(\d+)',text,re.M)]
    workload={}
    for line in (ROOT/'tests/integration_tests/syncpoint/conf/workload').read_text().splitlines():
        key,sep,value=line.partition('=')
        if sep:workload[key.strip()]=value.strip()
    errors=re.findall(r'^\s*[A-Z][A-Z0-9_]*_ERROR\s+-.*Count:\s*[1-9]\d*.*$',text,re.M)
    return dict(snapshot_pairs=pairs,skipped_early_boundaries=skipped,sync_diff_rounds=diffs,load_counts=loads,workload_errors=errors,
                passed=bool(pairs) and diffs==len(pairs)+1 and not errors and len(loads)==3
                and all(count==int(workload['recordcount'])for count in loads)
                and all(a&((1<<18)-1)==0 and (a>>18)%30000==0 and b>0 for a,b in pairs))


def rename_filter_evidence(case, log):
    if case != 'multi_tables_ddl':return None
    text=log.read_text(errors='replace');decoder=json.JSONDecoder();states={}
    for match in re.finditer(r'\{',text):
        try:value,_=decoder.raw_decode(text,match.start())
        except ValueError:continue
        if isinstance(value,dict) and value.get('id') in {'test-normal','test-error-1','test-error-2'} and 'state' in value:
            states[value['id']]=value
    failed=states.get('test-error-2',{});error=failed.get('error') or {}
    normal=all(states.get(id,{}).get('state')=='normal' and states[id].get('error') is None for id in ['test-normal','test-error-1'])
    return dict(states=states,passed=normal and failed.get('state')=='failed'
                and error.get('code')=='CDC:ErrChangefeedUnretryable'
                and 'ErrSyncRenameTableFailed' in error.get('message',''))


def table_move_evidence(case, log):
    if case != 'move_table':
        return None
    events = []
    with log.open(errors='replace') as lines:
        for line in lines:
            if line.startswith('{"move_table":'):
                events.append(json.loads(line))
    passed = len(events) == 4
    for before, after in zip(events[::2], events[1::2]):
        passed &= (before['move_table'] == 'all tables moved' and before.get('table_count', 0) > 0
                   and after['move_table'] == 'source capture empty' and before['source'] != before['target']
                   and (before['source'], before['target']) == (after['source'], after['target']))
    return dict(events=events, completed_rounds=len(events[::2]), empty_source_rounds=len(events[1::2]), passed=passed)


def ddl_wait_evidence(case, artifacts, log):
    if case != 'ddl_wait':return None
    path=artifacts/'ddl_wait/loader-counts.json'
    # The stop helper appends .log to non-log artifacts on successful exit.
    if not path.exists():path=Path(str(path)+'.log')
    counts=json.loads(path.read_text()) if path.exists() else None
    completions=[]
    for cdc_log in sorted(artifacts.rglob('cdc*.log')):
        with cdc_log.open(errors='replace') as lines:
            completions.extend(dict(path=str(cdc_log),line=n,message=line[:2000].rstrip())
                for n,line in enumerate(lines,1) if 'DDL replicate success' in line)
    text=log.read_text(errors='replace')
    diff_rounds=text.count('check diff successfully')
    modify_jobs = re.findall(r"^verified a single synced downstream MODIFY COLUMN job: (\d+)$", text, re.M)
    return dict(loader=counts,loader_file=str(path),job_completions=completions,sync_diff_rounds=diff_rounds,
        synced_modify_jobs=modify_jobs,
        passed=bool(counts and counts['passed'] and completions and diff_rounds>=3 and len(modify_jobs)==1))


def generated_conflict_evidence(case, artifacts):
    if case != 'conflict_key_generated_column':return None
    sql_logs=sorted(artifacts.rglob('sql_res.*.remain.log*'))
    affected=[int(value) for path in sql_logs for value in
              re.findall(r'Query OK, ([1-9]\d*) rows? affected',path.read_text(errors='replace'))]
    # Earlier attempts may have seen replication lag. Check only the final run.
    diff = artifacts / case / "sync_diff/output"
    counts = [int(up) for schema, table, up, down in equivalent_tables(diff)
              if (schema, table) == (case, "t") and up == down]
    log = diff / "sync_diff.log"
    passed_diffs = [str(log)] if log.is_file() and "check pass!!!" in log.read_text(errors="replace") else []
    # The unchanged fixture inserts 5,000 rows with 4 KiB payloads, updates one
    # generated-column row, then deletes it. Require the original workload and
    # the full remaining table comparison, not just the outer shell's exit code.
    return dict(sql_logs=[str(p) for p in sql_logs],nonzero_affected_rows=affected,
                compared_row_counts=counts,passed_diffs=passed_diffs,
                passed=affected==[5000,1,1] and counts==[4999] and len(passed_diffs)==1)


def stream_reconnect_evidence(case, artifacts):
    if case != 'kv_client_stream_reconnect':
        return None
    echoes=[]; injections=[]; recoveries=[]; reopened=[]
    logs=sorted(artifacts.rglob('cdc.log'))
    for path in logs:
        interrupted={}
        waiting={}
        with path.open(errors='replace') as lines:
            for number,line in enumerate(lines,1):
                entry=dict(path=str(path),line=number,message=line[:2000].rstrip())
                if 'failpoint api test value: "kv_client_stream_reconnect"' in line:
                    echoes.append(entry)
                injected=re.search(r'inject force reconnect: store=(\S+)',line)
                if injected:
                    interrupted[injected[1]]=entry
                    injections.append(dict(**entry,address=injected.group(1)))
                recovered=re.search(r'retry CDC subscriptions after TiKV store (\S+): inject force reconnect',line)
                if recovered and recovered[1] in interrupted:
                    address=recovered[1]
                    waiting[address]=(interrupted.pop(address),entry)
                    recoveries.append(dict(**entry,address=address))
                connected=re.search(r'TiKV CDC stream connected to (\S+)',line)
                if connected and connected.group(1) in waiting:
                    address=connected.group(1)
                    injection,recovery=waiting.pop(address)
                    reopened.append(dict(address=address,injection=injection,recovery=recovery,connected=entry))
    return dict(logs=[str(p) for p in logs],echoes=echoes,injections=injections,
                recoveries=recoveries,reopened=reopened,
                passed=bool(echoes and injections and recoveries and reopened))


def ddl_delay_injected(line):
    point = 'ticdc-rs/sql/MySQLSinkExecDDLDelay'
    return 'seconds=3600' in line and (
        f'inject {point} ' in line or
        'inject MySQLSinkExecDDLDelay ' in line and f'failpoint={point}' in line)


def sink_delay_evidence(case, artifacts):
    if case not in {'pause_changefeed_with_long_time_ddl', 'kill_owner_with_ddl'}:
        return None
    injections, closures = [], []
    for path in sorted(artifacts.rglob('cdc.log')):
        with path.open(errors='replace') as lines:
            for number, line in enumerate(lines, 1):
                entry = dict(path=str(path), line=number, message=line[:2000].rstrip())
                if ddl_delay_injected(line):
                    injections.append(entry)
                if 'changefeed maintainer closed' in line:
                    closures.append(entry)
    # The pause case can otherwise pass simply because pause won the race
    # before delivery started. Owner-kill must really revisit its retained DDL
    # after all three injected restarts, not just finish after disabling a no-op.
    required = 1 if case == 'pause_changefeed_with_long_time_ddl' else 4
    processes = sorted({int(m[1]) for entry in injections
                        if (m := re.search(r'\bpid=(\d+)', entry['message']))})
    return dict(injections=injections, closures=closures, required_injections=required,
                injected_processes=processes,
                obsolete_owner_flush_point='ownerFlushIntervalInject has no site in the release fixture originally used for this assertion',
                passed=len(processes) >= required and
                (case != 'pause_changefeed_with_long_time_ddl' or bool(closures)))


def ddl_reentrant_evidence(case, artifacts, log):
    if case != 'ddl_reentrant':
        return None
    fixture = ROOT / "tests/integration_tests/ddl_reentrant/data/ddl.json"
    expected = json.loads(fixture.read_text())
    events=[]
    for path in sorted(artifacts.rglob('cdc.log')):
        with path.open(errors='replace') as lines:
            for number,line in enumerate(lines,1):
                match=re.search(r'Execute DDL (succeeded|failed, but error can be ignored) commitTs=(\d+)',line)
                if match:
                    events.append(dict(path=str(path),line=number,success=match[1]=='succeeded',
                                       commit_ts=int(match[2]),message=line[:20000].rstrip()))
    phases=[]
    for item in expected:
        found=[e for e in events if item['restored'] in e['message']]
        valid=(len(found)==2 and found[0]['success'] and found[1]['success']==item['reentrant']
               and found[0]['commit_ts']==found[1]['commit_ts'] and found[0]['commit_ts']>0
               and (item['reentrant'] or 'mysql_errno=' in found[1]['message']))
        phases.append(dict(**item,events=found,passed=valid))
    text=log.read_text(errors='replace')
    rewinds=[int(n) for n in re.findall(r'resume changefeed \S+ from (\d+)',text)]
    progress=[tuple(map(int, values)) for values in re.findall(
        r'Verified DDL replay from=(\d+) commit=(\d+) target=(\d+) initial=(\d+) replayed=(\d+)', text)]
    sentinels=re.findall(r'Verified sentinel counts t3=(\d+) t4=(\d+)',text)
    return dict(phases=phases,rewind_commit_tso=[row[1] for row in progress],
                rewind_checkpoints=rewinds,progress=progress,sentinels=sentinels,
                passed=len(phases)==4 and all(v['passed'] for v in phases)
                and len(progress)==4 and rewinds==[row[0] for row in progress]
                and all(0<start<commit==phase['events'][0]['commit_ts']<target<min(initial,replayed)
                        for phase,(start,commit,target,initial,replayed) in zip(phases,progress))
                and sentinels==[('1','0'),('0','1'),('1','0')])


def ddl_timestamp_evidence(case, artifacts, log):
    if case != 'ddl_default_current_timestamp':
        return None
    paths=sorted(artifacts.rglob('cdc*.log'))
    text='\n'.join(path.read_text(errors='replace') for path in paths)
    reset=re.findall(r'Skip resetting session timestamp after DDL execution due to failpoint session_id=(\d+) actual_timestamp=([0-9.]+).*ADD COLUMN `c2`',text)
    skip=re.findall(r'Skip setting session timestamp due to failpoint session_id=(\d+) prior_timestamp=([0-9.]+) reset_timestamp=([0-9.]+).*ADD COLUMN `d2`',text)
    same_session=(len(reset)==len(skip)==1 and reset[0][0]==skip[0][0]
                  and reset[0][1]==skip[0][1]=='1000000000.123456' and float(skip[0][2])>1.5e9)
    delays=[line for line in text.splitlines() if ddl_delay_injected(line)]
    output=log.read_text(errors='replace')
    replay=[line for line in output.splitlines() if re.search(r'Using OriginDefaultValue for DDL timestamp .*timestamp=1000000004\.222222\b.*query=.*redo_c',line)]
    return dict(logs=[str(p) for p in paths],reset_events=reset,skip_events=skip,
                same_real_sql_session=same_session,actual_delivery_delays=delays,offline_replay_clocks=replay,
                passed=same_session and bool(delays) and bool(replay))


def compact_artifacts(out, case, receipt):
    """Remove reproducible cluster stores after a verified pass, preserving evidence."""
    paths = [out / "cdc", out / "artifacts/native-tmp"]
    work = out / "artifacts" / case
    store_names = {"0_tidb", "0_TIKV_LOCK_FILES", "pd1", "pd2", "pd3", "pd_tls", "down_pd", "tikv1",
                   "tikv2", "tikv3", "tikv_tls", "tikv_down", "tiflash", "tidb_data", "pulsar-bookie", "pulsar-metadata",
                   "cdc_data", "redo", "storage_test", "storage_test_default"}
    paths.extend(work / name for name in store_names)
    removed = []
    for path in paths:
        if path.is_dir() and not path.is_symlink() and path.resolve().is_relative_to(out):
            shutil.rmtree(path)
            removed.append(path.relative_to(out).as_posix())
    receipt["removed_reproducible_directories"] = sorted(removed)


def run_case(args, case, image_id):
    if case == "consistent_replicate_storage_file_large_value":
        # The fixture writes 1,000 fields of 15,000 bytes in each row.
        # Keep these defaults local to this case and preserve explicit overrides.
        args = argparse.Namespace(**vars(args))
        tidb = args.tidb_config_overrides
        tikv = args.tikv_config_overrides
        args.tidb_config_overrides = {
            **tidb, "performance": {
                "txn-entry-size-limit": 32 << 20,
                "txn-total-size-limit": 2 << 30,
                **tidb.get("performance", {}),
            }
        }
        args.tikv_config_overrides = {
            **tikv, "raftstore": {"raft-entry-max-size": "32MB", **tikv.get("raftstore", {})}
        }
    timeout = args.timeout
    if timeout is None and not args.interactive:
        if case == "complex_transaction":
            timeout = 11_100
        elif case == "consistent_replicate_storage_file_large_value":
            timeout = 2700
        elif case == "ddl_whitelist":
            # Each DDL waits for the feed checkpoint and checks a full snapshot.
            timeout = 2400
        elif case in {"debezium01", "debezium02", "debezium03"}:
            # Compare each statement against a live MySQL/Debezium connector.
            timeout = 2400
        elif args.sink == "mysql" and case == "random_drop_message":
            # Both 300-second phases inject message loss and restart captures.
            # The second can replay redo while the inspector checks all 50 tables.
            timeout = 3600
        elif case == "ddl_wait":
            # Build indexes on both 500k-row tables and compare three times across a restart.
            timeout = 1800
        elif args.sink == "mysql" and case in {"ddl_for_split_tables_random_schedule", "checkpoint_race_ddl_crash"}:
            # MySQL repeats the workload and catch-up checks with redo on a fresh cluster.
            timeout = 1800
        elif case in {"ddl_for_split_tables_with_failover", "ddl_for_split_tables_with_random_merge_and_split",
                      "ddl_for_split_tables_with_random_move_table", "ddl_with_random_move_table",
                      "fail_over_ddl_mix", "fail_over_ddl_mix_random_delay", "fail_over_ddl_mix_with_syncpoint"}:
            # Each phase runs a 500-second workload before waiting for replication
            # and comparing tables. MySQL repeats it with redo on a fresh cluster.
            timeout = 3600 if args.sink == "mysql" else 1800
        else:
            timeout = 900
    out = Path(tempfile.mkdtemp(prefix=f"{case}-", dir=args.out_dir))
    stage = out / "cdc"
    stage.mkdir()
    shutil.copy2(args.binary, stage / "ticdc-rs")
    os.link(stage / "ticdc-rs", stage / "cdc")
    for component,overrides in [('tidb',args.tidb_config_overrides),('tikv',args.tikv_config_overrides)]:
        if overrides or (component=='tidb' and args.tidb_system_variables):
            shutil.copy2(ROOT/'scripts/services/config-wrapper.py',stage/(component+'-server'))
            (stage/(component+'-server')).chmod(0o755)
    if args.tiflash_proxy_reserve_space_mib is not None:
        shutil.copy2(ROOT/'scripts/services/tiflash-wrapper.py',stage/'tiflash')
        (stage/'tiflash').chmod(0o755)
    artifacts = out / "artifacts"
    artifacts.mkdir()
    name = f"ticdc-rs-integration-{uuid.uuid4().hex[:12]}"
    broker = name + '-kafka' if args.sink == 'kafka' else None
    reference_services = broker and case in {'debezium01', 'debezium02', 'debezium03'}
    adapter_case = broker and case == "canal_json_adapter_compatibility"
    receipt = {
        "case": case, "sink": args.sink, "kernel": "Next Generation" if args.nextgen else "Classic",
        "case_sha256": digest(ROOT / "tests/integration_tests" / case / "run.py"),
        "binary_sha256": digest(stage / "ticdc-rs"), "image_id": image_id,
        "source_sha256": args.source_sha256,
        "container": name, "started_at": time.time(), "timeout_seconds": timeout,
        "dependencies": {p.relative_to(args.bin_dir).as_posix(): digest(p)
                         for p in sorted(args.bin_dir.rglob("*")) if p.is_file()},
        "passed": False, "completed": False,
        "runner_sha256": digest(Path(__file__)),
        "tidb_config_overrides": args.tidb_config_overrides,
        "tikv_config_overrides": args.tikv_config_overrides,
        "memory_limit": args.memory,
        "cpu_limit": 2, "cpuset_cpus": args.cpuset_cpus,
        "tidb_system_variables": args.tidb_system_variables,
        "ingest_tmpfs": None if not args.ingest_tmpfs_mib else {
            "path": "/tmp/tidb", "max_bytes": args.ingest_tmpfs_mib * 2**20,
            "volatile_derived_scratch_only": True},
        "tracked_temporary_directory": {
            "path": "/tmp/tidb_cdc_test/native-tmp",
            "host_path": str(artifacts / "native-tmp"),
            "environment": {key: "/tmp/tidb_cdc_test/native-tmp"
                            for key in ("TMPDIR", "SQLITE_TMPDIR")}},
    }
    multi_writer_witness = case == 'multi_changefeeds' and args.sink == 'mysql'
    shell = '''set -eu
mkdir -p "$TMPDIR"
mkdir -p /work/tests
cp -a /opt/integration-tests /work/tests/integration_tests
# Original S3 cases invoke bin/minio relative to the checkout root.
if [[ ! -e /work/bin ]]; then ln -s /opt/bin /work/bin; fi
export PATH=/opt/cdc:/work/tests/integration_tests/_utils:/opt/bin:$PATH
export LD_LIBRARY_PATH=/opt/bin:${LD_LIBRARY_PATH:-}
export OUT_DIR=/tmp/tidb_cdc_test TEST_NAME="$1"
export CDC_BINARY=ticdc-rs TICDC_RS_FAILPOINTS= pwd=/work
export TICDC_RS_QUIET_SQL_DEBUG=1 RUST_BACKTRACE=1 RUST_LIB_BACKTRACE=0
export UPSTREAM=mysql://root@127.0.0.1:4000 DOWNSTREAM=mysql://root@127.0.0.1:3306
export PD=http://127.0.0.1:2379 STATUS=http://127.0.0.1:10080
cd /work
trap 'if [[ -f /sys/fs/cgroup/memory.events ]]; then cat /sys/fs/cgroup/memory.events > "$OUT_DIR/cgroup-memory.events"; fi' EXIT
case_dir="/work/tests/integration_tests/$1"
PYTHONPATH=/work/tests/integration_tests/_utils/workloads python3 -B "$case_dir/run.py" "$2"
'''
    # Classic needs room for concurrent RocksDB sorters. Cloud Storage Engine
    # also checks for at least 82,920 file descriptors at startup.
    nofile = 131072 if args.nextgen else 65536
    docker = ["docker", "run", "--name", name, "--init", "--cpus=2", "--memory="+args.memory,
              "--ulimit", f"nofile={nofile}:{nofile}",
              "--mount", f"type=bind,src={ROOT / 'tests/integration_tests'},dst=/opt/integration-tests,readonly",
              "--mount", f"type=bind,src={args.bin_dir},dst=/opt/bin,readonly",
              "--mount", f"type=bind,src={stage},dst=/opt/cdc,readonly",
              "--mount", f"type=bind,src={artifacts},dst=/tmp/tidb_cdc_test"]
    if case == "dummy":
        docker.insert(2, "--interactive")
    docker += ['--env', f'NEXT_GEN={int(args.nextgen)}',
               '--env', 'TMPDIR=/tmp/tidb_cdc_test/native-tmp',
               '--env', 'SQLITE_TMPDIR=/tmp/tidb_cdc_test/native-tmp']
    if args.ingest_tmpfs_mib:
        options = f'rw,size={args.ingest_tmpfs_mib * 2**20},mode=0700'
        docker += ['--tmpfs', '/tmp/tidb:' + options]
        receipt['ingest_tmpfs']['requested_options'] = options
    if args.cpuset_cpus is not None:
        docker += ['--cpuset-cpus=' + args.cpuset_cpus]
    for component,overrides in [('tidb',args.tidb_config_overrides),('tikv',args.tikv_config_overrides)]:
        if overrides or (component=='tidb' and args.tidb_system_variables):
            docker += ['--env','TICDC_TEST_'+component.upper()+'_CONFIG_OVERRIDES='+json.dumps(overrides)]
            receipt[component+'_config_wrapper_sha256']=digest(stage/(component+'-server'))
    if args.tiflash_proxy_reserve_space_mib is not None:
        docker += ['--env', 'TICDC_TEST_TIFLASH_PROXY_RESERVE_MIB=0']
        receipt['tiflash_proxy_reserve_space_mib'] = 0
        receipt['tiflash_proxy_resource_wrapper_sha256'] = digest(stage/'tiflash')
    if args.tiflash_proxy_max_wal_mib is not None:
        docker += ['--env', 'TICDC_TEST_TIFLASH_PROXY_MAX_WAL_MIB=' + str(args.tiflash_proxy_max_wal_mib)]
        receipt['tiflash_proxy_max_wal_mib'] = args.tiflash_proxy_max_wal_mib
    if args.tidb_system_variables:
        docker += ['--env','TICDC_TEST_TIDB_SYSTEM_VARIABLES='+json.dumps(args.tidb_system_variables)]
    receipt["sync_diff"] = {"backend": "sync_diff_inspector",
                            "sha256": receipt["dependencies"]["sync_diff_inspector"]}
    if args.sink != "mysql":
        receipt["consumer"] = {
            "backend": "python",
            "sha256": digest(WORKLOADS / f"{args.sink}_consumer.py"),
        }
    if broker:
        docker += ['--network', 'container:' + broker]
        receipt['kafka'] = dict(container=broker, image_id=args.kafka_image_id,
            consumer_sha256=receipt["consumer"]["sha256"], consumer=receipt["consumer"]["backend"],
            isolated_network=True, message_max_bytes=KAFKA_MESSAGE_MAX_BYTES,
            replica_fetch_max_bytes=KAFKA_MESSAGE_MAX_BYTES)
    if adapter_case:
        docker += ["--mount", f"type=bind,src={args.canal_adapter_home},dst=/opt/canal-adapter,readonly",
                   "--env", "CANAL_ADAPTER_HOME=/opt/canal-adapter"]
        receipt["canal_adapter"] = {
            "version": "1.1.8",
            "launcher_sha256": digest(args.canal_adapter_home / "lib/client-adapter.launcher-1.1.8.jar"),
            "topic": "test",
            "partitions": 1,
        }
    if args.sink == "pulsar":
        java_options = "-XX:ActiveProcessorCount=2"
        docker += ["--mount", f"type=bind,src={args.pulsar_home},dst=/opt/pulsar,readonly",
                   "--env", "PULSAR_HOME=/opt/pulsar",
                   "--env", "PULSAR_MEM=-Xms128m -Xmx512m -XX:MaxDirectMemorySize=512m"]
        receipt["pulsar"] = {"launcher_sha256": digest(args.pulsar_home / "bin/pulsar"),
                             "standalone_config_sha256": digest(args.pulsar_home / "conf/standalone.conf")}
        if args.pulsar_jni_dir:
            docker += ["--mount", f"type=bind,src={args.pulsar_jni_dir},dst=/opt/pulsar-jni,readonly"]
            java_options += " -Djava.library.path=/opt/pulsar-jni"
            receipt["pulsar"]["rocksdb_jni_sha256"] = digest(args.pulsar_jni_dir / "librocksdbjni.so")
        docker += ["--env", f"JAVA_TOOL_OPTIONS={java_options}"]
    docker += ["--entrypoint", "/bin/bash", image_id, "-c", shell, "integration-case", case, args.sink]
    print(f"RUN {case} ({args.sink}): {out}", flush=True)
    if args.interactive:
        print(f"Private debug cluster: {name}. Log: {out / 'runner.log'}. Press Enter to stop.", flush=True)
    (out / 'runner.log').touch()
    try:
        if broker:
            start_kafka(broker, args.kafka_image_id, args.cpuset_cpus,
                        tls=case in {"cli_with_auth", "cli_tls_with_auth"},
                        credential_updates=case == "changefeed_update_config")
            if reference_services:
                receipt['debezium_connect'] = debezium_services.create(broker, args.cpuset_cpus)
        with (out / "runner.log").open("w") as log:
            try:
                result = subprocess.run(docker, stdout=log, stderr=subprocess.STDOUT,
                                        input=b"\n" if case == "dummy" and not args.interactive else None,
                                        timeout=timeout, check=False)
                receipt["exit_code"] = result.returncode
                receipt["completed"] = True
            except subprocess.TimeoutExpired:
                receipt["exit_code"] = 124
                receipt["timed_out"] = True
    finally:
        # Capture container state before removal; never signal a host process.
        state = subprocess.run(["docker", "inspect", name], capture_output=True, text=True)
        if state.returncode == 0:
            inspected = json.loads(state.stdout)[0]
            receipt["container_state"] = inspected["State"]
            receipt["resource_limits"] = {key: inspected["HostConfig"][key]
                                          for key in ("NanoCpus", "CpusetCpus", "Memory")}
            if args.ingest_tmpfs_mib:
                actual = inspected['HostConfig'].get('Tmpfs', {}).get('/tmp/tidb')
                receipt['ingest_tmpfs']['actual_options'] = actual
                receipt['ingest_tmpfs']['configured'] = actual == receipt['ingest_tmpfs']['requested_options']
        cleanup = subprocess.run(["docker", "rm", "-f", name], capture_output=True, text=True)
        remaining = subprocess.run(["docker", "ps", "-aq", "--filter", f"name=^{name}$"],
                                   capture_output=True, text=True)
        receipt["cleanup"] = {"exit_code": cleanup.returncode,
                              "container_removed": remaining.returncode == 0 and not remaining.stdout.strip()}
        if broker:
            if reference_services:
                receipt['debezium_cleanup'] = debezium_services.remove(broker, out)
            logs = subprocess.run(['docker', 'logs', broker], capture_output=True, text=True)
            (out / 'kafka.log').write_text(logs.stdout + logs.stderr)
            state = subprocess.run(['docker', 'inspect', broker], capture_output=True, text=True)
            if state.returncode == 0:
                inspected = json.loads(state.stdout)[0]
                receipt['kafka']['container_state'] = inspected['State']
                receipt['kafka']['resource_limits'] = {key: inspected['HostConfig'][key]
                    for key in ('NanoCpus', 'CpusetCpus', 'Memory')}
            cleanup = subprocess.run(['docker', 'rm', '-f', broker], capture_output=True, text=True)
            remaining = subprocess.run(['docker', 'ps', '-aq', '--filter', f'name=^{broker}$'], capture_output=True, text=True)
            receipt['kafka']['cleanup'] = dict(exit_code=cleanup.returncode,
                container_removed=remaining.returncode == 0 and not remaining.stdout.strip())
        receipt["finished_at"] = time.time()
        # A case can return 0 after skipping its assertions.
        # Preserve that distinction rather than counting a skip as a pass.
        with (out/'runner.log').open(errors='replace') as lines:
            receipt['workload']=ycsb_load_evidence(case,lines)
        receipt['complex_workload']=complex_workload_evidence(case,out/'runner.log')
        receipt['final_table_diff']=final_table_diff_evidence(case,artifacts,out/'runner.log')
        receipt['multi_writer_continuity'] = (
            multi_writer_continuity_evidence(artifacts, receipt['final_table_diff']) if multi_writer_witness else None)
        receipt['changefeed_listing'] = (
            changefeed_listing_evidence(out/'runner.log') if case == 'changefeed_error' else None)
        receipt['sql_execution']=sql_execution_evidence(case,artifacts)
        receipt['stream_reconnect']=stream_reconnect_evidence(case,artifacts)
        receipt['sink_delay']=sink_delay_evidence(case,artifacts)
        receipt['ddl_reentrant']=ddl_reentrant_evidence(case,artifacts,out/'runner.log')
        receipt['ddl_timestamp']=ddl_timestamp_evidence(case,artifacts,out/'runner.log')
        receipt['rename_filter']=rename_filter_evidence(case,out/'runner.log')
        receipt['table_moves']=table_move_evidence(case,out/'runner.log')
        receipt['ddl_wait']=ddl_wait_evidence(case,artifacts,out/'runner.log')
        receipt['generated_conflict']=generated_conflict_evidence(case,artifacts)
        receipt['syncpoint']=syncpoint_evidence(case,out/'runner.log')
        if case == "kafka_messages":
            # Both message limits exercise five downstream comparisons.
            with (out / "runner.log").open(errors="replace") as logs:
                receipt["kafka_message_comparisons"] = sum(
                    line.strip() == "check diff successfully" for line in logs)
        memory_events=artifacts/'cgroup-memory.events'
        receipt['memory_events'] = dict((k,int(v)) for k,v in
            (line.split() for line in memory_events.read_text().splitlines())) if memory_events.exists() else None
        with (out/'runner.log').open(errors='replace') as lines:
            receipt["skip_messages"] = [line.rstrip() for line in lines if re.search(
                r"(?:^\s*skip(?:ping)?\b|<<<<<<\s*skip(?:ping)?\b)", line, re.IGNORECASE)
                and not (case=='syncpoint' and re.fullmatch(r'skip invalid syncpoint primary_ts: \d+, first_ddl_ts: \d+\s*',line))]
        with (out / "runner.log").open(errors="replace") as logs:
            receipt["case_assertions_reported"] = any(
                f"<<<<<< run test case {case} success! >>>>>>" in line for line in logs)
        cpu_limits_ok = lambda limits: (limits.get("NanoCpus") == 2_000_000_000
            and (args.cpuset_cpus is None or limits.get("CpusetCpus") == args.cpuset_cpus))
        receipt["passed"] = (receipt.get("exit_code") == 0 and receipt["completed"]
                             and cpu_limits_ok(receipt.get("resource_limits", {}))
                             and (not args.ingest_tmpfs_mib or receipt['ingest_tmpfs'].get('configured', False))
                             and (not broker or cpu_limits_ok(receipt["kafka"].get("resource_limits", {})))
                             and (not reference_services or (
                                 set(receipt.get("debezium_cleanup", {})) == {"connect", "mysql"}
                                 and all(item["removed"] for item in receipt["debezium_cleanup"].values())))
                             and receipt["case_assertions_reported"]
                             and (case != "kafka_messages" or receipt["kafka_message_comparisons"] == 10)
                             and not receipt["skip_messages"]
                             and (receipt['workload'] is None or receipt['workload']['passed'])
                             and (receipt['complex_workload'] is None or receipt['complex_workload']['passed'])
                             and (receipt['final_table_diff'] is None or receipt['final_table_diff']['passed'])
                             and (receipt['multi_writer_continuity'] is None or receipt['multi_writer_continuity']['passed'])
                             and (receipt['changefeed_listing'] is None or receipt['changefeed_listing']['passed'])
                             and (receipt['sql_execution'] is None or receipt['sql_execution']['passed'])
                             and (receipt['stream_reconnect'] is None or receipt['stream_reconnect']['passed'])
                             and (receipt['sink_delay'] is None or receipt['sink_delay']['passed'])
                             and (receipt['ddl_reentrant'] is None or receipt['ddl_reentrant']['passed'])
                             and (receipt['ddl_timestamp'] is None or receipt['ddl_timestamp']['passed'])
                             and (receipt['rename_filter'] is None or receipt['rename_filter']['passed'])
                             and (receipt['table_moves'] is None or receipt['table_moves']['passed'])
                             and (receipt['ddl_wait'] is None or receipt['ddl_wait']['passed'])
                             and (receipt['generated_conflict'] is None or receipt['generated_conflict']['passed'])
                             and (receipt['syncpoint'] is None or receipt['syncpoint']['passed'])
                             and (receipt['memory_events'] is None or receipt['memory_events'].get('oom_kill',0)==0)
                             and receipt["cleanup"]["container_removed"]
                             and (not broker or receipt['kafka']['cleanup']['container_removed']))
        if args.compact and receipt["passed"]:
            compact_artifacts(out, case, receipt)
        (out / "verification.json").write_text(json.dumps(receipt, indent=2) + "\n")
    print(f"{'PASS' if receipt['passed'] else 'FAIL/SKIP'} {case}: "
          f"exit={receipt.get('exit_code')} receipt={out / 'verification.json'}", flush=True)
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--list", action="store_true")
    mode.add_argument("--verify", action="store_true")
    mode.add_argument("--case", action="append", help="exact case name; repeat to run sequentially")
    parser.add_argument("--sink", choices=("mysql", "kafka", "storage", "pulsar"), default="mysql")
    parser.add_argument("--nextgen", action="store_true", help="use Next Generation services and CDC binary")
    parser.add_argument("--binary", type=Path, help="use an explicit executable instead of building this checkout")
    parser.add_argument("--bin-dir", type=Path,
                        help="override UPSTREAM_BIN_DIR or the bundle from make integration-prepare")
    parser.add_argument("--image", default=IMAGE)
    parser.add_argument("--out-dir", type=Path, default=ROOT / "test-runs/integration")
    parser.add_argument("--timeout", type=int, help="override the time limit for each case")
    parser.add_argument("--interactive", action="store_true", help="wait for input in the dummy debug cluster")
    parser.add_argument("--compact", action="store_true",
                        help="keep receipts and logs, removing rebuildable service stores after each verified pass")
    parser.add_argument('--memory',default='16g',help='isolated container memory limit')
    parser.add_argument('--ingest-tmpfs-mib', type=int, choices=(0, 512, 1024, 2048), default=0,
                        help='bounded private tmpfs for derived TiDB ingest scratch; persistent data stays on disk')
    parser.add_argument('--cpuset-cpus', help='optional Docker CPU affinity, for example 0,1; containers always have a 2 CPU quota')
    parser.add_argument('--tidb-config-overrides',type=json.loads,default={},help='explicit JSON map merged into TiDB startup config; recorded in receipts')
    parser.add_argument('--tikv-config-overrides',type=json.loads,default={},help='explicit JSON map merged into TiKV startup config; recorded in receipts')
    parser.add_argument('--tiflash-proxy-reserve-space-mib', type=int, choices=(0,), default=None,
                        help='explicitly disable only TiFlash proxy emergency reserve allocation')
    parser.add_argument('--tiflash-proxy-max-wal-mib', type=int, choices=range(1, 65), default=None,
                        help='TiFlash proxy RocksDB total WAL soft budget; requires explicit zero proxy reserve')
    parser.add_argument('--tidb-system-variables',type=json.loads,default={},help='explicit global variables set by TiDB first-bootstrap SQL; recorded in receipts')
    parser.add_argument("--canal-adapter-home", type=Path,
                        help="extracted Canal Adapter 1.1.8 distribution for its compatibility case")
    parser.add_argument('--pulsar-home', type=Path, help='Apache Pulsar installation with bin/pulsar and conf/standalone.conf')
    parser.add_argument('--pulsar-jni-dir', type=Path, help='external RocksDB JNI library for a trimmed Pulsar installation')
    parser.add_argument('--kafka-image', default='registry-mirror.pingcap.net/bitnami/kafka:3.4.0')
    args = parser.parse_args()
    if args.tiflash_proxy_max_wal_mib is not None and args.tiflash_proxy_reserve_space_mib is None:
        parser.error('--tiflash-proxy-max-wal-mib requires --tiflash-proxy-reserve-space-mib 0')
    verified = verify()
    profiles = nextgen_profiles() if args.nextgen else classic_profiles()
    if args.list:
        print("\n".join(sorted({case for names in profiles.values() for case in names})))
        return
    if args.verify:
        shell_files = python_files = 0
        for path in (ROOT / "tests/integration_tests").rglob("*"):
            if not path.is_file() or "__pycache__" in path.parts:
                continue
            if path.suffix == ".py" or path.read_bytes().startswith(b"#!/usr/bin/env python3"):
                ast.parse(path.read_bytes(), filename=str(path))
                python_files += 1
            elif path.suffix == ".sh" or path.read_bytes().startswith((b"#!/bin/bash", b"#!/usr/bin/env bash")):
                command("bash", "-n", str(path), stdout=subprocess.DEVNULL)
                shell_files += 1
        print(json.dumps({**verified, "shell_syntax_files": shell_files, "python_syntax_files": python_files}))
        return
    try:
        args.bin_dir = (args.bin_dir or upstream.bundle_dir()).resolve()
        if args.nextgen:
            required = ["pd-server", "tikv-server", "tikv-worker", "tidb-server", "minio", "mc",
                        "sync_diff_inspector"]
            if "cmek_keyspace" in args.case:
                required += ["local-kms", "nc"]
            missing = [name for name in required if not os.access(args.bin_dir / name, os.X_OK)]
            if missing:
                parser.error(f"Next Generation --bin-dir missing executables: {', '.join(missing)}")
        else:
            upstream.validate(args.bin_dir)
    except ValueError as error:
        parser.error(f"{error}. Run make integration-prepare or specify --bin-dir.")
    if args.interactive and (args.case != ["dummy"] or args.sink != "mysql"):
        parser.error("--interactive requires a single dummy case with the mysql sink")
    if args.timeout is not None and args.timeout <= 0:
        parser.error("--timeout must be positive")
    if not isinstance(args.tidb_config_overrides,dict):parser.error('--tidb-config-overrides must be a JSON object')
    if not isinstance(args.tikv_config_overrides,dict):parser.error('--tikv-config-overrides must be a JSON object')
    if not isinstance(args.tidb_system_variables,dict):parser.error('--tidb-system-variables must be a JSON object')
    available = set(profiles.get(args.sink, []))
    kernel = "Next Generation" if args.nextgen else "Classic"
    for case in args.case:
        if case not in available:
            parser.error(f"{case} is not a local {kernel} case for the {args.sink} sink")
    if args.binary is not None:
        args.binary = args.binary.resolve(strict=True)
    if args.sink == 'kafka':
        args.kafka_image_id = command('docker', 'image', 'inspect', args.kafka_image, '--format', '{{.Id}}', capture_output=True).stdout.strip()
    if args.sink == "kafka" and "canal_json_adapter_compatibility" in args.case:
        args.canal_adapter_home = (args.canal_adapter_home or args.bin_dir / "canal-adapter").resolve()
        launcher = args.canal_adapter_home / "lib/client-adapter.launcher-1.1.8.jar"
        if not launcher.is_file() or not (args.canal_adapter_home / "conf/rdb").is_dir():
            parser.error("canal_json_adapter_compatibility requires the Canal Adapter 1.1.8 distribution")
    if args.sink == "pulsar":
        args.pulsar_home = (args.pulsar_home or args.bin_dir / "pulsar").resolve()
        if not (os.access(args.pulsar_home / "bin/pulsar", os.X_OK)
                and (args.pulsar_home / "conf/standalone.conf").is_file()):
            parser.error("Pulsar cases require an installation directory supplied with --pulsar-home")
        if args.pulsar_jni_dir:
            args.pulsar_jni_dir = args.pulsar_jni_dir.resolve()
            if not (args.pulsar_jni_dir / "librocksdbjni.so").is_file():
                parser.error("--pulsar-jni-dir must contain librocksdbjni.so")
    image_id = command("docker", "image", "inspect", args.image, "--format", "{{.Id}}",
                       capture_output=True).stdout.strip()
    args.out_dir = args.out_dir.resolve()
    args.out_dir.mkdir(parents=True, exist_ok=True)
    # Pin each required build before running any cases. A supplied binary
    # stays authoritative for the whole suite.
    supplied = args.binary
    with tempfile.TemporaryDirectory(prefix="ticdc-integration-binary-") as directory:
        builds = {}
        layouts = {case: supplied is None and case == "ordered_transactions" for case in args.case}
        for txn in sorted(set(layouts.values())):
            binary = Path(directory) / ("ticdc-rs-txn" if txn else "ticdc-rs")
            if supplied is None:
                source = build_integration_binary(binary, nextgen=args.nextgen, sorter_txn=txn)
            else:
                shutil.copy2(supplied, binary)
                source = None
            version = command(str(binary), "version", capture_output=True,
                              env={**os.environ, "TICDC_RS_FAILPOINTS": ""}).stdout.splitlines()
            if f"Kernel Type: {kernel}" not in version:
                parser.error(f"expected a {kernel} binary for these cases")
            builds[txn] = binary, source
        results = []
        for case in args.case:
            args.binary, args.source_sha256 = builds[layouts[case]]
            results.append(run_case(args, case, image_id))
    if not all(r["passed"] for r in results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
