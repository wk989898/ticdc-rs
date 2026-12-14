#!/usr/bin/env python3
"""Verify Rust deadlines against an owned real SQL target."""
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time

import control_test as c
import shared_sql_target as target


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def run():
    binary = Path(os.environ['SQL_TIMEOUT_TEST_BINARY']).resolve()
    expected = os.environ['SQL_TIMEOUT_TEST_SHA256']
    assert sha(binary) == expected
    target.start()
    relay_port = 17100 + c.offset
    with socket.socket() as sock:
        assert sock.connect_ex(('127.0.0.1', relay_port)) != 0, relay_port
    control = c.run / 'control.json'
    evidence = c.run / 'wire.jsonl'
    log = open(c.run / 'proxy.log', 'w')
    proxy = subprocess.Popen([sys.executable, str(c.root / 'tests/scenarios/support/sql_timeout_proxy.py'),
        str(relay_port), str(c.down_port), str(control), str(evidence)], stdout=log, stderr=log)
    records = []
    try:
        for _ in range(100):
            assert proxy.poll() is None, c.run
            if evidence.exists() and 'listening' in evidence.read_text():
                break
            time.sleep(.05)
        else:
            raise AssertionError('timeout relay startup')
        uri = f'mysql://root:{"ticdc-rs-demo" if c.is_mysql else ""}@127.0.0.1:{relay_port}'
        fixture = c.root / 'tests/fixtures/sql-timeout-wire.json'
        names = [case['name'] for case in json.loads(fixture.read_text())]
        flavor = 'rust'
        proof = c.run / (flavor + '.json')
        env = dict(os.environ, SQL_TIMEOUT_TEST_TARGET=uri, SQL_TIMEOUT_CONTROL=str(control), SQL_TIMEOUT_PROOF=str(proof))
        command = [str(binary), '--ignored', '--exact', 'sql_timeout::tcp_tests::real_io_and_context_deadlines',
                   '--nocapture', '--test-threads=1']
        output = c.run / (flavor + '.log')
        started = time.monotonic()
        with output.open('w') as stream:
            result = subprocess.run(command, env=env, stdout=stream, stderr=subprocess.STDOUT, timeout=600)
        record = dict(flavor=flavor, command=command, exit_code=result.returncode, log=str(output),
            elapsed_seconds=time.monotonic() - started, proof=str(proof), binary_sha256=expected)
        records.append(record)
        (c.run / 'attempts.json').write_text(json.dumps(records, indent=2) + '\n')
        assert result.returncode == 0, (flavor, output.read_text()[-6000:], c.run)
        value = json.loads(proof.read_text())
        assert value['completed'] and [p['name'] for p in value['proofs']] == names, proof
        assert 'SKIP' not in output.read_text(), output
        record['proof_sha256'] = sha(proof)
        print(f'PASS: {c.label} {flavor} actual TCP {len(names)} deadline cases', flush=True)
        assert sha(binary) == expected
        events = [json.loads(line) for line in evidence.read_text().splitlines()]
        preparation = [event for event in events if event['kind'] == 'request'
                       and 'timeout-prepare_outlives_context' in event.get('sql', '')]
        # The client must send Prepare, then reject the expired
        # execution before sending any binary Execute or text fallback.
        assert [event['command'] for event in preparation] == [22], preparation
        receipt = dict(completed=True, target=c.label,
            rust_test_binary=dict(path=str(binary), sha256=expected),
            fixture=dict(path=str(fixture), sha256=sha(fixture)),
            runs=records)
    finally:
        proxy.terminate()
        try:
            proxy.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proxy.kill()
            proxy.wait(timeout=10)
        log.close()
        target.stop()
    receipt.update(owned_processes_stopped=proxy.poll() is not None and target.proc is None and target.cid is None,
        wire_evidence=dict(path=str(evidence), sha256=sha(evidence)))
    (c.run / 'verification.json').write_text(json.dumps(receipt, indent=2) + '\n')
    print('Receipt:', c.run / 'verification.json', flush=True)


if __name__ == '__main__':
    run()
