#!/usr/bin/env python3
"""Observe real control leases, bounded capacity, cancellation and reconnects."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time

import control_test as c
import shared_sql_target as target

binary = Path(os.environ['SQL_CONTROL_TEST_BINARY']).resolve()
digest = hashlib.sha256(binary.read_bytes()).hexdigest()
assert digest == os.environ['SQL_CONTROL_TEST_SHA256']
expected = int(os.environ.get('SQL_CONTROL_EXPECT_CAPACITY', '4'))
assert expected in [1, 4]
trace = c.run / 'protocol.jsonl'
resources = []
receipt = dict(completed=False, backend=c.label, test_binary=str(binary),
    test_binary_sha256=digest, expected_capacity=expected)
try:
    target.start()
    log = open(c.run / 'proxy.log', 'w')
    proxy = subprocess.Popen(['python3', str(c.root / 'tests/scenarios/support/sql_commit_proxy.py'),
        str(17100 + c.offset), str(c.down_port), str(c.run / 'commit-arm'), str(trace)],
        env=dict(c.base, SQL_PROXY_TRACE='1'), stdout=log, stderr=log)
    resources.append((proxy, log))
    c.wait(trace.exists, 'control wire observer')
    uri = re.sub(r':\d+$', ':' + str(17100 + c.offset), c.base['DOWNSTREAM'])
    env = dict(c.base, SQL_CONTROL_TEST_TARGET=uri, SQL_CONTROL_TEST_PD=c.base['PD'],
               SQL_CONTROL_EXPECT_CAPACITY=str(expected))
    env['TICDC_RS_FAILPOINTS'] = 'ticdc-rs/sql/MySQLSinkForceSingleConnection=return(true)' if expected == 1 else ''
    command = [str(binary), '--ignored', '--exact', 'sql_control::tests::real_native_control_lifetimes', '--nocapture', '--test-threads=1']
    output = c.run / 'control.log'
    with output.open('w') as stream:
        result = subprocess.run(command, env=env, stdout=stream, stderr=subprocess.STDOUT, timeout=180)
    receipt.update(command=command, exit_code=result.returncode, log=str(output))
    assert result.returncode == 0, (output.read_text()[-9000:], c.run)
    text = output.read_text()
    assert '1 passed; 0 failed; 0 ignored' in text
    proof = re.findall(r'^CONTROL_RECEIPT (.+)$', text, re.M)
    assert len(proof) == 1, (text[-9000:], c.run)
    proof = json.loads(proof[0])
    assert proof['capacity'] == expected and len(proof['findings']) == 8
    assert len(set(proof['control_ids'])) == expected
    assert len(proof['cohort']['roles']) == 3 and proof['cohort']['markers'] == 3 and proof['cohort']['late_markers'] == 0
    ids = set(proof['control_ids'] + proof['closing_ids'] + [proof['dirty_id'], proof['timed_id'], proof['status_id'], proof['cohort']['connection'], proof['cohort']['partial_id'], proof['cohort']['cancelled_id']])
    def drained():
        events = [json.loads(line) for line in trace.read_text().splitlines()]
        return ids <= {e['server_id'] for e in events if e['kind'] == 'closed'}
    c.wait(drained, 'observed control sockets close')
    events = [json.loads(line) for line in trace.read_text().splitlines()]
    assert not any(e['kind'] == 'prepare' for e in events), c.run
    assert any(e['kind'] == 'query' and 'tidb_cdc.worker_connections' in e.get('sql', '') for e in events)
    receipt.update(proof=proof, control_statement_prepares=0, all_proof_sockets_closed=True)
    for finding in proof['findings']:
        print('PASS:', c.label, 'control pool', finding, flush=True)
    receipt['completed'] = True
finally:
    c.cleanup()
    for proc, log in reversed(resources):
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=15)
        log.close()
    target.stop()
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest() == digest,
        owned_processes_stopped=all(p.poll() is not None for p, _ in resources)
            and target.proc is None and target.cid is None)
    if trace.exists():
        receipt['protocol_trace'] = dict(path=str(trace), sha256=hashlib.sha256(trace.read_bytes()).hexdigest())
    (c.run / 'verification.json').write_text(json.dumps(receipt, indent=2) + '\n')
    print('Receipt:', c.run / 'verification.json', flush=True)
