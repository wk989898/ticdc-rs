#!/usr/bin/env python3
"""Verify bounded checkpoint updates and rollback over actual SQL sessions."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

import control_test as c
import shared_sql_target as target


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


binary = Path(os.environ['CATALOG_PROGRESS_TEST_BINARY']).resolve()
digest = sha(binary)
assert digest == os.environ.get('CATALOG_PROGRESS_TEST_SHA256', digest)
wire, arm = c.run / 'wire.jsonl', c.run / 'arm.json'
proof, output = c.run / 'progress.json', c.run / 'test.log'
resources = []
receipt = dict(completed=False, backend=c.label, test_binary=dict(path=str(binary), sha256=digest))
try:
    target.start()
    port = 17100 + c.offset
    log = (c.run / 'proxy.log').open('w')
    proxy = subprocess.Popen(
        [sys.executable, str(c.root / 'tests/scenarios/support/sql_timeout_proxy.py'), str(port),
         str(c.down_port), str(arm), str(wire)],
        env=dict(os.environ, SQL_PROXY_TRACE_FULL='1'), stdout=log, stderr=log,
    )
    resources.append((proxy, log))
    c.wait(lambda: proxy.poll() is None and wire.exists() and 'listening' in wire.read_text(),
           'checkpoint SQL observer')
    uri = f'mysql://root:{"ticdc-rs-demo" if c.is_mysql else ""}@127.0.0.1:{port}'
    env = dict(os.environ, HISTORY_TEST_DOWNSTREAM=uri, BATCH_PROGRESS_PROOF=str(proof))
    command = [str(binary), '--ignored', '--exact',
               'catalog::progress_tests::batch_progress_preserves_exact_keys_and_atomic_rollback',
               '--nocapture', '--test-threads=1']
    with output.open('w') as stream:
        result = subprocess.run(command, env=env, stdout=stream, stderr=subprocess.STDOUT, timeout=90)
    receipt.update(command=command, exit_code=result.returncode, log=dict(path=str(output), sha256=sha(output)))
    assert result.returncode == 0, (output.read_text()[-7000:], c.run)
    assert '1 passed; 0 failed; 0 ignored' in output.read_text()
    value = json.loads(proof.read_text())
    assert value['completed'] and value['members'] == 1025 and value['missing_member'] == 129
    assert len(value['findings']) == 5 and value['lock_error'] == 1205
    proxy.terminate()
    proxy.wait(timeout=10)
    log.close()
    events = [json.loads(line) for line in wire.read_text().splitlines()]
    updates = [e for e in events if e['kind'] == 'request' and e.get('command') == 23
               and e.get('sql', '').startswith('UPDATE tidb_cdc.checkpoints ') and ' SET ts=' in e['sql']]
    assert all(' WHERE feed IN (' in e['sql'] for e in updates), (updates, c.run)
    sizes = [e['sql'].count('?') - 1 for e in updates]
    assert sizes == [1024, 2] * 3 + [1], (sizes, c.run)
    assert len([e for e in events if e['kind'] == 'server_error' and e['code'] == 1205]) == 1
    assert sha(binary) == digest
    receipt.update(completed=True, binary_unchanged=True, findings=value['findings'],
                   proof=dict(path=str(proof), sha256=sha(proof)), wire=dict(path=str(wire), sha256=sha(wire)),
                   checkpoint_batch_sizes=sizes, total_progress_statements=len(updates),
                   equivalent_individual_updates=3 * value['members'] + 3)
    for finding in value['findings']:
        print(f'PASS: {c.label} catalog progress {finding}', flush=True)
    print(f'PASS: {c.label} protocol observes six bounded catalog batches and one root-only batch', flush=True)
finally:
    for proc, log in reversed(resources):
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=10)
        log.close()
    target.stop()
    receipt['owned_processes_stopped'] = all(p.poll() is not None for p, _ in resources) and target.proc is None and target.cid is None
    (c.run / 'verification.json').write_text(json.dumps(receipt, indent=2) + '\n')
    print('Receipt:', c.run / 'verification.json', flush=True)
