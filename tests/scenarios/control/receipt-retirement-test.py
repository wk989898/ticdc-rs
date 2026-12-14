#!/usr/bin/env python3
"""Retire native-filtered receipts without locking a later SQL child."""
from pathlib import Path
import hashlib
import json
import os
import subprocess
import control_test as c
import shared_sql_target as target

binary = Path(os.environ['RECEIPT_TEST_BINARY']).resolve()
sha = lambda p: hashlib.sha256(Path(p).read_bytes()).hexdigest()
digest = sha(binary)
receipt = dict(completed=False, test_binary=dict(path=str(binary), sha256=digest),
               driver=dict(path=str(Path(__file__).resolve()), sha256=sha(__file__)))
try:
    target.start()
    command = [str(binary), '--ignored', '--exact',
               'sql_parallel::receipt_tests::real_orphan_retirement_is_atomic_bounded_and_nonblocking',
               '--test-threads=1', '--nocapture']
    output = c.run / 'rust.log'
    with output.open('w') as stream:
        result = subprocess.run(command, env=dict(os.environ, RECEIPT_TEST_TARGET=c.base['DOWNSTREAM']),
                                stdout=stream, stderr=subprocess.STDOUT, timeout=60)
    receipt.update(backend=c.label, real_tikv=os.environ.get('SQL_TARGET_TIKV') == '1',
                   command=command, exit_code=result.returncode,
                   log=dict(path=str(output), sha256=sha(output)))
    assert result.returncode == 0 and '1 passed; 0 failed' in output.read_text(), output.read_text()
    receipt['completed'] = True
    print('PASS: receipt retirement batches 300 records, rolls back atomically, preserves other feeds and unfinished/future receipts, and leaves a later uncommitted child unblocked', flush=True)
finally:
    target.stop()
    receipt.update(binary_unchanged=sha(binary) == digest,
                   owned_processes_stopped=target.proc is None and target.cid is None and not target.cluster)
    (c.run / 'verification.json').write_text(json.dumps(receipt, indent=2) + '\n')
    print('Receipt:', c.run / 'verification.json', flush=True)
