#!/usr/bin/env python3
"""Qualify independent source key ranges on an owned real TiDB/TiKV cluster.

This tests the subscription primitive. It does not qualify the public logical
split/merge scheduler or independently owned sink dispatchers.
"""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time


def sha(path):
    with Path(path).open('rb') as file:
        return hashlib.file_digest(file, 'sha256').hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--tests-binary', action='append', required=True, type=Path)
    parser.add_argument('--inputs', required=True, type=Path)
    parser.add_argument('--source-offset', type=int, default=18000)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[3]
    frozen = json.loads(args.inputs.read_text())
    assert all(sha(root / name) == digest for name, digest in frozen.items())
    assert 0 <= args.source_offset <= 35000
    run = Path(tempfile.mkdtemp(prefix='logical-span-live.', dir=root / '.demo'))
    print('Logs and data:', run, flush=True)
    offset = args.source_offset
    pd, peer, sql, status, kv, kv_status = [n + offset for n in [2379, 2380, 4000, 10080, 20160, 20180]]
    for port in [pd, peer, sql, status, kv, kv_status]:
        with socket.socket() as check:
            check.bind(('127.0.0.1', port))
    native = {}
    for component in ['pd', 'tikv', 'tidb']:
        binary = Path(subprocess.check_output(['tiup', '--binary', component + ':v8.5.8'], text=True).strip()).resolve()
        native[component] = dict(path=str(binary), sha256=sha(binary))
    binaries = [dict(path=str(p.resolve()), sha256=sha(p)) for p in args.tests_binary]
    receipt = dict(completed=False, started_at=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                   inputs=dict(path=str(args.inputs.resolve()), sha256=sha(args.inputs)),
                   driver=dict(path=str(Path(__file__).resolve()), sha256=sha(__file__)),
                   native_binaries=native, test_binaries=binaries, runs=[], processes=[])
    processes = []
    logs = []
    (run / 'pd.toml').write_text('[replication]\nmax-replicas = 1\n')
    (run / 'tikv.toml').write_text('[storage.block-cache]\ncapacity = "128MiB"\n[raftstore]\ncapacity = "128GiB"\n')
    # Initial logical ranges must share one physical region. The test then
    # explicitly splits that region and verifies both bounded subscriptions.
    (run / 'tidb.toml').write_text(f'split-table = false\ntmp-storage-path = "{run}/spill"\n')

    def start(component, options):
        log = (run / (component + '.stdout')).open('w')
        command = [native[component]['path']] + options
        process = subprocess.Popen(command, stdout=log, stderr=log)
        processes.append(process)
        logs.append(log)
        receipt['processes'].append(dict(pid=process.pid, command=command))

    try:
        start('pd', ['--name=logical-pd', f'--data-dir={run}/pd', f'--config={run}/pd.toml',
                     f'--client-urls=http://127.0.0.1:{pd}', f'--advertise-client-urls=http://127.0.0.1:{pd}',
                     f'--peer-urls=http://127.0.0.1:{peer}', f'--advertise-peer-urls=http://127.0.0.1:{peer}',
                     f'--initial-cluster=logical-pd=http://127.0.0.1:{peer}', f'--log-file={run}/pd.log'])
        start('tikv', [f'--addr=127.0.0.1:{kv}', f'--advertise-addr=127.0.0.1:{kv}',
                       f'--status-addr=127.0.0.1:{kv_status}', f'--pd-endpoints=127.0.0.1:{pd}',
                       f'--data-dir={run}/tikv', f'--config={run}/tikv.toml', f'--log-file={run}/tikv.log'])
        start('tidb', ['--store=tikv', f'--path=127.0.0.1:{pd}', '--host=127.0.0.1', '--status-host=127.0.0.1',
                       f'--config={run}/tidb.toml', f'--socket={run}/tidb.sock', f'-P={sql}', f'--status={status}',
                       f'--temp-dir={run}/tmp', f'--log-file={run}/tidb.log', f'--log-slow-query={run}/tidb-slow.log'])
        ready_by = time.monotonic() + 150
        while True:
            assert all(p.poll() is None for p in processes), run
            result = subprocess.run(['mysql', '--protocol=tcp', '-h127.0.0.1', f'-P{sql}', '-uroot', '-e', 'SELECT 1'],
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)
            if result.returncode == 0:
                break
            assert time.monotonic() < ready_by, ('source startup timed out', run)
            time.sleep(1)
        for index, binary in enumerate(binaries):
            workdir = run / f'probe-{index}'
            env = dict(os.environ, LOGICAL_SPAN_WORKDIR=str(workdir),
                       LOGICAL_SPAN_PD=f'http://127.0.0.1:{pd}', LOGICAL_SPAN_STATUS=f'http://127.0.0.1:{status}',
                       LOGICAL_SPAN_UPSTREAM=f'mysql://root@127.0.0.1:{sql}')
            command = [binary['path'], '--ignored', '--exact',
                       'source::range_live_test::independently_owned_logical_ranges_on_real_tikv', '--nocapture']
            log_path = run / f'probe-{index}.log'
            with log_path.open('w') as output:
                result = subprocess.run(command, env=env, stdout=output, stderr=subprocess.STDOUT, timeout=180)
            evidence = workdir / 'verification.json'
            qualified = result.returncode == 0 and evidence.exists() and json.loads(evidence.read_text()).get('completed') is True
            receipt['runs'].append(dict(binary=binary, command=command, exit_code=result.returncode, qualified=qualified,
                                        log=dict(path=str(log_path), sha256=sha(log_path)),
                                        receipt=None if not evidence.exists() else dict(path=str(evidence), sha256=sha(evidence))))
            print(log_path.read_text()[-4500:], flush=True)
            assert qualified, (binary, run)
        receipt['completed'] = True
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        for process in processes:
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)
        for log in logs:
            log.close()
        receipt['owned_processes_stopped'] = all(p.poll() is not None for p in processes)
        receipt['inputs_unchanged'] = all(sha(root / name) == digest for name, digest in frozen.items())
        receipt['binaries_unchanged'] = all(sha(b['path']) == b['sha256'] for b in binaries + list(native.values()))
        receipt['completed'] &= receipt['owned_processes_stopped'] and receipt['inputs_unchanged'] and receipt['binaries_unchanged']
        receipt['finished_at'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        (run / 'verification.json').write_text(json.dumps(receipt, indent=2) + '\n')
        assert receipt['owned_processes_stopped'] and receipt['inputs_unchanged'] and receipt['binaries_unchanged'], run
    print('Qualified real TiKV logical range runs:', len(receipt['runs']), run / 'verification.json', flush=True)


if __name__ == '__main__':
    main()
