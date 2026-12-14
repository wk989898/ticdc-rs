#!/usr/bin/env python3
"""Verify worker-count projection selects the live DML protocol, using real CDC."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import urllib.error
import urllib.request

import control_test as c
import shared_sql_target as target


binary = Path(os.environ['SQL_POOL_BINARY']).resolve()
digest = hashlib.sha256(binary.read_bytes()).hexdigest()
scope_prefix = 'workers_' + hashlib.sha256(c.run.name.encode()).hexdigest()[:12]
trace = c.run / 'protocol.jsonl'
resources, checks, proofs = [], [], []
receipt = dict(completed=False, backend=c.label, binary=str(binary), binary_sha256=digest,
               checks=checks, proofs=proofs)


def request(method, path, body=None):
    req = urllib.request.Request(f'http://127.0.0.1:{c.port}/api/v2/' + path, method=method,
                                 data=None if body is None else json.dumps(body).encode(),
                                 headers={'Content-Type': 'application/json'})
    try:
        response = urllib.request.urlopen(req, timeout=60)
    except urllib.error.HTTPError as error:
        response = error
    raw = response.read()
    value = json.loads(raw) if raw else {}
    assert response.code == 200, (method, path, response.code, value, c.run)
    return value


def barrier():
    return int(c.sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))


def caught(feed):
    point = barrier()

    def ready():
        value = request('GET', 'changefeeds/' + feed)
        assert value['state'] != 'failed', (value, c.run)
        return value['checkpoint_ts'] >= point

    c.wait(ready, 'worker option source frontier', attempts=1800)


def pause(feed):
    request('POST', 'changefeeds/' + feed + '/pause')
    c.wait(lambda: request('GET', 'changefeeds/' + feed)['state'] == 'stopped', 'paused worker option feed')


def entries():
    return [json.loads(line) for line in trace.read_text().splitlines()]


def deliver(feed, scope, prepared, first=1, resume=True):
    start = len(entries())
    value = json.loads(c.sql(f'BEGIN;INSERT INTO {scope}.a VALUES({first},{first}),({first+1},{first+1});'
        f'INSERT INTO {scope}.w VALUES({first}),({first});COMMIT;SELECT @@tidb_last_txn_info'))
    point = int(value['commit_ts'])
    if resume:
        request('POST', 'changefeeds/' + feed + '/resume', {})
    caught(feed)
    for query in [f'SELECT * FROM {scope}.a ORDER BY id',
                  f'SELECT v,COUNT(*) FROM {scope}.w GROUP BY v ORDER BY v']:
        assert c.sql(query) == c.sql(query, True), (query, c.run)
    events = [v for v in entries()[start:] if scope in v.get('sql', '') and
              re.match(r'^(INSERT INTO|REPLACE INTO|UPDATE|DELETE FROM)\s+`' + scope + r'`\.', v['sql'])]
    prepares = [v for v in events if v['kind'] == 'prepare']
    executes = [v for v in events if v['kind'] == 'execute']
    queries = [v for v in events if v['kind'] == 'query']
    assert bool(prepares) == (prepared and resume) and bool(executes) == prepared, (prepared, events, c.run)
    assert bool(queries) != prepared, (prepared, events, c.run)
    checkpoint = int(c.metadata(feed))
    assert checkpoint >= point
    proof = dict(feed=feed, prepared=prepared, source_commit=point, checkpoint=checkpoint,
                 prepares=len(prepares), executes=len(executes), text_queries=len(queries),
                 execute_server_ids=sorted({v['server_id'] for v in executes}),
                 prepare_server_ids=sorted({v['server_id'] for v in prepares}),
                 duplicate_multiplicity=c.sql(f'SELECT v,COUNT(*) FROM {scope}.w GROUP BY v ORDER BY v', True))
    proofs.append(proof)
    checks.append(feed + (' uses cached binary DML' if prepared else ' uses text DML below the native per-connection threshold'))
    print('PASS:', c.label, 'worker configuration', checks[-1], flush=True)
    return proof


try:
    target.start()
    original_max = int(c.sql('SELECT CAST(@@global.max_prepared_stmt_count AS SIGNED)', True))
    c.sql('SET GLOBAL max_prepared_stmt_count=512', True)
    log = open(c.run / 'proxy.log', 'w')
    proxy = subprocess.Popen(['python3', str(c.root / 'tests/scenarios/support/sql_commit_proxy.py'),
                              str(17100 + c.offset), str(c.down_port), str(c.run / 'commit-arm'), str(trace)],
                             env=dict(c.base, SQL_PROXY_TRACE='1'), stdout=log, stderr=log)
    resources.append((proxy, log))
    c.wait(trace.exists, 'worker configuration wire observer')
    server = c.launch(binary=binary)
    for feed, workers, query, prepared in [
        ('replica', 2048, '', False),
        ('override', 2048, '&worker-count=1', True),
        ('emptyfirst', 2048, '&worker-count=&worker-count=1', False),
        ('uricap', 1, '&worker-count=2048', False),
        ('small', 1, '', True),
        ('toml', 1, '&worker-count=', True),
        ('persistent', 1, '&safe-mode=true', True),
    ]:
        scope = scope_prefix + '_' + feed
        ddl = f'CREATE DATABASE {scope};CREATE TABLE {scope}.a(id INT PRIMARY KEY,v INT);CREATE TABLE {scope}.w(v INT)'
        c.sql(ddl)
        c.sql(ddl, True)
        uri = re.sub(r':\d+$', ':' + str(17100 + c.offset), c.base['DOWNSTREAM'])
        uri += '?multi-stmt-enable=false&cache-prep-stmts=true&batch-dml-enable=false' + query
        if feed == 'toml':
            config = c.run / 'worker.toml'
            config.write_text(f'force-replicate=true\n[filter]\nrules=["{scope}.*"]\n[sink.mysql-config]\nworker-count={workers}\n')
            command = [str(binary), 'cli', 'changefeed', 'create', '--server', f'http://127.0.0.1:{c.port}',
                       '--changefeed-id', feed, '--sink-uri', uri, '--start-ts', str(barrier()), '--config', str(config)]
            result = subprocess.run(command, env=c.base, text=True, capture_output=True, timeout=60)
            (c.run / 'toml-create.log').write_text(result.stdout + result.stderr)
            assert result.returncode == 0, (command, result.stdout, result.stderr, c.run)
            receipt['toml_create'] = dict(command=command, exit_code=result.returncode, config_sha256=hashlib.sha256(config.read_bytes()).hexdigest())
        else:
            request('POST', 'changefeeds', dict(changefeed_id=feed, sink_uri=uri, start_ts=barrier(),
                replica_config=dict(force_replicate=True, filter=dict(rules=[scope + '.*']),
                    sink=dict(mysql_config=dict(worker_count=workers)))))
        caught(feed)
        pause(feed)
        first_proof = deliver(feed, scope, prepared)
        if feed == 'persistent':
            next_proof = deliver(feed, scope, True, first=3, resume=False)
            assert next_proof['execute_server_ids'] == first_proof['execute_server_ids'] and len(next_proof['execute_server_ids']) == 1, (first_proof, next_proof, c.run)
            receipt['persistent_pool'] = dict(first=first_proof, subsequent=next_proof, cached_bindings_reused_on_same_server_connection=True)
        if feed == 'replica':
            pause(feed)
            before = int(c.metadata(feed))
            changed = uri + '&worker-count=1'
            command = [str(binary), 'cli', 'changefeed', 'update', '--server', f'http://127.0.0.1:{c.port}',
                       '--changefeed-id', feed, '--sink-uri', changed, '--no-confirm']
            result = subprocess.run(command, env=c.base, text=True, capture_output=True, timeout=60)
            (c.run / 'paused-update.log').write_text(result.stdout + result.stderr)
            assert result.returncode == 0, (result.stdout, result.stderr, c.run)
            assert int(c.metadata(feed)) == before, 'worker-count update moved durable checkpoint'
            receipt['paused_update'] = dict(command=command, exit_code=result.returncode, checkpoint=before)
            deliver(feed, scope, True, first=3)
        request('DELETE', 'changefeeds/' + feed)
        if feed == 'persistent':
            ids = set(first_proof['prepare_server_ids'])
            assert len(ids) == 2, (first_proof, c.run)
            c.wait(lambda: ids <= {v['server_id'] for v in entries() if v['kind'] == 'closed'}, 'removed feed closes both DML pool sessions')
            role = (c.key(feed) + '/dispatcher').encode().hex()
            c.wait(lambda: c.sql("SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE feed=X'" + role + "'", True) == '0', 'pooled idle sessions release dispatcher witnesses')
            receipt['persistent_pool']['removed_sessions_closed'] = True
            receipt['persistent_pool']['dispatcher_witnesses_released'] = True
    c.stop(server)
    receipt['completed'] = True
finally:
    c.cleanup()
    for proc, log in reversed(resources):
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)
        log.close()
    if 'original_max' in globals():
        c.sql('SET GLOBAL max_prepared_stmt_count=' + str(original_max), True)
    target.stop()
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest() == digest,
        owned_processes_stopped=all(proc.poll() is not None for proc, _ in c.servers + resources)
            and target.proc is None and target.cid is None)
    if trace.exists():
        receipt['protocol_trace'] = dict(path=str(trace), sha256=hashlib.sha256(trace.read_bytes()).hexdigest())
    (c.run / 'verification.json').write_text(json.dumps(receipt, indent=2) + '\n')
    print('Receipt:', c.run / 'verification.json', flush=True)
