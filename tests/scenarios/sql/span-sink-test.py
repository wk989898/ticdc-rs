#!/usr/bin/env python3
"""Real SQL range commits, retained merge prefixes and capture recovery.

Uses internal range placement, not the native split/merge dispatcher APIs.
The source is an existing real TiKV cluster; every run owns its SQL target.
"""
from pathlib import Path
import copy
import hashlib
import json
import os
import urllib.error
import urllib.request
import uuid
import control_test as c
import shared_sql_target as target

source = int(os.environ.get('SPAN_SINK_SOURCE_OFFSET', '0'))
c.up_port = 4000 + source
c.base.update(UPSTREAM=f'mysql://root@127.0.0.1:{c.up_port}',
              PD=f'http://127.0.0.1:{2379+source}', STATUS=f'http://127.0.0.1:{10080+source}')
binary = Path(os.environ['SPAN_SINK_BINARY']).resolve()


def sha(path):
    with Path(path).open('rb') as file:
        return hashlib.file_digest(file, 'sha256').hexdigest()


digest = sha(binary)
legacy = os.environ.get('SPAN_SINK_LEGACY_RECOVERY') == '1'
queue_mode = os.environ.get('SPAN_SINK_QUEUE') == '1'
budget_mode = os.environ.get('SPAN_SINK_QUEUE_BUDGET') == '1'
native_merge = os.environ.get('SPAN_SINK_NATIVE_MERGE') == '1'
db = 'sinkspans_' + hashlib.sha256(c.run.name.encode()).hexdigest()[:12]
checks = []
resources = []
wire, arm = c.run / 'wire.jsonl', c.run / 'commit-arm'
receipt = dict(completed=False, binary=dict(path=str(binary), sha256=digest),
               driver=dict(path=str(Path(__file__).resolve()), sha256=sha(__file__)), checks=checks,
               scope='independent SQL range commits and durable overlapping prefix recovery; internal placement API')
receipt['offline_legacy_recovery'] = legacy
receipt['independent_range_queue'] = queue_mode
receipt['small_range_memory_budget'] = budget_mode
receipt['native_merge_and_whole_move'] = native_merge
receipt['backend'] = c.label


def request(method, path, body=None, at=None, expected=200):
    req = urllib.request.Request(f'http://127.0.0.1:{c.port if at is None else at}' + path, method=method,
        data=None if body is None else json.dumps(body).encode(), headers={'Content-Type': 'application/json'})
    try:
        response = urllib.request.urlopen(req, timeout=90)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        value = json.load(response)
        assert response.status == expected, (path, response.status, value, c.run)
        return value


def status(at):
    return request('GET', '/api/v2/status', at=at)


def spawn(at, directory):
    log = (c.run / f'server-{len(c.servers)}.log').open('w')
    proc = c.subprocess.Popen([str(binary), 'server', '--listen', f'127.0.0.1:{at}',
        '--data-dir', str(directory), '--cluster-id', c.cdc_cluster], env=c.base, stdout=log, stderr=log)
    c.servers.append((proc, log))
    def ready():
        assert proc.poll() is None, log.name
        try:
            return status(at).get('pid') == proc.pid
        except OSError:
            return False
    c.wait(ready, 'sink capture starts', attempts=1200)
    return proc


def check(message):
    checks.append(message)
    print('PASS: SQL sink spans', message, flush=True)


def now():
    return int(c.sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))


def info():
    return request('GET', '/api/v2/changefeeds/main')


def caught():
    point = now()
    def ready():
        state = info()
        assert state['state'] != 'failed', (state, c.run)
        return state.get('checkpoint_ts', 0) >= point
    c.wait(ready, 'global SQL prefix catches up', attempts=1200)
    query = f'SELECT n,COUNT(*) FROM {db}.w GROUP BY n ORDER BY n'
    assert c.sql(query) == c.sql(query, True), (query, c.run)
    if queue_mode and c.sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name='copy'") == '1':
        query = f'SELECT n,COUNT(*) FROM {db}.copy GROUP BY n ORDER BY n'
        assert c.sql(query) == c.sql(query, True), (query, c.run)
    return point


def plan():
    return request('GET', '/api/rust/changefeeds/main/source-spans')


def put(spans):
    return request('PUT', '/api/rust/changefeeds/main/source-spans',
                   dict(table_id=table, revision=plan()['revision'], spans=spans))


def actors(addresses):
    return [dict(at=at, **actor) for at in addresses
            for actor in request('GET', '/api/rust/dispatchers', at=at).get('spans', [])
            if actor['feed'] == c.key('main')]


def installed(expected, addresses, revision):
    found = []
    def ready():
        found[:] = [a for a in actors(addresses) if a['table'] == table]
        actual = {a['id']: a for a in found}
        return len(found) == len(expected) and set(actual) == {r['id'] for r in expected} and all(
            actual[r['id']]['span'] == r['span'] and actual[r['id']]['capture'] == r['capture']
            and actual[r['id']]['layout_revision'] == revision for r in expected)
    c.wait(ready, 'persistent sink actors match exact range ownership', attempts=1200)
    return copy.deepcopy(found)


def comparable(raw):
    result = bytearray()
    while len(raw) >= 8:
        result += raw[:8] + b'\xff'
        raw = raw[8:]
    padding = 8 - len(raw)
    return list(result + raw + b'\0' * padding + bytes([255-padding]))


def replica(start, end, capture):
    return dict(id=str(uuid.uuid4()), capture=capture, span=dict(table_id=table, start=start, end=end))


def lock_left(value=10):
    log = (c.run / f'row-lock-{len(c.locks)}.log').open('w+')
    begin = 'SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED; BEGIN' if c.is_mysql else 'BEGIN PESSIMISTIC'
    proc = c.subprocess.Popen(['mysql', '--unbuffered', '--protocol=tcp', '-h127.0.0.1', f'-P{c.down_port}',
        '-uroot', '-NB', '-e', f'SELECT CONNECTION_ID(); {begin}; SELECT n FROM {db}.w WHERE n={value} FOR UPDATE; SELECT SLEEP(300)'],
        env=dict(os.environ, MYSQL_PWD='ticdc-rs-demo' if c.is_mysql else ''), text=True, stdout=log, stderr=log)
    c.locks.append((proc, log))
    def ready():
        assert proc.poll() is None, log.name
        log.seek(0)
        first = log.readline().strip()
        return first.isdigit() and c.sql(f"SELECT COUNT(*) FROM information_schema.processlist WHERE ID={first} AND INFO='SELECT SLEEP(300)'", True) == '1'
    c.wait(ready, 'real pessimistic target row lock')
    log.seek(0)
    connection = int(log.readline())
    c.lock_connections.append(connection)
    return connection, proc


def ahead(n):
    result = {}
    def ready():
        state = info()
        assert state['state'] != 'failed', (state, c.run)
        root = int(c.metadata('main'))
        boundaries = c.sql(f"SELECT ts FROM tidb_cdc.span_checkpoints WHERE feed='{c.key('main')}' AND ts>{root} ORDER BY ts", True)
        if c.sql(f'SELECT COUNT(*) FROM {db}.w WHERE n={n}', True) != '2' or not boundaries:
            return False
        assert c.sql(f'SELECT COUNT(*) FROM {db}.w WHERE n=10', True) == '1'
        result.update(root=root, acknowledged=[int(ts) for ts in boundaries.splitlines()], actors=actors([c.port]))
        return True
    c.wait(ready, 'unblocked range commits weak rows ahead of blocked global prefix', attempts=1200)
    return result


try:
    assert c.is_mysql or os.environ.get('SQL_TARGET_TIKV') == '1'
    target.start()
    relay = 17100 + c.offset
    output = (c.run / 'proxy.log').open('w')
    proxy = c.subprocess.Popen(['python3', str(c.root / 'tests/scenarios/support/sql_commit_proxy.py'), str(relay),
        str(c.down_port), str(arm), str(wire)], stdout=output, stderr=output)
    resources.append((proxy, output))
    c.wait(wire.exists, 'SQL commit response relay starts')
    # MySQL locking reads need an indexed lookup to lock one chosen value
    # without scanning a different range's locked record. This stays keyless:
    # the index is nonunique and neither backend has a PK or unique key.
    lookup = ', KEY lock_value(n)' if c.is_mysql else ''
    setup = f'CREATE DATABASE {db}; CREATE TABLE {db}.w(n INT{lookup}); INSERT INTO {db}.w VALUES(10),(20)'
    c.sql(setup)
    c.sql(setup, True)
    first_at, second_at = c.port, c.port + 1
    first = spawn(first_at, c.run / 'state')
    c.wait(lambda: status(first_at).get('is_owner'), 'coordinator elected', attempts=1200)
    uri = c.base['DOWNSTREAM'].replace(f':{c.down_port}', f':{relay}', 1) + '/?worker-count=4&enable-ddl-ts=false&cache-prep-stmts=false&multi-stmt-enable=false'
    request('POST', '/api/v2/changefeeds', dict(changefeed_id='main', start_ts=now(), sink_uri=uri,
        replica_config=dict(force_replicate=True, filter=dict(rules=[db+'.*']),
                            memory_quota=(4 << 20) if budget_mode else (1 << 30),
                            scheduler=dict(enable_table_across_nodes=True))), expected=200)
    caught()
    table = int(c.sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='w'"))
    owner = request('GET', '/api/rust/dispatchers', at=first_at)['capture_id']
    prefix = b't' + (table ^ (1 << 63)).to_bytes(8, 'big') + b'_r'
    start, end = comparable(prefix), comparable(prefix[:-1] + b's')
    middle = comparable(prefix + (3 ^ (1 << 63)).to_bytes(8, 'big'))
    if budget_mode:
        bounds = [start] + [comparable(prefix + (n ^ (1 << 63)).to_bytes(8, 'big')) for n in range(2, 9)] + [end]
        many = [replica(a, b, owner) for a, b in zip(bounds, bounds[1:])]
        value = put(many)
        budget_actors = installed(many, [first_at], value['revision'])
        caught()
        budgets = []
        for actor in budget_actors:
            key = f'/tidb/ticdc-rs/{c.cdc_cluster}/maintainers/' + hashlib.sha256(actor['role'].encode()).hexdigest()
            record = c.etcd_request('range', dict(key=c.encoded(key)))['kvs'][0]
            work = json.loads(c.base64.b64decode(record['value']))
            memory = work['operation']['memory']
            assert 4096 <= memory < 1 << 20 and work['sorter']['memory_quota_bytes'] == 4 << 20
            budgets.append(dict(role=actor['role'], memory=memory, parent_memory=work['sorter']['memory_quota_bytes']))
        receipt['small_budgets'] = budgets
        check('eight actual ranges deliver under a 4 MiB feed quota with sub-MiB receiver budgets and unchanged weak-row multiplicities')
    split = [replica(start, middle, owner), replica(middle, end, owner)]
    value = put(split)
    receipt['initial'] = installed(split, [first_at], value['revision'])
    caught()
    check('native across-node configuration starts persistent SQL range actors, including an empty range on one capture')

    connection, lock = lock_left()
    arm.write_text(f'`{db}`.`w`')
    c.sql(f'BEGIN; UPDATE {db}.w SET n=11 WHERE n=10; INSERT INTO {db}.w VALUES(90),(90); COMMIT')
    receipt['blocked'] = ahead(90)
    check('a single source transaction commits its unblocked keyless range while the other SQL range and global checkpoint remain blocked')
    c.wait(lambda: any(json.loads(line)['kind'] == 'dropped_successful_commit_response' for line in wire.read_text().splitlines()), 'successful range COMMIT response is discarded')
    receipt['lost_ack'] = [json.loads(line) for line in wire.read_text().splitlines() if json.loads(line)['kind'] == 'dropped_successful_commit_response']
    assert len(receipt['lost_ack']) == 1
    check('discarding a successful range COMMIT response preserves the durable range prefix and keyless multiplicity')

    if queue_mode:
        receipt['later_prefixes'] = []
        for value in [93, 94]:
            stamp = int(c.sql(f"INSERT INTO {db}.w VALUES({value}),({value}); SELECT JSON_EXTRACT(@@tidb_last_txn_info,'$.commit_ts')"))
            proof = ahead(value)
            assert proof['root'] < stamp
            assert c.sql(f'SELECT COUNT(*) FROM {db}.w WHERE n=90', True) == '2'
            receipt['later_prefixes'].append(dict(source_commit=stamp, value=value, proof=proof))
        check('the healthy range commits two later source transactions through its own ordered queue while the original range and global prefix stay blocked')
        right_connection, right_lock = lock_left(94)
        right_commit = int(c.sql(f"UPDATE {db}.w SET n=96 WHERE n=94; SELECT JSON_EXTRACT(@@tidb_last_txn_info,'$.commit_ts')"))
        c.wait(lambda: any(a['id'] == split[1]['id'] and a['state'] == 'applying' for a in actors([first_at])),
               'the healthy range now blocks on a later target transaction')
        c.unlock(connection, lock)
        c.wait(lambda: c.sql(f'SELECT COUNT(*) FROM {db}.w WHERE n=11', True) == '1', 'the original range is released')
        c.sql(f'UPDATE {db}.w SET n=12 WHERE n=11')
        c.wait(lambda: c.sql(f'SELECT COUNT(*) FROM {db}.w WHERE n=12', True) == '1',
               'the newly healthy range consumes a later source transaction')
        root = int(c.metadata('main'))
        assert receipt['later_prefixes'][-1]['source_commit'] <= root < right_commit
        assert c.sql(f'SELECT COUNT(*) FROM {db}.w WHERE n=94', True) == '2'
        receipt['opposite_gap'] = dict(root=root, blocked_commit=right_commit, actors=actors([first_at]))
        c.sql(f'UPDATE {db}.w SET n=10 WHERE n=12')
        c.wait(lambda: c.sql(f'SELECT COUNT(*) FROM {db}.w WHERE n=10', True) == '1', 'restore the left lock fixture')
        connection, lock = lock_left()
        c.sql(f'UPDATE {db}.w SET n=11 WHERE n=10')
        c.unlock(right_connection, right_lock)
        c.wait(lambda: c.sql(f'SELECT COUNT(*) FROM {db}.w WHERE n=96', True) == '2', 'right range catches its blocked transaction')
        check('publishing an earlier complete prefix does not wait on a later locked range cursor; either range can keep consuming independently')
        c.sql(f'INSERT INTO {db}.w VALUES(97),(97)')
        receipt['fresh_prefix_before_merge'] = ahead(97)
        c.sql(f'CREATE TABLE {db}.copy LIKE {db}.w; INSERT INTO {db}.copy VALUES(200),(200)')
        assert c.sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name='copy'", True) == '0'
        receipt['pending_ddl_source_point'] = now()

    merged = [replica(start, end, owner)]
    if native_merge:
        request('POST', f'/api/v2/changefeeds/main/merge_table?tableID={table}')
        value = plan()
        merged = value['plan']['tables'][str(table)]['spans']
        assert len(merged) == 1
    else:
        value = put(merged)
    receipt['merged_blocked'] = installed(merged, [first_at], value['revision'])
    receipt['retained_after_merge'] = ahead(90)
    assert c.sql(f'SELECT COUNT(*) FROM {db}.w WHERE n=90', True) == '2'
    check('merging ranges fences the old actors and retains the independently committed keyless prefix while the missing range is still locked')

    c.stop(first, crash=True)
    assert c.sql(f'SELECT COUNT(*) FROM {db}.w WHERE n=90', True) == '2'
    if legacy:
        # This fixture exercises offline manifest recovery; native paused
        # configuration replacement is qualified separately.
        saved = json.loads((c.run / 'state/changefeeds.json').read_text())
        native = saved['feeds']['main']['native']
        native['replica']['scheduler']['enable_table_across_nodes'] = False
        native['replica']['scheduler']['enable_splittable_check'] = False
        for obj, field in [(native, 'sink_uri'), (native, 'downstream'), (saved['feeds']['main'], 'downstream')]:
            if isinstance(obj.get(field), str):
                obj[field] = obj[field].replace('worker-count=4', 'worker-count=1')
        (c.run / 'offline-legacy-fixture.json').write_text(json.dumps(saved, indent=2) + '\n')
        c.replace_manifest(saved)
    first = spawn(first_at, c.run / 'state')
    c.wait(lambda: status(first_at).get('is_owner'), 'coordinator restarts', attempts=1200)
    restarted_capture = request('GET', '/api/rust/dispatchers', at=first_at)['capture_id']
    c.wait(lambda: plan()['plan']['tables'][str(table)]['spans'][0]['capture'] == restarted_capture,
           'lost capture range is retargeted to the restarted process', attempts=1200)
    current = plan()
    expected = current['plan']['tables'][str(table)]['spans']
    if legacy:
        assert not actors([first_at])
    else:
        receipt['restarted'] = installed(expected, [first_at], current['revision'])
    receipt['retained_after_crash'] = ahead(90)
    c.unlock(connection, lock)
    caught()
    assert c.sql(f'SELECT COUNT(*) FROM {db}.w WHERE n=90', True) == '2'
    if queue_mode:
        assert c.sql(f'SELECT COUNT(*) FROM {db}.copy', True) == '2'
        check('DDL waits for the outstanding range prefix across merge and process loss, then its new table receives both post-DDL weak rows exactly once')
        removed_table = int(c.sql(f"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='{db}' AND table_name='copy'"))
        c.sql(f'DROP TABLE {db}.copy')
        caught()
        c.wait(lambda: all(a['table'] != removed_table for a in actors([first_at])), 'DDL fences the removed physical table registration')
        receipt['removed_physical_table'] = removed_table
        check('dropping a physical table fences its idle range registration while the feed continues running')
    def retired():
        active = {a['role'].rsplit('/', 1)[1] for a in actors([first_at])}
        old = c.sql(f"SELECT CAST(span AS CHAR) FROM tidb_cdc.span_checkpoints WHERE feed='{c.key('main')}' AND ts<=(SELECT ts FROM tidb_cdc.checkpoints WHERE feed='{c.key('main')}')", True).splitlines()
        return all(span in active for span in old)
    c.wait(retired, 'covered retired layouts disappear while current range cursors remain available')
    check('offline configuration recovery disables range sinks, uses one SQL writer and preserves acknowledged keyless fragments' if legacy else
          'process loss recovers unequal merged prefixes, writes the missing fragment once and retires only receipts covered by the global checkpoint')

    if legacy:
        assert not actors([first_at])
        request('DELETE', '/api/rust/changefeeds/main')
        assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.span_checkpoints WHERE feed='{c.key('main')}'", True) == '0'
        c.stop(first)
        check('legacy recovery removes the feed and all retained range progress records')
        receipt['completed'] = True
        raise SystemExit(0)

    second = spawn(second_at, c.run / 'second')
    c.wait(lambda: len(request('GET', '/api/v2/captures')['items']) == 2, 'second sink capture joins')
    moved = copy.deepcopy(expected)
    moved[0]['capture'] = request('GET', '/api/rust/dispatchers', at=second_at)['capture_id']
    if native_merge:
        request('POST', f'/api/v2/changefeeds/main/move_table?tableID={table}&targetNodeID={moved[0]["capture"]}&wait=true')
        value = plan()
    else:
        value = put(moved)
    receipt['moved'] = installed(moved, [first_at, second_at], value['revision'])
    c.sql(f'INSERT INTO {db}.w VALUES(91),(91)')
    caught()
    check('range movement transfers persistent sink ownership to the requested capture and continues keyless delivery')

    c.stop(first, crash=True)
    c.port = second_at
    c.wait(lambda: status(second_at).get('is_owner'), 'survivor becomes coordinator', attempts=1200)
    c.sql(f'INSERT INTO {db}.w VALUES(92),(92)')
    caught()
    current = plan()
    receipt['owner_recovery'] = installed(current['plan']['tables'][str(table)]['spans'], [second_at], current['revision'])
    check('a remote range survives coordinator loss and resumes under the surviving capture with exact keyless multiplicities')

    request('DELETE', '/api/rust/changefeeds/main')
    c.wait(lambda: not actors([second_at]), 'removal fences persistent sink actors')
    assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.span_checkpoints WHERE feed='{c.key('main')}'", True) == '0'
    c.stop(second)
    check('feed removal fences idle sink ownership and deletes its range progress records')
    receipt['completed'] = True
finally:
    if not receipt['completed'] and c.is_mysql and target.cid is not None:
        # Retain useful SQL state before the private target harness removes
        # its owned container. Diagnostic failures must not mask the test.
        try:
            (c.run / 'failed-innodb-status.log').write_text(c.sql('SHOW ENGINE INNODB STATUS', True))
            with (c.run / 'failed-target.sql').open('w') as output:
                result = c.subprocess.run(['mysqldump', '--protocol=tcp', '-h127.0.0.1', f'-P{c.down_port}',
                    '-uroot', '--single-transaction', '--skip-lock-tables', '--databases', 'tidb_cdc', db],
                    env=dict(os.environ, MYSQL_PWD='ticdc-rs-demo'), text=True, stdout=output, stderr=c.subprocess.PIPE, timeout=30)
            (c.run / 'failed-dump.log').write_text(f'exit_code={result.returncode}\n' + result.stderr)
        except Exception as error:
            (c.run / 'failed-diagnostics.log').write_text(repr(error))
    c.cleanup()
    for proc, output in resources:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except c.subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
        output.close()
    target.stop()
    receipt['binary_unchanged'] = sha(binary) == digest
    receipt['owned_processes_stopped'] = all(p.poll() is not None for p, _ in c.servers + resources) and not target.cluster and target.proc is None and target.cid is None
    (c.run / 'verification.json').write_text(json.dumps(receipt, indent=2) + '\n')
    print('Sink span verification:', c.run / 'verification.json', flush=True)
