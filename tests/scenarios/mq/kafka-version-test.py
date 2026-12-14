#!/usr/bin/env python3
"""Real TiKV -> Kafka: explicit wire versions, targets, schema DDL and restart."""
from control_test import *
import base64
import hashlib
import struct

broker = os.environ['KAFKA_BROKERS']
db = 'versions_' + run.name.replace('.', '_').replace('-', '_')
receipt = dict(completed=False, checks=[])
pins = [None, '0.11.0.0', '1.0.0', '2.0.0', '2.4.1', '3.4.0']
saved = {}
reads = {}


def check(text):
    receipt['checks'].append(text)
    print('PASS: Kafka version', text, flush=True)


def records(topic):
    result = subprocess.run([str(root / 'target/debug/examples/kafka-dump'), broker, topic],
        text=True, capture_output=True, timeout=45)
    assert result.returncode == 0, (result.stderr, run)
    reads[topic] = reads.get(topic, 0) + 1
    (run / (topic + '.' + str(reads[topic]) + '.jsonl')).write_text(result.stdout)
    decoded = []
    # Kafka defines ordering within a partition. Consumer scheduling may
    # interleave partitions differently on two reads of the same log.
    for row in sorted((json.loads(line) for line in result.stdout.splitlines()),
            key=lambda row: (row['partition'], row['offset'])):
        key, value = base64.b64decode(row['key']), base64.b64decode(row['value'])
        assert struct.unpack('>Q', key[:8])[0] == 1
        key = key[8:]
        while key:
            nk, nv = struct.unpack('>Q', key[:8])[0], struct.unpack('>Q', value[:8])[0]
            decoded.append((row['partition'], json.loads(key[8:8 + nk]),
                json.loads(value[8:8 + nv]) if nv else None))
            key, value = key[8 + nk:], value[8 + nv:]
        assert not value
    return decoded


def request(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(f'http://127.0.0.1:{port}/api/v2' + path,
        method=method, data=data, headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(req, timeout=45) as response:
        return json.load(response)


try:
    server = launch()
    for index, pin in enumerate(pins):
        id, name = 'v' + str(index), db + '_' + str(index)
        topic = name + '_events'
        sql(f'CREATE DATABASE {name}; CREATE TABLE {name}.t(id INT PRIMARY KEY,n INT)')
        start = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
        sql(f'ALTER TABLE {name}.t ADD COLUMN before_pin INT DEFAULT 7; INSERT INTO {name}.t(id,n) VALUES(1,1)')
        target = int(sql(f'INSERT INTO {name}.t(id,n) VALUES(2,2); SELECT JSON_EXTRACT(@@tidb_last_txn_info,\'$.commit_ts\')'))
        sql(f'INSERT INTO {name}.t(id,n) VALUES(3,3); ALTER TABLE {name}.t ADD COLUMN after_pin INT DEFAULT 9')
        endpoints = broker if pin is None else '127.0.0.1:1,' + broker
        uri = f'kafka://{endpoints}/{topic}?protocol=open-protocol&partition-num=3'
        if pin is not None:
            uri += '&kafka-version=' + pin
        api('POST', body=dict(changefeed_id=id, filter=dict(rules=[name + '.*']), snapshot=False,
            start_ts=start, target_ts=target, sink_uri=uri), expected=201)
        def finished():
            value = api('GET', '/' + id)
            assert value['state'] != 'failed', (value, run)
            return value['state'] == 'finished'
        wait(finished, str(pin) + ' target finish')
        value = api('GET', '/' + id)
        assert value['checkpoint_tso'] == target and int(metadata(id)) == target
        assert value['kafka'].get('version') == pin
        messages = records(topic)
        assert [v['u']['id']['v'] for _, k, v in messages if k['t'] == 1] == [1, 2]
        assert all(k['ts'] <= target for _, k, _ in messages)
        assert {p for p, k, _ in messages if k['t'] == 3 and k['ts'] == target} == {0, 1, 2}
        ddl = [v['q'] for _, k, v in messages if k['t'] == 2]
        assert any('before_pin' in query for query in ddl) and not any('after_pin' in query for query in ddl)
        assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{name}'", True) == '0'
        saved[id] = dict(version=pin, topic=topic, target=target, messages=messages)
        check(f'{pin or "auto"}: bootstrap failover, exact target rows/DDL and all-partition acknowledgements')

    stop(server)
    server = launch()
    manifest = json.loads((run / 'state/changefeeds.json').read_text())
    for id, item in saved.items():
        value = api('GET', '/' + id)
        assert value['state'] == 'finished' and value['kafka'].get('version') == item['version']
        assert manifest['feeds'][id]['kafka'].get('version') == item['version']
        actual_checkpoint, actual_messages = int(metadata(id)), records(item['topic'])
        assert actual_checkpoint == item['target'], (id, actual_checkpoint, item['target'], run)
        assert actual_messages == item['messages'], (id, actual_messages, item['messages'], run)
    check('auto and five explicit version bindings survive cold restart without publishing later or duplicate rows')

    name, topic = db + '_schema', db + '_schema_events'
    request('POST', '/changefeeds', dict(changefeed_id='schema',
        sink_uri=f'kafka://{broker}/{topic}?protocol=open-protocol&partition-num=3&kafka-version=2.4.1',
        replica_config=dict(filter=dict(rules=[name + '.t']))))
    sql(f'CREATE DATABASE {name}; ALTER DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci; '
        f'CREATE TABLE {name}.t(id INT PRIMARY KEY); INSERT INTO {name}.t VALUES(1); '
        f'DROP TABLE {name}.t; DROP DATABASE {name}; CREATE DATABASE {name}_excluded')
    barrier = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def caught():
        value = request('GET', '/changefeeds/schema')
        assert value['state'] != 'failed', (value, run)
        return value['checkpoint_ts'] >= barrier
    wait(caught, 'schema DDL and excluded database')
    request('POST', '/changefeeds/schema/pause', {})
    messages = records(topic)
    ddl = [(k['scm'], k.get('tbl'), v['t'], v['q']) for p, k, v in messages if p == 0 and k['t'] == 2]
    assert [item[2] for item in ddl] == [1, 26, 3, 4, 2], (ddl, run)
    assert all(item[0] == name for item in ddl)
    assert all(item[1] in [None, ''] for item in ddl if item[2] in [1, 2, 26])
    check('native MQ creation emits CREATE/ALTER/DROP DATABASE in commit order with table DDL and excludes other schemas')
    stop(server)
    server = launch()
    assert request('GET', '/changefeeds/schema')['state'] == 'stopped'
    request('POST', '/changefeeds/schema/resume', {})
    sql(f'CREATE DATABASE {name}; CREATE TABLE {name}.t(id INT PRIMARY KEY); INSERT INTO {name}.t VALUES(2)')
    barrier = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    wait(caught, 'running pinned transport recovers after cold restart')
    request('POST', '/changefeeds/schema/pause', {})
    messages = records(topic)
    assert [v['u']['id']['v'] for _, k, v in messages if k['t'] == 1] == [1, 2]
    assert [v['t'] for p, k, v in messages if p == 0 and k['t'] == 2] == [1, 26, 3, 4, 2, 1, 3]
    check('a paused native pinned feed reopens its transport after restart and resumes database/table DDL and DML from its durable checkpoint')
    receipt['completed'] = True
finally:
    cleanup()
    receipt.update(binary_sha256=hashlib.sha256((root / 'target/debug/ticdc-rs').read_bytes()).hexdigest(),
        versions=pins, process_exit_codes=[p.poll() for p, _ in servers],
        owned_processes_stopped=all(p.poll() is not None for p, _ in servers))
    (run / 'verification.json').write_text(json.dumps(receipt, indent=2) + '\n')
    print('Kafka version receipt:', run / 'verification.json', flush=True)
