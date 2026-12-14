#!/usr/bin/env python3
"""Check the actual Kafka records on both sides of a real commit-TS target."""
from control_test import *
import base64
import hashlib
import struct

broker = os.environ['KAFKA_BROKERS']
db = 'target_mq_' + run.name.replace('.', '_').replace('-', '_')
topic = db + '_events'
receipt = dict(completed=False, checks=[])


def records():
    value = subprocess.run([str(root / 'target/debug/examples/kafka-dump'), broker, topic],
        text=True, capture_output=True, timeout=40)
    assert value.returncode == 0, (value.stderr, run)
    (run / 'records.jsonl').write_text(value.stdout)
    result = []
    for line in value.stdout.splitlines():
        record = json.loads(line)
        keys, values = base64.b64decode(record['key']), base64.b64decode(record['value'])
        assert struct.unpack('>Q', keys[:8])[0] == 1
        keys = keys[8:]
        while keys:
            nk, nv = struct.unpack('>Q', keys[:8])[0], struct.unpack('>Q', values[:8])[0]
            result.append((record['partition'], json.loads(keys[8:8 + nk]),
                json.loads(values[8:8 + nv]) if nv else None))
            keys, values = keys[8 + nk:], values[8 + nv:]
        assert not values
    return result


def check(text):
    receipt['checks'].append(text)
    print('PASS: Kafka target', text, flush=True)


try:
    server = launch()
    sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.t(id INT PRIMARY KEY,n INT)')
    start = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    sql(f'ALTER TABLE {db}.t ADD COLUMN before_target INT DEFAULT 7; INSERT INTO {db}.t(id,n) VALUES(1,1)')
    target = int(sql(f'INSERT INTO {db}.t(id,n) VALUES(2,2); SELECT JSON_EXTRACT(@@tidb_last_txn_info,\'$.commit_ts\')'))
    sql(f'INSERT INTO {db}.t(id,n) VALUES(3,3); ALTER TABLE {db}.t ADD COLUMN after_target INT DEFAULT 9')
    uri = f'kafka://{broker}/{topic}?protocol=open-protocol&partition-num=3'
    api('POST', body=dict(changefeed_id='mq', filter=dict(rules=[db + '.*']), snapshot=False,
        start_ts=start, target_ts=target, sink_uri=uri), expected=201)
    wait(lambda: api('GET', '/mq')['state'] == 'finished', 'Kafka target finish')
    value = api('GET', '/mq')
    assert value['checkpoint_tso'] == target and int(metadata('mq')) == target
    messages = records()
    rows = [v['u']['id']['v'] for _, k, v in messages if k['t'] == 1]
    assert rows == [1, 2], (rows, run)
    assert all(k['ts'] <= target for _, k, _ in messages)
    assert {p for p, k, _ in messages if k['t'] == 3 and k['ts'] == target} == {0, 1, 2}
    ddls = [v['q'] for _, k, v in messages if k['t'] == 2]
    assert any('before_target' in query for query in ddls) and not any('after_target' in query for query in ddls), ddls
    assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}'", True) == '0'
    check('only rows through the exact commit target and earlier DDL are delivered, with final watermarks acknowledged on every partition')
    stop(server)
    server = launch()
    assert api('GET', '/mq')['state'] == 'finished' and int(metadata('mq')) == target
    assert records() == messages
    check('a finished Kafka feed stays stopped after cold restart and publishes no duplicate or later records')
    receipt.update(completed=True, target_ts=target)
finally:
    cleanup()
    receipt.update(binary_sha256=hashlib.sha256((root / 'target/debug/ticdc-rs').read_bytes()).hexdigest(),
        dump_sha256=hashlib.sha256((root / 'target/debug/examples/kafka-dump').read_bytes()).hexdigest(),
        process_exit_codes=[p.poll() for p, _ in servers],
        owned_processes_stopped=all(p.poll() is not None for p, _ in servers))
    (run / 'verification.json').write_text(json.dumps(receipt, indent=2) + '\n')
    print('Kafka target receipt:', run / 'verification.json', flush=True)
