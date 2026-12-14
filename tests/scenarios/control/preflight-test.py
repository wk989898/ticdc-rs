#!/usr/bin/env python3
"""Real fixed-TSO metadata reads; table eligibility and invalid request handling."""
from control_test import *
import urllib.parse

evidence = dict(source='TiDB/TiKV/PD', errors=[])
db = 'PF_Mixed_É_' + run.name.replace('.', '_').replace('-', '_')


def normalize(value):
    return {k: sorted(v, key=lambda t: (t['database_name'], t['table_name'], t['table_id']))
            for k, v in value.items()}


def post(url, body, expected=200):
    request = urllib.request.Request(url + '/api/v2/get_all_tables',
        data=json.dumps(body).encode(), method='POST', headers={'Content-Type': 'application/json'})
    try:
        response = urllib.request.urlopen(request, timeout=40)
    except urllib.error.HTTPError as error:
        response = error
    result = json.load(response)
    if expected is not None:
        assert response.code == expected, (response.code, result, body, run)
    return response.code, result


def body(ts, rules=None, **replica):
    replica['filter'] = dict(rules=[db + '.*'] if rules is None else rules)
    return dict(start_ts=ts, replica_config=replica)


def catalog(request, expected=200, at=port):
    code, value = post(f'http://127.0.0.1:{at}', request, expected)
    if expected == 200:
        value = normalize(value)
    else:
        evidence['errors'].append(dict(request=request, rust_status=code, rust=value))
    return value


def ids(value, group):
    return {t['table_name']: t for t in value.get(group, []) if t['database_name'] == db}


def check(text):
    print(f'PASS: {label} preflight metadata {text}', flush=True)


def tso():
    return int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))


try:
    print('Preflight metadata artifacts: ' + str(run), flush=True)
    sql(f'''CREATE DATABASE `{db}`;
      CREATE TABLE `{db}`.pk(id INT PRIMARY KEY CLUSTERED);
      CREATE TABLE `{db}`.composite(a INT,b INT,PRIMARY KEY(a,b) CLUSTERED);
      CREATE TABLE `{db}`.nonclustered(id INT PRIMARY KEY NONCLUSTERED);
      CREATE TABLE `{db}`.nokey(id INT);
      CREATE TABLE `{db}`.nullable(n INT UNIQUE);
      CREATE TABLE `{db}`.uk(n INT NOT NULL UNIQUE);
      CREATE TABLE `{db}`.mixed_nullable(a INT NOT NULL,b INT,UNIQUE KEY u(a,b));
      CREATE TABLE `{db}`.expr(n INT NOT NULL,UNIQUE KEY only_expr((n+1)));
      CREATE TABLE `{db}`.virtual_key(n INT,g INT AS(n*2) VIRTUAL NOT NULL,UNIQUE KEY u(g));
      CREATE TABLE `{db}`.stored_key(n INT,g INT AS(n*2) STORED NOT NULL,UNIQUE KEY u(g));
      CREATE TABLE `{db}`.vector(id INT PRIMARY KEY,v VECTOR(3));
      CREATE TABLE `{db}`.part(id INT PRIMARY KEY) PARTITION BY RANGE(id)
        (PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN MAXVALUE);
      CREATE TABLE `{db}`.global_key(id INT PRIMARY KEY,n INT NOT NULL,UNIQUE KEY u(n) GLOBAL)
        PARTITION BY HASH(id) PARTITIONS 2;
      CREATE TABLE `{db}`.`Σ`(id INT PRIMARY KEY);
      CREATE TABLE `{db}`.`ς`(id INT PRIMARY KEY);
      CREATE TABLE `{db}`.`İ`(id INT PRIMARY KEY);
      CREATE VIEW `{db}`.v AS SELECT id FROM `{db}`.pk;
      CREATE SEQUENCE `{db}`.seq;''')
    server = launch()
    before = tso()
    original = catalog(body(before))
    eligible = ids(original, 'eligible_tables')
    ineligible = ids(original, 'ineligible_tables')
    assert set(ineligible) == {'nokey', 'nullable', 'mixed_nullable', 'expr'}, original
    assert {'pk', 'composite', 'nonclustered', 'uk', 'virtual_key', 'stored_key', 'vector',
            'part', 'global_key', 'v', 'Σ', 'ς', 'İ'} == set(eligible), original
    assert 'seq' in ids(original, 'all_tables') and 'seq' not in eligible
    assert eligible['part']['is_partition'] and eligible['global_key']['is_partition']
    assert len(ids(original, 'all_tables')) == 18
    check('classifies keys, nullable and expression indexes, views, sequences, partitions, global indexes and VECTOR without invoking the row decoder')

    assert catalog(body(before, force_replicate=True)) == original
    zero_status = settle_preflight_visibility()
    for empty_ts in [body(0), dict(replica_config=dict(filter=dict(rules=[db + '.*'])))]:
        if zero_status == 200:
            assert catalog(empty_ts) == {}
        else:
            catalog(empty_ts, expected=500)
    check('preserves native zero-TSO and force-replicate classification semantics')

    for rules, names in [([db + '.σ'], {'Σ'}), ([db + '.`σ`'], {'Σ'}),
                         ([db + './σ/'], {'Σ', 'ς'}), ([db + '.i'], {'İ'})]:
        value = catalog(body(before, rules))
        assert set(ids(value, 'eligible_tables')) == names, (rules, value)
    assert catalog(body(before, [db + '.σ'], case_sensitive=True)) == {}
    assert set(ids(catalog(body(before, [db + '.Σ'], case_sensitive=True)), 'eligible_tables')) == {'Σ'}
    check('matches native Unicode lowercase semantics for literal and regexp selectors')

    value = catalog(body(before, [db + '.*', '!' + db + '.pk', db + '.pk', '!' + db + '.nullable']))
    assert 'pk' in ids(value, 'eligible_tables') and 'nullable' not in ids(value, 'ineligible_tables')
    assert catalog(body(before, [db + '.*', '!' + db + '.*'])) == {}
    assert catalog(body(before, [db + '.missing'])) == {}
    assert catalog(body(before, ['# comment only'])) == {}
    assert catalog(body(before, [])) == catalog(body(before, ['*.*']))
    check('honors ordered schema/table exclusions, empty-rule defaults and all_tables batch selection')

    request = body(before)
    request['replica_config']['filter'].update(ignore_txn_start_ts=[1], event_filters=[
        dict(matcher=[db + '.*'], ignore_event=['insert', 'all ddl'], ignore_sql=['ALTER.*'],
             ignore_insert_value_expr='a deliberately uncompiled row expression')])
    assert catalog(request) == original
    for field, value in [('matcher', ['bad']), ('ignore_event', ['unsupported event']), ('ignore_sql', ['['])]:
        bad_request = body(before)
        bad_request['replica_config']['filter']['event_filters'] = [{field: value}]
        catalog(bad_request, expected=500 if field == 'ignore_event' else 400)
    check('validates event matchers, native event kinds and SQL regex while preserving deferred row expressions')

    for request in [dict(start_ts=-1), dict(start_ts='bad'), dict(replica_config=dict(case_sensitive='bad')),
                    body(before, ['db.[']), body(before, ['@server-file'])]:
        catalog(request, expected=400)
    assert catalog(body((1 << 64) - 1)) == original
    api('GET', '?keyspace=other', expected=400)
    check('rejects malformed types, invalid rules and server-file imports, and passes future timestamps through to TiKV')

    pd_only = dict(base, UPSTREAM='mysql://unavailable@127.0.0.1:1',
        DOWNSTREAM='mysql://unavailable@127.0.0.1:1', STATUS='http://127.0.0.1:1')
    other = launch(directory=run / 'pd-only', at=port+1, env=pd_only, cluster_id=cdc_cluster+'-pd-only')
    assert catalog(body(before), at=port+1) == original
    stop(other)
    check('reads the configured PD/TiKV catalog independently of unavailable SQL and STATUS endpoints')

    sql(f'''RENAME TABLE `{db}`.pk TO `{db}`.renamed;
        DROP TABLE `{db}`.nokey;
        TRUNCATE TABLE `{db}`.composite;
        ALTER TABLE `{db}`.nullable MODIFY n INT NOT NULL;
        CREATE TABLE `{db}`.new_table(id INT PRIMARY KEY);''')
    after = tso()
    changed = catalog(body(after))
    assert 'renamed' in ids(changed, 'eligible_tables') and 'pk' not in ids(changed, 'all_tables')
    assert 'nokey' not in ids(changed, 'all_tables') and 'new_table' in ids(changed, 'eligible_tables')
    assert 'nullable' in ids(changed, 'eligible_tables')
    assert ids(changed, 'eligible_tables')['composite']['table_id'] != eligible['composite']['table_id']
    assert catalog(body(before)) == original
    check('returns the original schema and IDs after RENAME, DROP, TRUNCATE, key changes and table creation at later TSOs')
    sql(f'DROP DATABASE `{db}`')
    assert catalog(body(tso())) == {} and catalog(body(before)) == original
    check('reads a dropped database from its historical metadata snapshot')

    batch_db = 'pf_batch_' + run.name.replace('.', '_').replace('-', '_')
    sql(f'CREATE DATABASE {batch_db}')
    for start in range(0, 1030, 40):
        sql(''.join(f'CREATE TABLE {batch_db}.t{i:04}(id INT PRIMARY KEY);'
                    for i in range(start, min(start + 40, 1030))))
    batch_ts = tso()
    full = catalog(body(batch_ts, [batch_db + '.*']))
    assert len(full['eligible_tables']) == len(full['all_tables']) == 1030
    ordered = sorted(full['all_tables'], key=lambda t: 'Table:' + str(t['table_id']))
    for index, size in [(0, 1024), (-1, 6)]:
        selected = catalog(body(batch_ts, [batch_db + '.' + ordered[index]['table_name']]))
        assert len(selected['eligible_tables']) == 1 and len(selected['all_tables']) == size, (index, selected)
    check('scans multiple TiKV pages and preserves the native 1024-table all_tables append behavior')

    def comparable(raw):
        encoded = bytearray()
        for offset_in_key in range(0, len(raw) // 8 * 8, 8):
            encoded.extend(raw[offset_in_key:offset_in_key+8]); encoded.append(255)
        tail = raw[len(raw) // 8 * 8:]
        encoded.extend(tail); encoded.extend(b'\0' * (8-len(tail))); encoded.append(247+len(tail))
        return bytes(encoded)

    with urllib.request.urlopen(base['STATUS'] + '/schema', timeout=10) as response:
        db_id = next(d['id'] for d in json.load(response) if d['db_name']['O'] == batch_db)
    prefix = b'm' + comparable(f'DB:{db_id}'.encode()) + (104).to_bytes(8, 'big')
    cut = comparable(prefix + comparable(f'Table:{ordered[500]["table_id"]}'.encode())).hex().upper()
    region_url = base['PD'] + '/pd/api/v1/region/key/' + cut + '?format=hex'
    with urllib.request.urlopen(region_url, timeout=10) as response:
        old_region = json.load(response)
    def split():
        request = urllib.request.Request(base['PD'] + '/pd/api/v1/regions/split', method='POST',
            data=json.dumps(dict(split_keys=[cut], retry_limit=5)).encode(),
            headers={'Content-Type': 'application/json'})
        with urllib.request.urlopen(request, timeout=40) as response:
            return json.load(response)
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        splitting = pool.submit(split)
        assert catalog(body(batch_ts, [batch_db + '.*'])) == full
        split_result = splitting.result(timeout=40)
    assert split_result['processed-percentage'] == 100, split_result
    with urllib.request.urlopen(region_url, timeout=10) as response:
        new_region = json.load(response)
    evidence['region_split'] = dict(key=cut, before=old_region, after=new_region, response=split_result)
    (run / 'region-split.json').write_text(json.dumps(evidence['region_split'], indent=2) + '\n')
    assert old_region['start_key'].upper() != cut and new_region['start_key'].upper() == cut
    assert (new_region['id'] != old_region['id']
            or new_region['epoch']['version'] > old_region['epoch']['version'])
    assert catalog(body(batch_ts, [batch_db + '.*'])) == full
    check('reads a complete fixed-TSO catalog across a real metadata Region split')

    (run / 'comparison.json').write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + '\n')
finally:
    cleanup()
