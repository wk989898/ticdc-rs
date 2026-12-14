#!/usr/bin/env python3
"""Forced keyless redo capture, replay, and durable recovery."""
from force_test import *
import sqlite3

base.pop('SINK_URI', None); base.pop('FORCE_REPLICATE', None)
base.update(SNAPSHOT='1', SNAPSHOT_BATCH_SIZE='3', SORTER_DIR=str(run/'sorter'))
db = 'force_redo_' + run.name.replace('.', '_').replace('-', '_')
archive = run/'archive'
offline = dict(base, UPSTREAM='mysql://root@127.0.0.1:1', PD='http://127.0.0.1:1', STATUS='http://127.0.0.1:1')

def check(text):print(f'PASS: {label} force redo {text}', flush=True)
def meta():
    with sqlite3.connect(archive/'archive.sqlite') as conn:
        row = conn.execute('SELECT json FROM state WHERE id=1').fetchone()
    return json.loads(row[0]) if row else None

def capture(directory=archive, rule=None):
    log = open(run/f'capture-{len(servers)}.log', 'w')
    proc = subprocess.Popen([str(root/'target/debug/ticdc-rs'), 'redo', 'capture', '--storage', directory.as_uri(),
        '--filter', rule or db+'.*', '--force-replicate', 'true', '--no-apply'], env=base, stdout=log, stderr=log)
    servers.append((proc, log))
    return proc

def captured(proc):
    barrier = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        assert proc.poll() is None, (proc.returncode, run)
        try:
            value = meta()
            return value and value['capture']['snapshot_done'] and value['resolved'] >= barrier
        except sqlite3.Error:return False
    wait(ready, 'keyless redo published barrier', attempts=1200)

def apply():
    result = subprocess.run([str(root/'target/debug/ticdc-rs'), 'redo', 'apply', '--storage', archive.as_uri(), '--downstream-uri', base['DOWNSTREAM']],
        env=offline, text=True, capture_output=True, timeout=120)
    assert result.returncode == 0, (result.stderr, run)

try:
    print(f'Force redo artifacts: {run}', flush=True)
    sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.a(p INT,n INT,txt VARCHAR(40) COLLATE utf8mb4_general_ci,j JSON) PARTITION BY RANGE(p)(PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN(MAXVALUE)); CREATE TABLE {db}.constant(g INT AS(1) VIRTUAL); INSERT INTO {db}.constant() VALUES(),(),(),(),()')
    sql(f'INSERT INTO {db}.a VALUES ' + ','.join(f"({1 if i<256 else 11},{i%5},'duplicate',JSON_ARRAY(1e0))" for i in range(512)))
    proc = capture()
    def partial():
        assert proc.poll() is None, (proc.returncode, run)
        try:return 0 < meta()['capture']['copied'] < 256
        except (sqlite3.Error, TypeError):return False
    wait(partial, 'partial keyless redo snapshot'); stop(proc, crash=True)
    first = meta(); baseline = first['capture']['baseline']
    assert not first['capture']['snapshot_done'] and first['resolved'] < baseline
    assert first['capture']['catalog']['force_replicate'] is True
    check('partial keyless snapshots remain below public resolved and persist hidden-rowid cursors plus force mode')
    sql(f'ALTER TABLE {db}.a ADD COLUMN extra INT DEFAULT 7; UPDATE {db}.a SET n=91 WHERE _tidb_rowid=1; DELETE FROM {db}.constant LIMIT 2')
    proc = capture(); captured(proc); stop(proc)
    assert meta()['capture']['baseline'] == baseline and meta()['capture']['copied'] == 517
    apply(); compare(db+'.a', "p,n,HEX(txt),j,JSON_TYPE(JSON_EXTRACT(j,'$[0]')),extra"); compare(db+'.constant', 'g')
    check('source-independent Rust replay restores duplicate multiplicities and generated-only rows after a snapshot kill plus offline DDL/DML')

    old = meta()
    changed = subprocess.run([str(root/'target/debug/ticdc-rs'), 'redo', 'capture', '--storage', archive.as_uri(), '--filter', db+'.*', '--force-replicate', 'false', '--no-apply'],
        env=base, text=True, capture_output=True, timeout=30)
    assert changed.returncode != 0 and 'binding changed' in changed.stderr, changed.stderr
    assert meta()['capture'] == old['capture'] and meta()['resolved'] == old['resolved']
    check('changing force mode cannot reuse an existing archive baseline or advance its published frontier')

    proc = capture()
    sql(f"SET tidb_enable_1pc=OFF; SET tidb_enable_async_commit=OFF; BEGIN; UPDATE {db}.a SET j=JSON_ARRAY(1),txt='A' WHERE _tidb_rowid=3; INSERT INTO {db}.a(p,n,txt,j) VALUES(1,NULL,NULL,NULL),(1,NULL,NULL,NULL); DELETE FROM {db}.a WHERE n=1 LIMIT 1; INSERT INTO {db}.constant() VALUES(),(); DELETE FROM {db}.constant LIMIT 1; COMMIT")
    captured(proc); stop(proc); apply()
    compare(db+'.a', "p,n,HEX(txt),j,JSON_TYPE(JSON_EXTRACT(j,'$[0]')),extra"); compare(db+'.constant', 'g')
    check('complete redo preimages preserve JSON numeric types, one-row deletes, NULL duplicates and generated-only counts across cross-table 2PC')
    sql(f'DROP TABLE {db}.a; CREATE TABLE {db}.a(n INT,txt VARCHAR(40)); INSERT INTO {db}.a VALUES(7,\'same\'),(7,\'same\'),(NULL,NULL)')
    proc = capture(); captured(proc); stop(proc); apply(); compare(db+'.a', 'n,HEX(txt)')
    check('DROP/CREATE identities retain force mode and replay a new keyless schema without inheriting a synthetic key')


    sql(f"CREATE TABLE {db}.managed(n INT,txt VARBINARY(40)); INSERT INTO {db}.managed VALUES(1,X'61'),(1,X'61'),(NULL,NULL),(NULL,NULL)")
    server = launch()
    cli('create', 'managed', '--table', db+'.managed', '--force-replicate', 'true', '--redo-storage', (run/'managed').as_uri(), '--paused')
    state = info('managed')
    assert state['replica_config']['force_replicate'] is True and state['replica_config']['consistent']['level'] == 'eventual'
    api('POST', '/managed/resume')
    def delivered(fields):
        state = info('managed'); assert state['state'] != 'failed', state
        if not state['snapshot_done']:return False
        if sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name='managed'",True)!='1':return False
        query=f'SELECT {fields} FROM {db}.managed ORDER BY 1,2'
        return sql(query)==sql(query,True)
    wait(lambda:delivered('n,HEX(txt)'), 'managed force baseline delivery')
    check('CLI combines force mode and managed redo without discarding either configuration and delivers duplicate snapshots')
    api('POST', '/managed/pause'); archive_uri=info('managed')['redo']['archive_uri']; stop(server, crash=True)
    sql(f"ALTER TABLE {db}.managed ADD COLUMN extra INT DEFAULT 7; UPDATE {db}.managed SET txt=X'62' WHERE _tidb_rowid=1; DELETE FROM {db}.managed WHERE n IS NULL LIMIT 1")
    server=launch(); assert info('managed')['state']=='stopped' and info('managed')['replica_config']['force_replicate'] is True
    api('POST', '/managed/resume')
    def resumed():
        if sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{db}' AND table_name='managed' AND column_name='extra'",True)!='1':return False
        return delivered('n,HEX(txt),extra')
    wait(resumed, 'managed keyless archive resume', attempts=1200)
    assert info('managed')['redo']['archive_uri']==archive_uri
    check('managed force/redo mode survives paused controller restart and replays offline DDL/DML into the same archive generation')
    api('DELETE', '/managed')
    assert list((run/'managed').rglob('*.log'))
    compare(db+'.managed', 'n,HEX(txt),extra')
    check('removing a managed forced feed retains its archive and exact replicated duplicate multiplicities')
finally:
    cleanup()
