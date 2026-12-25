#!/usr/bin/env python3
"""Functional-index redo recovery and source-independent replay by both Rust and upstream readers."""
from force_test import *
import sqlite3

base.pop('SINK_URI', None); base.pop('FORCE_REPLICATE', None)
base.update(SNAPSHOT='1', SNAPSHOT_BATCH_SIZE='3', SORTER_DIR=str(run/'sorter'))
db = 'expr_redo_' + run.name.replace('.', '_').replace('-', '_')
archive = run/'archive'
offline = dict(base, UPSTREAM='mysql://root@127.0.0.1:1', PD='http://127.0.0.1:1', STATUS='http://127.0.0.1:1')

def check(text): print(f'PASS: {label} expression redo {text}', flush=True)
def meta():
    with sqlite3.connect(archive/'archive.sqlite') as conn:
        row = conn.execute('SELECT json FROM state WHERE id=1').fetchone()
    return json.loads(row[0]) if row else None
def capture(rule=None, force=False):
    log = open(run/f'capture-{len(servers)}.log', 'w')
    proc = subprocess.Popen([str(root/'target/debug/ticdc-rs'), 'redo', 'capture', '--storage', archive.as_uri(), '--filter', rule or db+'.*', '--force-replicate', str(force).lower(), '--no-apply'], env=base, stdout=log, stderr=log)
    servers.append((proc, log)); return proc
def captured(proc):
    barrier = int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        assert proc.poll() is None, (proc.returncode, run)
        try:
            value = meta()
            return value and value['capture']['snapshot_done'] and value['resolved'] >= barrier
        except sqlite3.Error: return False
    wait(ready, 'functional-index redo published barrier', attempts=1200)
def apply():
    result = subprocess.run([str(root/'target/debug/ticdc-rs'), 'redo', 'apply', '--storage', archive.as_uri(), '--downstream-uri', base['DOWNSTREAM']], env=offline, text=True, capture_output=True, timeout=120)
    assert result.returncode == 0, (result.stderr, run)

try:
    print(f'Expression redo artifacts: {run}', flush=True)
    sql(f"CREATE DATABASE {db}; CREATE TABLE {db}.a(id INT PRIMARY KEY,n INT,s VARCHAR(30) COLLATE utf8mb4_bin,KEY mixed(s(3),(lower(s)),(n+1))); ALTER TABLE {db}.a ADD COLUMN tail ENUM('a','b') DEFAULT 'b'")
    for start in range(1, 513, 128):
        sql(f'INSERT INTO {db}.a(id,n,s) VALUES '+','.join(f"({i},{i},'AbC-{i}')" for i in range(start,start+128)))
    proc = capture()
    def partial():
        assert proc.poll() is None, (proc.returncode, run)
        try: return 0 < meta()['capture']['copied'] < 512
        except (sqlite3.Error, TypeError): return False
    wait(partial, 'partial functional-index redo snapshot'); stop(proc, crash=True)
    baseline = meta()['capture']['baseline']
    assert not meta()['capture']['snapshot_done'] and meta()['resolved'] < baseline
    sql(f"ALTER TABLE {db}.a DROP INDEX mixed; ALTER TABLE {db}.a ADD KEY next_expr ((n+2)); ALTER TABLE {db}.a ADD COLUMN e ENUM('x','y') DEFAULT 'y'; UPDATE {db}.a SET n=901,s='offline',tail='a',e='x' WHERE id=1")
    proc = capture(); captured(proc)
    assert meta()['capture']['baseline'] == baseline and meta()['capture']['copied'] == 512
    sql(f"UPDATE {db}.a SET id=600,n=NULL,s=NULL WHERE id=2; DELETE FROM {db}.a WHERE id=3; INSERT INTO {db}.a VALUES(700,7,'new','b','y'); ALTER TABLE {db}.a RENAME INDEX next_expr TO renamed")
    captured(proc); stop(proc)
    check('512-row partial capture resumes its original TSO through hidden-column index replacement, appended ENUM metadata and CDC')
    apply(); compare(db+'.a', 'id,n,HEX(s),tail,e')
    assert sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{db}' AND table_name='a'", True) == '5'
    assert sql(f"SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema='{db}' AND table_name='a' AND INDEX_NAME='renamed' AND EXPRESSION IS NOT NULL", True) == '1'
    check('source-independent Rust replay restores functional DDL and visible row types without exporting internal generated columns')
    apply(); compare(db+'.a', 'id,n,HEX(s),tail,e')
    check('replaying the same archive again leaves rows and expression indexes unchanged')
    archive = run/'mixed-archive'
    sql(f"CREATE TABLE {db}.mixed(n INT NOT NULL,s VARCHAR(30),UNIQUE KEY mixed(s,(n+1))); INSERT INTO {db}.mixed VALUES(1,'same'),(2,'same'),(3,NULL),(4,NULL)")
    proc = capture(db+'.mixed', True); captured(proc)
    sql(f"DELETE FROM {db}.mixed WHERE n=2; UPDATE {db}.mixed SET s='changed' WHERE n=4")
    captured(proc); stop(proc); apply(); compare(db+'.mixed', 'n,HEX(s)')
    check('forced mixed UNIQUE expression rows retain exact preimages through independent archive replay')
finally:
    cleanup()
