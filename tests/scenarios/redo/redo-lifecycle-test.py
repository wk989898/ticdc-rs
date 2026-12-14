#!/usr/bin/env python3
"""Redo catalog lifecycle, partition ID changes, scoped DROP DATABASE, offline DDL."""
from control_test import *
import sqlite3

name=run.name.replace('.','_').replace('-','_')
db='redo_life_'+name;other=db+'_moved'
archive=run/'archive';uri=archive.as_uri()
base.pop('SINK_URI',None);base.pop('KAFKA_ROUTES_JSON',None)
base.update(SNAPSHOT='1',SORTER_DIR=str(run/'sorter'))
offline=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1')
rules=[f'{db}.*',f'{other}.*',f'!{db}.keep']

def meta():
    with sqlite3.connect(archive/'archive.sqlite') as conn:
        row=conn.execute('SELECT json FROM state').fetchone()
        if row is None:raise sqlite3.OperationalError('archive is not initialized')
        return json.loads(row[0])

def capture():
    log=open(run/f'capture-{len(servers)}.log','w')
    args=[str(root/'target/debug/ticdc-rs'),'redo','capture','--storage',uri,'--no-apply']
    for rule in rules:args+=['--filter',rule]
    proc=subprocess.Popen(args,env=base,stdout=log,stderr=log);servers.append((proc,log));return proc

def capture_stop():
    proc=capture();ts=int(sql('BEGIN; SELECT @@tidb_current_ts; ROLLBACK'))
    def ready():
        assert proc.poll() is None,(proc.returncode,run)
        try:
            state=meta()
            return state['capture']['snapshot_done'] and state['resolved']>=ts
        except sqlite3.Error:return False
    wait(ready,'redo lifecycle captured',attempts=1200);stop(proc)

def apply():
    result=subprocess.run([str(root/'target/debug/ticdc-rs'),'redo','apply','--format=json','--storage',uri],env=offline,text=True,capture_output=True,timeout=120)
    assert result.returncode==0,(result.stderr,run)

def same(table,fields='id,n'):
    query=f'SELECT {fields} FROM {table} ORDER BY 1'
    assert sql(query)==sql(query,True),(query,sql(query),sql(query,True),run)

def check(description):print(f'PASS: {label} redo lifecycle {description}',flush=True)

try:
    print(f'Redo lifecycle artifacts: {run}',flush=True)
    sql(f'''CREATE DATABASE {db}; CREATE DATABASE {other};
      CREATE TABLE {db}.keep(id INT PRIMARY KEY CLUSTERED); INSERT INTO {db}.keep VALUES(999);
      CREATE TABLE {db}.p(id INT PRIMARY KEY CLUSTERED,n INT) PARTITION BY RANGE(id)
       (PARTITION p0 VALUES LESS THAN(10),PARTITION p1 VALUES LESS THAN(20),PARTITION p2 VALUES LESS THAN(30));
      INSERT INTO {db}.p VALUES(1,1),(11,11),(21,21)''')
    sql(f'CREATE DATABASE {db}; CREATE TABLE {db}.keep(id INT PRIMARY KEY); INSERT INTO {db}.keep VALUES(777)',True)
    capture_stop();apply();same(f'{db}.p')
    assert sql(f'SELECT id FROM {db}.keep',True)=='777'
    check('archives partition snapshot physical IDs and honors ordered exclusions')
    original_archive,original_uri=archive,uri
    archive=run/'conflict';uri=archive.as_uri();capture_stop()
    result=subprocess.run([str(root/'target/debug/ticdc-rs'),'redo','apply','--format=json','--storage',uri],env=offline,text=True,capture_output=True,timeout=30)
    assert result.returncode!=0 and 'redo full snapshot requires an empty target' in result.stderr,(result.stderr,run)
    archive,uri=original_archive,original_uri;same(f'{db}.p')
    check('rejects a new full-snapshot archive over nonempty SQL data without its own preloaded baseline or delivery checkpoint')
    # Capture is stopped while source schemas/physical IDs change repeatedly.
    sql(f'''BEGIN; UPDATE {db}.p SET id=12,n=12 WHERE id=1; INSERT INTO {db}.p VALUES(25,25); COMMIT;
      ALTER TABLE {db}.p DROP PARTITION p0;
      ALTER TABLE {db}.p ADD PARTITION(PARTITION p3 VALUES LESS THAN(40));
      INSERT INTO {db}.p VALUES(31,31);
      ALTER TABLE {db}.p REORGANIZE PARTITION p1 INTO(PARTITION p10 VALUES LESS THAN(15),PARTITION p11 VALUES LESS THAN(20));
      ALTER TABLE {db}.p TRUNCATE PARTITION p2;
      INSERT INTO {db}.p VALUES(22,22);
      ALTER TABLE {db}.p REMOVE PARTITIONING;
      UPDATE {db}.p SET n=n+100''')
    capture_stop();apply();same(f'{db}.p')
    check('replays offline DROP/ADD/REORGANIZE/TRUNCATE PARTITION and REMOVE PARTITIONING through all physical-ID barriers')
    sql(f'''CREATE TABLE {db}.ephemeral(id INT PRIMARY KEY CLUSTERED,n INT);
      INSERT INTO {db}.ephemeral VALUES(1,1); DROP TABLE {db}.ephemeral;
      DROP DATABASE {db}; CREATE DATABASE {db};
      CREATE TABLE {db}.p(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {db}.p VALUES(9,900);
      RENAME TABLE {db}.p TO {other}.moved; UPDATE {other}.moved SET n=901''')
    capture_stop();apply();same(f'{other}.moved')
    assert sql(f'SELECT id FROM {db}.keep',True)=='777'
    assert sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name IN('p','ephemeral')",True)=='0'
    check('discovers ephemeral offline tables and scopes DROP DATABASE while following recreated and cross-database renamed tables')
finally:cleanup()
