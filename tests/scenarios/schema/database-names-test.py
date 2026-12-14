#!/usr/bin/env python3
"""Keep original database names through CDC discovery, rename and recovery."""
import hashlib
from control_test import *

binary=Path(os.environ.get('DATABASE_NAMES_BINARY',root/'target/debug/ticdc-rs')).resolve()
digest=hashlib.sha256(binary.read_bytes()).hexdigest()
stem='names_'+re.sub('[^A-Za-z0-9]','_',run.name)
src,dst=stem+'_MiXeD_库',stem+'_Other_É'
recreated=stem+'_MIXED_库'
checks=[]
receipt=dict(completed=False,checks=checks,target_backend=label,binary_sha256=digest)

def check(text):
    checks.append(text);print('PASS:',label,'database names',text,flush=True)

def caught(feed='main'):
    ts=int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
    def ready():
        value=info(feed);assert value['state']!='failed',value
        return value['snapshot_done'] and value['checkpoint_tso']>=ts
    wait(ready,'database-name source barrier',attempts=1800)

def source_jobs():
    rows=sql('SELECT HEX(job_meta) FROM mysql.tidb_ddl_history ORDER BY job_id DESC LIMIT 30')
    return [v for line in rows.splitlines() if stem in (v:=json.loads(bytes.fromhex(line)))['query']]

def exists(db,table):
    return sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE BINARY table_schema='{db}' AND BINARY table_name='{table}'",True)=='1'

def same(db,table):
    query=f'SELECT * FROM `{db}`.`{table}` ORDER BY id'
    assert sql(query)==sql(query,True),(query,run)

def defaults(db,target=False):
    return sql(f"SELECT REPLACE(DEFAULT_CHARACTER_SET_NAME,'utf8mb3','utf8'),REPLACE(DEFAULT_COLLATION_NAME,'utf8mb3','utf8') FROM information_schema.schemata WHERE BINARY schema_name='{db}'",target)

try:
    print('Database-name artifacts:',run,flush=True)
    server=launch(binary=binary)
    boot=stem+'_Snapshot_库'
    sql(f'CREATE DATABASE `{boot}` CHARACTER SET latin1 COLLATE latin1_bin;'
        f'CREATE TABLE `{boot}`.Baseline(id INT PRIMARY KEY,n INT) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;'
        f'INSERT INTO `{boot}`.Baseline VALUES(9,90)')
    api('POST',body=dict(changefeed_id='boot',table=boot+'.Baseline'),expected=201)
    caught('boot');same(boot,'Baseline')
    assert defaults(boot)==defaults(boot,True)=='latin1\tlatin1_bin'
    api('DELETE','/boot')
    check('snapshot bootstrap copies the source database defaults even when the table declares a different charset')
    api('POST',body=dict(changefeed_id='main',filter=dict(rules=[src+'.*',dst+'.*',recreated+'.*']),snapshot=False),expected=201)
    sql(f'CREATE DATABASE `{src}`;CREATE DATABASE `{dst}`;'
        f'CREATE TABLE `{src}`.Keep(id INT PRIMARY KEY,n INT);INSERT INTO `{src}`.Keep VALUES(1,10),(2,20)')
    caught()
    receipt['initial_jobs']=source_jobs()
    assert exists(src,'Keep'),'new table in original-case database was skipped: '+str(run)
    same(src,'Keep')
    assert not sql(f"SELECT COUNT(*) FROM information_schema.schemata WHERE BINARY schema_name='{src.lower()}'",True)=='1'
    check('a case-sensitive filtered feed discovers a new table under the DBInfo original name and applies both real rows')

    sql(f'RENAME TABLE `{src}`.Keep TO `{dst}`.Moved;UPDATE `{dst}`.Moved SET n=21 WHERE id=2')
    caught();same(dst,'Moved')
    assert not exists(src,'Keep')
    check('cross-database RENAME retains the original destination spelling and subsequent row values')

    sql(f'CREATE TABLE `{src}`.A(id INT PRIMARY KEY,n INT);CREATE TABLE `{dst}`.B(id INT PRIMARY KEY,n INT);'
        f'INSERT INTO `{src}`.A VALUES(3,30);INSERT INTO `{dst}`.B VALUES(4,40);'
        f'RENAME TABLE `{src}`.A TO `{dst}`.A2,`{dst}`.B TO `{src}`.B2')
    caught();same(dst,'A2');same(src,'B2')
    check('one multi-table cross-database rename resolves every involving-schema reference to its source metadata name')

    sql(f'CREATE TABLE `{src}`.Copied LIKE `{dst.swapcase()}`.Moved;INSERT INTO `{src}`.Copied VALUES(6,60)')
    caught();same(src,'Copied')
    check('CREATE LIKE resolves a cross-database dependency whose SQL spelling differs from DBInfo')

    api('POST','/main/pause');stop(server,crash=True)
    sql(f'CREATE TABLE `{dst}`.Offline(id INT PRIMARY KEY,n INT);INSERT INTO `{dst}`.Offline VALUES(5,50)')
    server=launch(binary=binary);api('POST','/main/resume');caught();same(dst,'Offline')
    assert info('main')['rows_copied']==0
    check('restart rebuilds database-name metadata at the retained checkpoint and discovers offline DDL without a snapshot')
    sql(f'DROP DATABASE `{src}`;CREATE DATABASE `{recreated}`;'
        f'CREATE TABLE `{recreated}`.Fresh(id INT PRIMARY KEY,n INT);INSERT INTO `{recreated}`.Fresh VALUES(7,70)')
    caught();same(recreated,'Fresh');same(dst,'Moved')
    assert not exists(src,'B2') and not exists(src,'Copied')
    check('DROP followed by CREATE replaces the source database ID and original spelling without disturbing another database')
    receipt['jobs']=source_jobs()
    api('DELETE','/main')

    single,other=stem+'_ΟΣ',stem+'_İ_库'
    sql(f'CREATE DATABASE `{single}` CHARACTER SET latin1 COLLATE latin1_bin')
    api('POST',body=dict(changefeed_id='one',table=single+'.Start',snapshot=False),expected=201)
    sql(f'CREATE TABLE `{single}`.Start(id INT PRIMARY KEY,n INT);INSERT INTO `{single}`.Start VALUES(8,80)')
    caught('one');same(single,'Start')
    assert defaults(single)==defaults(single,True)=='latin1\tlatin1_bin'
    check('the single-table reader discovers CREATE in a Greek database using source names and database defaults')
    sql(f'CREATE DATABASE `{other}` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;RENAME TABLE `{single}`.Start TO `{other}`.Moved;UPDATE `{other}`.Moved SET n=81')
    caught('one');same(other,'Moved');assert not exists(single,'Start')
    assert defaults(other)==defaults(other,True)=='utf8mb4\tutf8mb4_unicode_ci'
    check('the single-table reader bootstraps a new Unicode destination with its source database defaults before RENAME')
    api('POST','/one/pause');stop(server,crash=True)
    sql(f'ALTER TABLE `{other}`.Moved ADD extra INT DEFAULT 9;UPDATE `{other}`.Moved SET extra=90')
    server=launch(binary=binary);api('POST','/one/resume');caught('one');same(other,'Moved')
    assert info('one')['rows_copied']==0
    check('a restarted single-table reader retains the renamed database and applies offline ALTER without recopying rows')
    api('DELETE','/one')
    receipt['completed']=True
finally:
    cleanup()
    receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==digest,
                   owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print('Receipt:',run/'verification.json',flush=True)
