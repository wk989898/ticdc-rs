#!/usr/bin/env python3
"""Real view DDL: historical bootstrap, filtering, durable recovery and redo."""
import shared_sql_target as target
target.start()
from control_test import *
import hashlib,sqlite3

binary=Path(os.environ.get('VIEW_BINARY',root/'target/debug/ticdc-rs')).resolve()
db='view_'+re.sub('[^A-Za-z0-9]','_',run.name);other=db+'_other'
checks=[];commands=[];observations=[]
receipt=dict(completed=False,checks=checks,commands=commands,observations=observations,binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),target_backend=label)

def check(text):checks.append(text);print('PASS:',label,'views',text,flush=True)
def barrier():return int(sql('BEGIN;SELECT @@tidb_current_ts;ROLLBACK'))
def caught(feed='main'):
    ts=barrier()
    def ready():
        value=info(feed);assert value['state']!='failed',(value,run)
        return value['snapshot_done'] and value['checkpoint_tso']>=ts
    wait(ready,'view DDL barrier',attempts=1800)
def exists(name):
    schema,table=name.split('.')
    return sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE BINARY TABLE_SCHEMA='{schema}' AND BINARY TABLE_NAME='{table}'",True)=='1'
def same(name,cols='id,n'):
    query=f'SELECT {cols} FROM {name} ORDER BY 1,2';left,right=sql(query),sql(query,True);assert left==right,(name,left,right,run);return right
def launch_server():return launch(binary=binary)
def create_objects(db,other):
    sql(f'''CREATE DATABASE {db};CREATE DATABASE {other};USE {db};
      CREATE TABLE a(id INT PRIMARY KEY,n VARCHAR(30));INSERT INTO a VALUES(1,'first'),(2,'second'),(3,'third');
      CREATE TABLE child(id INT PRIMARY KEY);INSERT INTO child VALUES(1),(2),(3);
      CREATE VIEW correlated AS SELECT a.id AS id,(SELECT n FROM child WHERE child.id=a.id) AS n FROM a;
      CREATE VIEW local_check AS SELECT id,n FROM a WHERE id>=2 WITH LOCAL CHECK OPTION;
      CREATE VIEW zz_base AS SELECT id,n FROM a;
      CREATE VIEW aa_dep AS SELECT id,n FROM zz_base WHERE id>1;
      CREATE VIEW {other}.cross_view AS SELECT a.id AS id,a.n AS n FROM a;
      CREATE VIEW skip_view AS SELECT id,n FROM a;
      SET SESSION sql_mode='NO_BACKSLASH_ESCAPES';
      CREATE VIEW `escaped` AS SELECT id,CONCAT(n,_utf8mb4'quote''s\\tail') AS n FROM a''')
def command(exe,*args):

    env=dict(base,UPSTREAM='mysql://root@127.0.0.1:1',PD='http://127.0.0.1:1',STATUS='http://127.0.0.1:1',TOKIO_WORKER_THREADS='4')
    p=subprocess.run([str(exe),*map(str,args)],env=env,text=True,capture_output=True,timeout=180)
    log=run/f'command-{len(commands)}.log';log.write_text(p.stdout+p.stderr)
    commands.append(dict(binary=str(exe),arguments=list(map(str,args)),exit_code=p.returncode,log=str(log)))
    assert p.returncode==0,(log,p.stderr[-5000:],run)

try:
    print('View DDL artifacts:',run,flush=True)
    create_objects(db,other)
    server=launch_server()
    api('POST',body=dict(changefeed_id='main',filter=dict(rules=[db+'.*',other+'.*','!'+db+'.skip*'])),expected=201)
    caught()
    for name in [db+'.zz_base',db+'.aa_dep',other+'.cross_view',db+'.escaped',db+'.correlated',db+'.local_check']:same(name)
    assert not exists(db+'.skip_view') and len(info('main')['tables'])==2
    state=json.loads(sql(f"SELECT schema_json FROM tidb_cdc.checkpoints WHERE feed='{key('main')}'",True));assert len(state['views'])==6
    receipt['snapshot_rows']={name:same(name) for name in [db+'.zz_base',db+'.aa_dep',other+'.cross_view',db+'.escaped',db+'.correlated',db+'.local_check']}
    check('fixed-TSO bootstrap orders dependent views after base tables, preserves cross-database references and NBE literals, and allocates row dispatchers only to base tables')
    sql(f"USE {db};INSERT INTO a VALUES(4,'fourth');CREATE OR REPLACE VIEW {other}.cross_view AS SELECT a.id AS id,a.n AS n FROM a WHERE a.id>=2")
    caught();same(other+'.cross_view');same(db+'.aa_dep')
    stop(server,crash=True);server=launch_server();caught();same(other+'.cross_view')
    check('CREATE OR REPLACE persists the latest definition and source rows through a real server restart')
    sql(f'CREATE ALGORITHM=MERGE DEFINER=CURRENT_USER SQL SECURITY INVOKER VIEW {db}.options_view AS SELECT id,n FROM {db}.a')
    caught();same(db+'.options_view')
    assert sql(f"SELECT COUNT(*) FROM information_schema.views WHERE table_schema='{db}' AND table_name='options_view' AND DEFINER=CURRENT_USER() AND SECURITY_TYPE='INVOKER'",True)=='1'
    check('explicit algorithm and INVOKER security are preserved while CURRENT_USER resolves to the destination SQL account')

    api('POST','/main/pause')
    sql(f'CREATE VIEW {db}.conflict AS SELECT id,n FROM {db}.a WHERE id>=2')
    sql(f'CREATE VIEW {db}.conflict AS SELECT id,n FROM {db}.a WHERE id>999',True)
    api('POST','/main/resume')
    wait(lambda:info('main')['state']=='failed','view definition conflict',attempts=1800)
    failed=info('main');assert 'view SELECT definition' in failed['error'],(failed,run)
    pending=int(sql(f"SELECT ts FROM tidb_cdc.pending_ddl WHERE feed='{key('main')}'",True));assert failed['checkpoint_tso']==pending-1
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.schema_history WHERE feed='{key('main')}' AND ts={pending}",True)=='0'
    receipt['conflict']=dict(state=failed,pending_ts=pending)
    check('an existing conflicting view cannot turn native ignorable CREATE into a false success; the durable intent and T-1 remain unacknowledged')
    sql(f'DROP VIEW {db}.conflict',True);stop(server,crash=True);server=launch_server();api('POST','/main/resume');caught();same(db+'.conflict')
    assert sql(f"SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed='{key('main')}'",True)=='0'
    check('repair and restart replay the exact retained view DDL and publish its catalog/history checkpoint only after definition validation')

    sql(f'CREATE VIEW {db}.skip_later AS SELECT id,n FROM {db}.a;DROP VIEW {db}.conflict,{db}.skip_later,{other}.cross_view')
    caught();assert not any(exists(name) for name in [db+'.conflict',db+'.skip_later',other+'.cross_view'])
    same(db+'.zz_base')
    check('multi-object DROP VIEW is scoped to each source job and honors both include and exclude rules')
    sql(f'CREATE VIEW {other}.owned AS SELECT id,n FROM {db}.a');caught();same(other+'.owned')
    sql(f'CREATE TABLE {other}.unowned(id INT PRIMARY KEY);INSERT INTO {other}.unowned VALUES(7)',True)
    sql(f'DROP DATABASE {other}');caught();assert exists(other+'.unowned') and not exists(other+'.owned')
    check('scoped DROP DATABASE removes owned views while retaining an unrelated target table')
    sql(f'DROP DATABASE {db}');caught()
    assert sql(f"SELECT COUNT(*) FROM information_schema.schemata WHERE BINARY SCHEMA_NAME='{db}'",True)=='0'
    api('DELETE','/main');stop(server)
    check('a fully owned database including its views is dropped as a whole without leaving invalid view objects')

    # A view-only selector can bootstrap against preloaded, unselected inputs.
    isolated=db+'_only';sql(f'CREATE DATABASE {isolated};CREATE TABLE {isolated}.a(id INT PRIMARY KEY,n INT);INSERT INTO {isolated}.a VALUES(1,7);CREATE VIEW {isolated}.v AS SELECT id,n FROM {isolated}.a')
    sql(f'CREATE DATABASE {isolated};CREATE TABLE {isolated}.a(id INT PRIMARY KEY,n INT);INSERT INTO {isolated}.a VALUES(1,7)',True)
    server=launch_server();api('POST',body=dict(changefeed_id='only',filter=dict(rules=[isolated+'.v'])),expected=201);caught('only');same(isolated+'.v')
    assert info('only')['tables']==[]
    sql(f'CREATE OR REPLACE VIEW {isolated}.v AS SELECT id,n+1 AS n FROM {isolated}.a');caught('only');same(isolated+'.v');api('DELETE','/only')
    sql(f'DROP VIEW {isolated}.v',True)
    api('POST',body=dict(changefeed_id='preloaded',snapshot=False,filter=dict(rules=[isolated+'.v'])),expected=201);caught('preloaded');assert not exists(isolated+'.v')
    sql(f'CREATE OR REPLACE VIEW {isolated}.v AS SELECT id,n+2 AS n FROM {isolated}.a');caught('preloaded');same(isolated+'.v');api('DELETE','/preloaded');stop(server)
    check('an empty row catalog still snapshots and observes an exactly selected view using its preloaded external dependency; native no-snapshot mode waits for future view DDL')

    redo=db+'_redo';aux=redo+'_other';create_objects(redo,aux)
    archive=run/'archive';env=dict(base,SNAPSHOT='1',SORTER_DIR=str(run/'sorter'),DOWNSTREAM=base['DOWNSTREAM']+'?time-zone=UTC')
    log=open(run/'capture.log','w');proc=subprocess.Popen([str(binary),'redo','capture','--storage',archive.as_uri(),'--no-apply','--filter',redo+'.*','--filter',aux+'.*','--filter','!'+redo+'.skip*'],env=env,stdout=log,stderr=log);servers.append((proc,log))
    def captured():
        ts=barrier()
        def ready():
            assert proc.poll() is None,(proc.returncode,run)
            try:
                with sqlite3.connect(archive/'archive.sqlite') as c:meta=json.loads(c.execute('SELECT json FROM state').fetchone()[0])
                return meta['capture']['snapshot_done'] and meta['resolved']>=ts
            except (sqlite3.Error,TypeError):return False
        wait(ready,'view redo frontier',attempts=1800)
    captured()
    with sqlite3.connect(archive/'archive.sqlite') as c:
        meta=json.loads(c.execute('SELECT json FROM state').fetchone()[0]);baseline=meta['capture']['baseline'];views=len(meta['capture']['catalog']['views'])
        stamps=sorted({int.from_bytes(ts,'big') for kind,ts in c.execute('SELECT kind,ts FROM events') if kind==2 and int.from_bytes(ts,'big')<baseline})
    assert meta['base']==baseline-views-3 and len(stamps)==views+2 and stamps[-1]==baseline-1,(stamps,meta,run)
    receipt['bootstrap_boundaries']=dict(base=meta['base'],baseline=baseline,views=views,ddl_ts=stamps)
    sql(f"UPDATE {redo}.a SET n='after' WHERE id=2;CREATE OR REPLACE VIEW {aux}.cross_view AS SELECT a.id AS id,a.n AS n FROM {redo}.a WHERE a.id>=2;DROP VIEW {redo}.aa_dep;CREATE VIEW {redo}.fresh AS SELECT id,n FROM {redo}.zz_base WHERE id<3")
    captured()
    sql(f'CREATE ALGORITHM=MERGE DEFINER=CURRENT_USER SQL SECURITY INVOKER VIEW {redo}.options_view AS SELECT id,n FROM {redo}.a')
    captured();stop(proc)
    expected={name:sql(f'SELECT id,n FROM {name} ORDER BY 1,2') for name in [redo+'.zz_base',redo+'.escaped',redo+'.fresh',redo+'.options_view',redo+'.correlated',redo+'.local_check',aux+'.cross_view']};receipt['redo_expected']=expected
    native={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in archive.iterdir() if p.suffix in ['.log','.meta']};receipt['archive_inputs']=native
    sql(f'DROP DATABASE {redo};DROP DATABASE {aux}')
    command(binary,'redo','apply','--storage',archive.as_uri(),'--sink-uri',env['DOWNSTREAM'])
    for name,rows in expected.items():assert sql(f'SELECT id,n FROM {name} ORDER BY 1,2',True)==rows,(name,run)
    assert not exists(redo+'.aa_dep') and not exists(redo+'.skip_view')
    check('source-independent Rust redo restores historical views, dependency order, replacement and DROP alongside their exact base-table data')
    command(binary,'redo','apply','--storage',archive.as_uri(),'--sink-uri',env['DOWNSTREAM'])
    check('a second redo replay preserves the acknowledged view/data result')
    sql(f'DROP DATABASE {redo};DROP DATABASE {aux}',True)
    receipt['completed']=True
finally:
    if not receipt['completed']:
        for downstream in [False,True]:
            try:
                definitions=sql(f"SELECT TABLE_SCHEMA,TABLE_NAME,VIEW_DEFINITION,SECURITY_TYPE,DEFINER,CHECK_OPTION FROM information_schema.views WHERE TABLE_SCHEMA LIKE '{db}%' ORDER BY 1,2",downstream)
                observations.append(dict(target=downstream,definitions=definitions))
            except AssertionError as error:observations.append(dict(target=downstream,error=str(error)))
        try:
            jobs=sql(f"SELECT CAST(job_meta AS CHAR) FROM mysql.tidb_ddl_history WHERE db_name LIKE '{db}%' AND table_name IN ('escaped','aa_dep','zz_base','cross_view','correlated') ORDER BY job_id")
            (run/'source-view-jobs.jsonl').write_text(jobs+'\n')
        except AssertionError:pass
    cleanup();target.stop();receipt.update(binary_unchanged=hashlib.sha256(binary.read_bytes()).hexdigest()==receipt['binary_sha256'],owned_processes_stopped=all(p.poll() is not None for p,_ in servers))
    (run/'verification.json').write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+'\n');print('Receipt:',run/'verification.json',flush=True)
