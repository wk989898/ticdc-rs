"""Private SQL targets keep registry migration tests separate from other feeds."""
import atexit
import socket
import control_test as c

proc=log=cid=None
cluster=[]
retired_sql=[]
stopped_sql_args=None

def stop_sql():
    """Stop the owned SQL endpoint while retaining its cluster and data."""
    global proc,stopped_sql_args
    if c.is_mysql:
        c.subprocess.run(['docker','stop','--time','10',cid],check=True,stdout=c.subprocess.DEVNULL)
        return dict(backend='MySQL',container=cid)
    assert proc is not None and proc.poll() is None
    assert all(p.poll() is None for p,_ in cluster)
    stopped_sql_args=list(proc.args)
    old=proc;old.terminate()
    try:old.wait(timeout=30)
    except c.subprocess.TimeoutExpired:old.kill();old.wait(timeout=10)
    retired_sql.append(old);proc=None
    return dict(backend='TiDB',pid=old.pid,exit_code=old.returncode,args=stopped_sql_args,cluster_pids=[p.pid for p,_ in cluster])

def restart_sql():
    """Restart only the endpoint stopped by stop_sql, preserving its storage."""
    global proc,stopped_sql_args
    if c.is_mysql:
        c.subprocess.run(['docker','start',cid],check=True,stdout=c.subprocess.DEVNULL)
        return dict(backend='MySQL',container=cid)
    assert proc is None and stopped_sql_args is not None
    assert all(p.poll() is None for p,_ in cluster)
    proc=c.subprocess.Popen(stopped_sql_args,env=dict(c.base,GOMAXPROCS='4'),stdout=log,stderr=log)
    args=stopped_sql_args;stopped_sql_args=None
    return dict(backend='TiDB',pid=proc.pid,args=args,cluster_pids=[p.pid for p,_ in cluster])

def stop():
    global proc,log,cid
    if proc is not None:
        proc.terminate()
        try:proc.wait(timeout=15)
        except c.subprocess.TimeoutExpired:proc.kill();proc.wait(timeout=10)
        proc=None
    if log is not None:log.close();log=None
    if cid is not None:
        result=c.subprocess.run(['docker','logs',cid],text=True,capture_output=True)
        (c.run/'private-mysql.log').write_text(result.stdout+result.stderr)
        result=c.subprocess.run(['docker','rm','-f',cid],text=True,capture_output=True)
        assert result.returncode==0,(result.stderr,c.run)
        cid=None
    for process,output in cluster:
        if process.poll() is None:process.terminate()
    for process,output in reversed(cluster):
        try:process.wait(timeout=15)
        except c.subprocess.TimeoutExpired:process.kill();process.wait(timeout=10)
        output.close()
    cluster.clear()

def start_tikv(version):
    pd_port,peer_port=2379+c.offset,2380+c.offset
    kv_port,kv_status=20160+c.offset,20180+c.offset
    for port in [pd_port,peer_port,kv_port,kv_status]:
        with socket.socket() as s:
            assert s.connect_ex(('127.0.0.1',port))!=0,('private cluster port is occupied',port)
    pd_config=c.run/'private-pd.toml';pd_config.write_text('[replication]\nmax-replicas=1\n')
    kv_config=c.run/'private-tikv.toml';kv_config.write_text('[storage.block-cache]\ncapacity="128MiB"\n[raftstore]\ncapacity="10GiB"\n')
    endpoint=f'http://127.0.0.1:{pd_port}'
    commands=[('pd',[
        '--name=private-pd',f'--data-dir={c.run}/private-pd',f'--config={pd_config}',
        f'--client-urls={endpoint}',f'--advertise-client-urls={endpoint}',
        f'--peer-urls=http://127.0.0.1:{peer_port}',f'--advertise-peer-urls=http://127.0.0.1:{peer_port}',
        f'--initial-cluster=private-pd=http://127.0.0.1:{peer_port}',f'--log-file={c.run}/private-pd.log']),
        ('tikv',[f'--addr=127.0.0.1:{kv_port}',f'--advertise-addr=127.0.0.1:{kv_port}',
        f'--status-addr=127.0.0.1:{kv_status}',f'--pd-endpoints={endpoint}',
        f'--data-dir={c.run}/private-tikv',f'--config={kv_config}',f'--log-file={c.run}/private-tikv.log'])]
    for component,args in commands:
        binary=c.subprocess.check_output(['tiup','--binary',component+':'+version],text=True).strip()
        output=open(c.run/f'private-{component}.stdout','w')
        env=dict(c.base,GOMAXPROCS='4') if component=='pd' else c.base
        process=c.subprocess.Popen([binary]+args,env=env,stdout=output,stderr=output)
        cluster.append((process,output));(c.run/f'private-{component}-pid').write_text(str(process.pid)+'\n')
    return ['--store=tikv',f'--path=127.0.0.1:{pd_port}']

def start():
    global proc,log,cid
    c.down_port=(13308 if c.is_mysql else 4004)+c.offset
    with socket.socket() as s:
        assert s.connect_ex(('127.0.0.1',c.down_port))!=0,('private SQL port is occupied',c.down_port)
    c.base['DOWNSTREAM']=f'mysql://root:{"ticdc-rs-demo" if c.is_mysql else ""}@127.0.0.1:{c.down_port}'
    print('Private shared SQL artifacts:',c.run,flush=True)
    if c.is_mysql:
        args=['docker','run','-d','--name',f'ticdc-rs-shared-{c.os.getpid()}','--cpus=4','--memory=2g','--network','host',
            '-e','MYSQL_ROOT_PASSWORD=ticdc-rs-demo','-e','MYSQL_ROOT_HOST=%',
            c.os.environ.get('MYSQL_IMAGE','sha256:9740de72513500a9764d9ab8f05599b6933b70b0bb001349d350737ecf18540d'),
            f'--port={c.down_port}','--bind-address=127.0.0.1']
        cid=c.subprocess.check_output(args,text=True).strip()
        (c.run/'private-mysql-container').write_text(cid+'\n')
    else:
        version=c.os.environ.get('SQL_TARGET_TIDB_VERSION','v8.5.8')
        binary=c.subprocess.check_output(['tiup','--binary','tidb:'+version],text=True).strip()
        storage=start_tikv(version)if c.os.environ.get('SQL_TARGET_TIKV')=='1'else['--store=unistore',f'--path={c.run}/private-target']
        config=c.run/'private-target.toml'
        contents=f'tmp-storage-path="{c.run}/private-spill"\n'
        if version:=c.os.environ.get('SQL_TARGET_SERVER_VERSION'):
            contents+='server-version='+c.json.dumps(version)+'\n'
        config.write_text(contents)
        args=[binary]+storage+['--host=127.0.0.1','--status-host=127.0.0.1',
            f'-P={c.down_port}',f'--status={10084+c.offset}',f'--socket={c.run}/private-target.sock',
            f'--temp-dir={c.run}/private-target-tmp',f'--config={config}',f'--log-file={c.run}/private-target.log']
        log=open(c.run/'private-target.stdout','w');proc=c.subprocess.Popen(args,env=dict(c.base,GOMAXPROCS='4'),stdout=log,stderr=log)
        (c.run/'private-target-pid').write_text(str(proc.pid)+'\n')
    def ready():
        if proc is not None:assert proc.poll() is None,c.run
        assert all(p.poll() is None for p,_ in cluster),c.run
        try:return c.sql('SELECT 1',True)=='1'
        except AssertionError:return False
    c.wait(ready,'private SQL target starts',attempts=1200)

atexit.register(stop)
