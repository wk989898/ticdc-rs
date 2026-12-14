"""Live filter replacement across acknowledged SQL work, crash and re-add."""
from pathlib import Path
import base64,concurrent.futures,copy,hashlib,http.client,json,os,time,urllib.error,urllib.request
import control_test as c
import shared_sql_target as target
binary=Path(os.environ["SELECTION_RUNTIME_BINARY"]).resolve()
def sha(p):
 with Path(p).open("rb") as f:return hashlib.file_digest(f,"sha256").hexdigest()
def ref(p):return dict(path=str(p),sha256=sha(p))
native_edits=os.environ.get("SELECTION_NATIVE_CONFIG_EDITS","0")=="1"
checks=[];proofs=[];digest=sha(binary)
receipt=dict(native_config_import=native_edits,completed=False,binary=ref(binary),driver=ref(__file__),checks=checks,proofs=proofs,full_goal_complete=False)
def request(method,path,body=None):
 value=None if body is None else json.dumps(body).encode()
 req=urllib.request.Request(f"http://127.0.0.1:{c.port}/api/v2/changefeeds"+path,method=method,data=value,headers={"Content-Type":"application/json"})
 try:response=urllib.request.urlopen(req,timeout=45)
 except urllib.error.HTTPError as error:response=error
 with response:
  result=json.load(response);assert response.status==200,(method,path,response.status,result)
  return result
def info():return request("GET","/selection")
def now():return int(c.sql("BEGIN;SELECT @@tidb_current_ts;ROLLBACK"))
def wait(check,description):
 def guarded():
  state=info();assert state["state"]!="failed",state
  return check()
 c.wait(guarded,description,attempts=1200)
def caught():
 point=now();wait(lambda:info()["checkpoint_ts"]>=point,"selection live checkpoint barrier");return point
def key():
 manifest=json.loads((c.run/"state/changefeeds.json").read_text())
 return f"{manifest['binding']['cluster_id']}:managed:{manifest['controller_id']}:selection"
def root_checkpoint():return int(c.sql(f"SELECT ts FROM tidb_cdc.checkpoints WHERE feed='{key()}'",True))
def catalog():
 return json.loads(c.sql(f"SELECT schema_json FROM tidb_cdc.checkpoints WHERE feed='{key()}'",True))
def members():
 return {m["schema"]["table_name"]:m["key"] for m in catalog()["tables"]}
def rows(table,down=True):
 columns="n,marker" if table=="a" else "id,n"
 return c.sql(f"SELECT {columns} FROM {db}.{table} ORDER BY "+("n,marker" if table=="a" else "id"),down)
def passed(message,**proof):
 checks.append(message);proofs.append(dict(stage=message,**proof));print("PASS: selection live",message,flush=True)
def replace_selection(rules):
 if not native_edits:
  request("PUT","/selection",dict(replica_config=dict(force_replicate=True,filter=dict(rules=rules))))
  return
 # Exercise an external native etcd edit. The Rust API never receives the
 # replacement configuration; Resume must import and validate the real record.
 path=f"/tidb/cdc/{c.cdc_cluster}/default/changefeed/info/selection"
 kvs=c.etcd_request("range",dict(key=c.encoded(path))).get("kvs",[])
 assert len(kvs)==1,kvs
 before=json.loads(base64.b64decode(kvs[0]["value"]))
 assert before["state"]=="stopped",before
 after=copy.deepcopy(before);after["config"]["filter"]["rules"]=rules
 transaction=c.etcd_request("txn",dict(
  compare=[dict(key=c.encoded(path),target="MOD",result="EQUAL",mod_revision=kvs[0]["mod_revision"])],
  success=[dict(request_put=dict(key=c.encoded(path),value=c.encoded(json.dumps(after))))],
  failure=[]))
 assert transaction["succeeded"],transaction
 proofs.append(dict(stage="external_native_config_edit",key=path,revision=kvs[0]["mod_revision"],before=before,after=after))
 request("POST","/selection/resume",{})
 # Resume publishes intent and queues worker startup asynchronously, as in Go.
 # Observe SQL selection adoption before requesting the next pause.
 wait(lambda:catalog()["filter"]["rules"]==rules,"resumed worker consumes imported selection")
 request("POST","/selection/pause")
 persisted=c.etcd_request("range",dict(key=c.encoded(path)))["kvs"]
 assert json.loads(base64.b64decode(persisted[0]["value"]))["config"]["filter"]["rules"]==rules
db="selection_"+hashlib.sha256(c.run.name.encode()).hexdigest()[:12]
old_rules=[db+".a",db+".b"];first_rules=[db+".a",db+".c"];second_rules=[db+".b",db+".c"]
first=second=None;lock=None;pool=concurrent.futures.ThreadPoolExecutor(max_workers=1)
try:
 assert c.is_mysql,"receipt-ahead-of-root test requires the owned MySQL READ lock"
 target.start()
 setup=f"CREATE DATABASE {db};CREATE TABLE {db}.a(n INT,marker INT);CREATE TABLE {db}.b(id INT PRIMARY KEY,n INT);CREATE TABLE {db}.c(id INT PRIMARY KEY,n INT)"
 c.sql(setup);c.sql(setup,True)
 c.sql(f"INSERT INTO {db}.c VALUES(0,0)")
 first=c.launch(binary=binary)
 request("POST","",dict(changefeed_id="selection",sink_uri=c.base["DOWNSTREAM"]+"/?worker-count=2",replica_config=dict(force_replicate=True,filter=dict(rules=old_rules))))
 caught();initial_members=members()
 passed("native incremental selection starts without copying an excluded existing table",members=initial_members,checkpoint=root_checkpoint(),config=info()["config"])
 lock=c.read_lock("tidb_cdc.checkpoints")
 before=root_checkpoint()
 c.sql(f"INSERT INTO {db}.a VALUES(10,1),(10,1);INSERT INTO {db}.b VALUES(1,10)")
 c.wait(lambda:int(c.sql(f"SELECT COUNT(*) FROM tidb_cdc.dml_commits WHERE feed='{key()}' AND ts>{before} AND done",True))>=2,"two actual SQL receipts ahead of the locked root",attempts=1200)
 assert rows("a")=="10\t1\n10\t1" and rows("b")=="1\t10"
 maximum=int(c.sql(f"SELECT MAX(ts) FROM tidb_cdc.dml_commits WHERE feed='{key()}' AND ts>{before} AND done",True))
 assert maximum>before and root_checkpoint()==before
 passed("weak rows commit exactly once while their real SQL acknowledgements remain ahead of the global checkpoint",checkpoint=before,acknowledged_through=maximum,rows_a=rows("a"),rows_b=rows("b"))
 pending=pool.submit(request,"POST","/selection/pause")
 c.wait(lambda:json.loads((c.run/"state/changefeeds.json").read_text())["feeds"]["selection"]["state"]=="stopped","durable pause state before owner crash",attempts=600)
 paused_manifest=json.loads((c.run/"state/changefeeds.json").read_text())
 c.stop(first,crash=True);first=None
 try:pending.result(timeout=10)
 except (urllib.error.URLError,ConnectionError,http.client.RemoteDisconnected):pass
 c.unlock(*lock);lock=None
 assert root_checkpoint()==before
 second=c.launch(directory=c.run/"recovered",binary=binary)
 assert info()["state"]=="stopped"
 assert root_checkpoint()==before
 replace_selection(first_rules)
 drained=root_checkpoint();assert drained>=maximum,(before,maximum,drained)
 assert rows("a")=="10\t1\n10\t1" and rows("b")=="1\t10"
 assert catalog()["filter"]["rules"]==(first_rules if native_edits else old_rules)
 assert info()["config"]["filter"]["rules"]==first_rules
 passed("configuration update after pause crash drains old acknowledgements without replaying weak rows and retains the requested selection",pause_manifest=paused_manifest,checkpoint_before=before,acknowledged_through=maximum,checkpoint_after=drained,old_sql_catalog=catalog(),desired=info()["config"])
 c.sql(f"INSERT INTO {db}.a VALUES(20,2);INSERT INTO {db}.b VALUES(2,20);INSERT INTO {db}.c VALUES(2,20)")
 c.stop(second,crash=True);second=None
 second=c.launch(directory=c.run/"recovered-again",binary=binary)
 assert info()["state"]=="stopped" and info()["config"]["filter"]["rules"]==first_rules
 request("POST","/selection/resume",{})
 c.sql(f"INSERT INTO {db}.a VALUES(30,3);INSERT INTO {db}.b VALUES(3,30);INSERT INTO {db}.c VALUES(3,30)")
 caught()
 assert rows("a")=="10\t1\n10\t1\n20\t2\n30\t3",rows("a")
 assert rows("b")=="1\t10",rows("b")
 assert rows("c")=="2\t20\n3\t30",rows("c")
 active=members();assert active["a"]==initial_members["a"] and active["c"]>initial_members["b"] and "b" not in active
 assert c.sql(f"SELECT COUNT(*) FROM tidb_cdc.checkpoints WHERE feed='{key()}/table/{initial_members['b']}'",True)=="0"
 passed("owner restart consumes desired narrowing and widening at the checkpoint, preserving retained identities and exact weak-row multiplicities",members=active,rows={name:rows(name) for name in ["a","b","c"]},checkpoint=root_checkpoint())
 request("POST","/selection/pause")
 c.sql(f"INSERT INTO {db}.a VALUES(40,4);INSERT INTO {db}.b VALUES(4,40);INSERT INTO {db}.c VALUES(4,40)")
 replace_selection(second_rules)
 request("POST","/selection/resume",{})
 c.sql(f"INSERT INTO {db}.a VALUES(50,5);INSERT INTO {db}.b VALUES(5,50);INSERT INTO {db}.c VALUES(5,50)")
 caught()
 assert rows("a")=="10\t1\n10\t1\n20\t2\n30\t3",rows("a")
 assert rows("b")=="1\t10\n4\t40\n5\t50",rows("b")
 assert rows("c")=="2\t20\n3\t30\n4\t40\n5\t50",rows("c")
 readded=members();assert readded["c"]==active["c"] and readded["b"]>active["c"] and "a" not in readded
 passed("re-adding a removed table allocates a fresh identity and skips all commits from its excluded interval",members=readded,rows={name:rows(name) for name in ["a","b","c"]},checkpoint=root_checkpoint())
 source_rows={name:rows(name,False) for name in ["a","b","c"]};target_rows={name:rows(name) for name in ["a","b","c"]}
 for side,values in [("source",source_rows),("target",target_rows)]:
  for name,value in values.items():(c.run/(side+"-"+name+".tsv")).write_text(value+"\n")
 request("DELETE","/selection")
 assert request("GET","")["items"]==[]
 assert {name:rows(name) for name in ["a","b","c"]}==target_rows
 assert c.sql("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='tidb_cdc'")=="0"
 passed("removal retains exact user rows and independent Source/Target exports without Source control-schema writes",source=source_rows,target=target_rows,exports=[ref(c.run/(side+"-"+name+".tsv")) for side in ["source","target"] for name in ["a","b","c"]])
 assert sha(binary)==digest
 receipt.update(completed=True,checks_count=len(checks),binary_unchanged=True)
except BaseException as error:
 receipt["error"]=repr(error);raise
finally:
 if lock is not None:
  try:c.unlock(*lock)
  except Exception:pass
 pool.shutdown(wait=True,cancel_futures=True)
 c.cleanup()
 receipt["owned_processes_stopped"]=all(p.poll() is not None for p,_ in c.servers)
 (c.run/"verification.json").write_text(json.dumps(receipt,indent=2)+"\n")
 print("SELECTION_LIVE_RECEIPT",c.run/"verification.json",receipt["completed"],flush=True)
