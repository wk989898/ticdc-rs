"""A finished changefeed includes exactly the history up to its target TSO."""

import json
import time
from urllib.error import URLError
from urllib.request import urlopen

from harness import Case
from sql import cdc_tables, connect, endpoint, rows


def status(case, feed):
    addr = f"{case.env['CDC_HOST']}:{case.env['CDC_PORT']}"
    with urlopen(f"http://{addr}/api/v2/changefeeds/{feed}?keyspace={case.env['KEYSPACE_NAME']}", timeout=10) as response:
        return json.load(response)


def checkpoint(case, feed, ts, *, finished=True, wait=True):
    deadline = time.monotonic() + (120 if wait else 0)
    while True:
        try:
            info = status(case, feed)
            if info["checkpoint_ts"] == ts and (not finished or info["state"] == "finished"):
                print(f"{feed} state={info['state']} checkpoint_ts={ts}", flush=True)
                return
            if info["state"] == "failed" or info["checkpoint_ts"] > ts:
                raise AssertionError(f"{feed} expected checkpoint {ts}, got {info}")
        except (URLError, TimeoutError) as error:
            # The surviving capture may still be taking over.
            info = error
        if time.monotonic() >= deadline:
            raise AssertionError(f"{feed} expected checkpoint {ts}, observed {info}")
        time.sleep(1)


def create(case, feed, db, uri, start, target=None, quota=True):
    config = case.work / f"{feed}.toml"
    config.write_text(("memory-quota = 16777216\n" if quota else "") + f'[filter]\nrules = ["{db}.*"]\n')
    case.call("cdc_cli_changefeed", "create", f"--changefeed-id={feed}", f"--sink-uri={uri}",
              f"--config={config}", f"--start-ts={start}", *([f"--target-ts={target}"] if target else []))


def at_boundary(case, uri, mode):
    db, feed = f"target_ts_{mode}", f"target-ts-{mode}"
    start = case.timestamp()
    case.sql(f"""CREATE DATABASE {db};
                 CREATE TABLE {db}.t (id INT PRIMARY KEY, v INT);
                 INSERT INTO {db}.t VALUES (1,10),(2,20),(3,30);""")
    if mode == "resume":
        create(case, feed, db, uri, start)
        case.downstream_table(f"{db}.t", 120)
        case.call("cdc_cli_changefeed", "pause", "-c", feed)
        case.wait_for(60, lambda: status(case, feed)["state"] == "stopped", interval=1)
    case.sql(f"""INSERT INTO {db}.t VALUES (4,40);
                 UPDATE {db}.t SET v=11 WHERE id=1;
                 DELETE FROM {db}.t WHERE id=2;
                 ALTER TABLE {db}.t ADD COLUMN marker INT DEFAULT 7;
                 CREATE TABLE {db}.before_target (id INT PRIMARY KEY);
                 INSERT INTO {db}.before_target VALUES (1);""")
    target = int(case.timestamp())
    # Queue later DML and DDL before either starting or resuming replication.
    case.sql(f"""INSERT INTO {db}.t(id,v) VALUES (5,50);
                 UPDATE {db}.t SET v=1000 WHERE id=1;
                 DELETE FROM {db}.t WHERE id=3;
                 ALTER TABLE {db}.t ADD COLUMN beyond_target INT DEFAULT 9;
                 CREATE TABLE {db}.after_target (id INT PRIMARY KEY);""")
    query = f"SELECT id,v,marker FROM {db}.t ORDER BY id"
    with connect(*endpoint("UP")) as up:
        rows(up, f"SET @@tidb_snapshot='{target}'")
        expected = rows(up, query)
        if expected != ((1, 11, 7), (3, 30, 7), (4, 40, 7)):
            raise AssertionError(f"unexpected source snapshot at {target}: {expected}")
    if mode == "resume":
        case.call("cdc_cli_changefeed", "update", "-c", feed, f"--target-ts={target}", "--no-confirm")
        case.call("cdc_cli_changefeed", "resume", "-c", feed)
    else:
        create(case, feed, db, uri, start, target)
    with connect(*endpoint("DOWN")) as down:
        for iteration in range(4):
            if iteration:
                case.sql(f"INSERT INTO {db}.t(id,v) VALUES ({10 + iteration},{iteration});")
                time.sleep(1)
            checkpoint(case, feed, target, wait=iteration == 0)
            actual = (rows(down, query),
                      rows(down, f"""SELECT column_name FROM information_schema.columns
                                    WHERE table_schema='{db}' AND table_name='t' ORDER BY ordinal_position"""),
                      rows(down, f"SELECT id FROM {db}.before_target"),
                      rows(down, f"""SELECT table_name FROM information_schema.tables
                                    WHERE table_schema='{db}' AND table_name='after_target'"""))
            if actual != (expected, (("id",), ("v",), ("marker",)), ((1,),), ()):
                raise AssertionError(f"{feed} incorrect downstream at {target}: {actual}")


def rename_commit_ts(case, db):
    with connect(*endpoint("UP")) as up:
        job_id = rows(up, "SELECT job_id FROM mysql.tidb_ddl_history WHERE db_name=%s ORDER BY job_id DESC LIMIT 1",
                      (db,))[0][0]
    url = f"http://{case.env['UP_TIDB_HOST']}:{case.env['UP_TIDB_STATUS']}/mvcc/key/mysql/tidb_ddl_job/{job_id}?decode=true"
    with urlopen(url, timeout=20) as response:
        record = json.load(response)
    # Use the Done job's MVCC commit TSO, before TiDB moves it to history.
    done = {int(ts) for ts, row in record["data"].items() if json.loads(row["job_meta"])["state"] == 4}
    commits = [int(write["commit_ts"]) for write in record["info"]["writes"] if int(write["start_ts"]) in done]
    if len(commits) != 1:
        raise AssertionError(f"rename job {job_id} has ambiguous Done commit timestamps: {commits}")
    return commits[0]


def ddl_failover(case, uri):
    db, feed = "target_ts_ddl_failover", "target-ts-ddl-failover"
    start = int(case.timestamp())
    case.sql(f"""CREATE DATABASE {db};
                 CREATE TABLE {db}.t (id INT PRIMARY KEY, v INT);
                 INSERT INTO {db}.t VALUES (1,10),(2,20);
                 RENAME TABLE {db}.t TO {db}.renamed;""")
    target = rename_commit_ts(case, db)
    if target <= start:
        raise AssertionError(f"rename {target} must follow start {start}")
    case.sql(f"INSERT INTO {db}.renamed VALUES (3,30);")
    balance = "ticdc-rs/scheduler/StopBalanceScheduler"
    before = "ticdc-rs/dispatcher/BlockOrWaitBeforeWrite"
    after = "ticdc-rs/dispatcher/BlockOrWaitReportAfterWrite"
    for point, expr in ((balance, "return(true)"), (before, "pause"), (after, "pause")):
        case.call("enable_failpoint", "--name", point, "--expr", expr)
    create(case, feed, db, uri, start, target, quota=False)
    case.downstream_table(f"{db}.t", 120)
    case.env["TICDC_RS_FAILPOINTS"] = f"{balance}=return(true)"
    case.server("--logsuffix", "target-survivor", "--addr", "127.0.0.1:8301")
    case.env["TICDC_RS_FAILPOINTS"] = ""
    table = case.call("get_table_id", db, "renamed", capture=True)
    case.call("move_table_with_retry", "127.0.0.1:8301", table, feed, 30)
    case.call("disable_failpoint", "--name", before)
    with connect(*endpoint("DOWN")) as down:
        case.wait_for(120, lambda: rows(down, """SELECT COUNT(*) FROM tidb_cdc.ddl_ts_v1
            WHERE changefeed=%s AND table_id=0 AND ddl_ts=%s AND finished=1""",
            (f"{case.env['KEYSPACE_NAME']}/{feed}", target)) == ((1,),), interval=1)
        checkpoint(case, feed, target - 1, finished=False)
        metadata = cdc_tables(down)
        if metadata != {"ddl_ts_v1"}:
            raise AssertionError(f"unexpected metadata at pending rename: {metadata}")
        pid = case.call("get_cdc_pid", case.env["CDC_HOST"], case.env["CDC_PORT"], capture=True)
        case.call("kill", "-KILL", int(pid))
        case.env.update(CDC_PORT="8301", CDC_API_SERVER="http://127.0.0.1:8301")
        for iteration in range(2):
            if iteration:
                case.sql(f"INSERT INTO {db}.renamed VALUES (4,40);")
                time.sleep(3)
            checkpoint(case, feed, target, wait=iteration == 0)
            actual = rows(down, f"SELECT id,v FROM {db}.renamed ORDER BY id")
            if actual != ((1, 10), (2, 20)):
                raise AssertionError(f"incorrect rows after rename at {target}: {actual}")
        case.call("check_table_not_exists", f"{db}.t", *endpoint("DOWN"), 60)
        metadata = cdc_tables(down)
        if metadata != {"ddl_ts_v1"}:
            raise AssertionError(f"unexpected metadata after rename recovery: {metadata}")
        print(f"verified pending rename at {target} across owner failover with only ddl_ts_v1", flush=True)


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    case.server()
    uri = f"mysql://normal:123456@127.0.0.1:{case.env['DOWN_TIDB_PORT']}/?max-txn-row=1"
    target = int(case.timestamp()) + (90_000 << 18)
    # Preserve the basic future target case on every sink.
    feed = "finish-live"
    case.open_replication("ticdc-finish", uri, feed_id=feed, target_ts=target)
    case.sql("""CREATE DATABASE changefeed_finish;
                CREATE TABLE changefeed_finish.t (id int primary key auto_increment, t datetime DEFAULT CURRENT_TIMESTAMP);""")
    for _ in range(10):
        case.sql("INSERT INTO changefeed_finish.t VALUES (),(),(),();")
    case.compare("conf/diff_config.toml")
    checkpoint(case, feed, target)
    if case.sink == "mysql":
        for mode in ("create", "resume"):
            at_boundary(case, uri, mode)
        ddl_failover(case, uri)
    case.finish()
