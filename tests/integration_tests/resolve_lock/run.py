from harness import Case
from sql import connect, endpoint, rows


with Case(__file__) as case:
    case.call("stop_tidb_cluster")
    case.start_open_replication("ticdc-resolve-lock-test", "mysql://normal:123456@127.0.0.1:3306/?tidb-txn-mode=pessimistic")
    case.workload("resolve_lock.py", log="tester.log")
    # Reading upstream with sync_diff_inspector could repair the expired Put.
    # Require the source to make progress before allowing any such read.
    case.downstream_table("test.t_shared", "60")
    with connect(*endpoint("DOWN")) as db:
        case.wait_for(120, lambda: rows(db, "SELECT a FROM test.t_shared WHERE a=20000") == ((20000,),), interval=1)
    case.downstream_table("test.t2")
    case.compare("diff_config.toml")
    case.finish()
