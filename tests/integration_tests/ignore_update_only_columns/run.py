"""Only suppress non-key updates whose changed columns are all ignored."""

import re

from harness import Case
from sql import connect, endpoint, rows


def applied_through(log, target):
    if not log.exists():
        return False
    checkpoints = re.findall(r"consumer checkpoint (\d+) across 4 partitions", log.read_text())
    return any(int(ts) > target for ts in checkpoints)


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    start = case.timestamp()
    case.server()
    config = case.directory / "conf/changefeed.toml"
    case.open_replication("ignore-update-only", "", timestamp=start, changefeed_config=config,
                          consumer_config=config)
    case.sql_file("data/data.sql")
    # Wait for all partitions, including the ones with filtered updates.
    target = int(case.timestamp())
    case.wait_for(120, lambda: applied_through(case.work / "cdc_kafka_consumer.log", target), interval=1)
    with connect(*endpoint("DOWN"), database=case.name) as db:
        if rows(db, "SHOW TABLES LIKE 'finish_mark'") != (("finish_mark",),):
            raise AssertionError("final DDL did not reach the downstream")
        for table in ("user_a", "user_b"):
            result = rows(db, f"SELECT version, updated_at FROM {table} WHERE id=1")
            if result != ((1, 10),):
                raise AssertionError(f"{table}: ignored update reached downstream: {result}")
        derived = rows(db, "SELECT id,version,derived_key FROM index_input ORDER BY id")
        if derived != ((1, 12, 13), (2, 11, 12)):
            raise AssertionError(f"virtual unique key reuse lost an update: {derived}")
        actual = rows(db, "SELECT id,name,email,version FROM user_a ORDER BY id")
        expected = ((1, "Alice", "a@example.com", 1), (2, "Bob updated", "b@example.com", 2),
                    (4, "Dave", "d-updated@example.com", 2), (6, "Frank", "f@example.com", 1),
                    (30, "Carol", "c@example.com", 2))
        if actual != expected:
            raise AssertionError(f"mixed, primary/unique key updates, insert or delete lost: {actual}")
        for selection, expected in [
            ("normalized_email FROM user_b WHERE id=2", ("user-b-updated@example.com",)),
            ("amount FROM t_loss WHERE id=1", (9999,)),
            ("version FROM t_crash WHERE id=1", (1,)),
            ("email, version FROM users_expr_uk WHERE id=1", ("b@example.com", 2)),
            ("tags, version FROM tags_uk WHERE id=1", ("[2]", 2)),
            ("payload_type, version FROM json_events WHERE id=1", ("DOUBLE", 2)),
            ("k, version FROM set_events WHERE id=1", (1, 2)),
            ("k, version FROM vector_events WHERE id=1", ("[-0]", 2)),
        ]:
            actual = rows(db, f"SELECT {selection}")
            if actual != (expected,):
                raise AssertionError(f"{selection}: expected {expected}, got {actual}")
        actual = rows(db, "SELECT id, v, is_active FROM partial_uk ORDER BY id")
        if actual != ((1, 8, 0), (2, 8, 1)):
            raise AssertionError(f"partial unique key release or reuse lost: {actual}")
    case.finish()
