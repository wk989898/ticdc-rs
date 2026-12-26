"""Only suppress non-key updates whose changed columns are all ignored."""

from harness import Case
from sql import connect, endpoint, rows


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    start = case.timestamp()
    case.server()
    config = case.directory / "conf/changefeed.toml"
    case.open_replication("ignore-update-only", "", timestamp=start, changefeed_config=config,
                          consumer_config=config)
    case.sql_file("data/data.sql")
    case.downstream_table("ignore_update_only_columns.finish_mark", 200)
    with connect(*endpoint("DOWN"), database=case.name) as db:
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
    case.finish()
