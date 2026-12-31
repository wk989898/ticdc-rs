"""Replay the same DML under Go and Rust with inherited expression filters."""
from harness import Case
from native_server import metadata, native_server, request
from sql import connect, rows

SERVER = "http://127.0.0.1:8300"
FEEDS = SERVER + "/api/v2/changefeeds"
NAME = "expressions"
TABLE = "expr_filter.events"
RULE = {
    "matcher": [TABLE],
    "ignore_insert_value_expr": ("JSON_UNQUOTE(JSON_EXTRACT(doc, '$.kind[0]')) = 'skip' "
                                 "AND YEAR(created) = 2026 AND MONTH(created) = 3"),
    "ignore_update_old_value_expr": "LEFT(label, 3) = 'old'",
    "ignore_update_new_value_expr": "CAST(doc->>'$.score' AS SIGNED) >= 10",
    "ignore_delete_value_expr": "RIGHT(label, 1) = '保' OR JSON_EXTRACT(doc, '$.kind') IS NULL",
}


def checkpoint(case):
    goal = int(case.timestamp())

    def caught_up():
        detail = request(f"{FEEDS}/{NAME}")
        assert detail["state"] != "failed", detail
        return detail["checkpoint_ts"] >= goal

    case.wait_for(65, caught_up, interval=1)


def insert(case, offset):
    case.sql(f"""INSERT INTO {TABLE} VALUES
        ({offset+1},'skip','2026-03-02 14:10:00','{{"kind":["skip"]}}'),
        ({offset+2},'old-X','2025-03-02 14:10:00','{{"kind":["skip"]}}'),
        ({offset+3},'new-X','2026-04-01 14:10:00','{{"kind":["skip"]}}'),
        ({offset+4},'keep',NULL,'{{"kind":["ok"]}}'),
        ({offset+5},'请保',NULL,'{{"kind":null}}'),
        ({offset+6},'missing',NULL,'{{}}'),
        ({offset+7},'remove',NULL,'{{"kind":null}}'),
        ({offset+8},'empty',NULL,NULL)""")


def exercise(case, offset):
    # Observe all three stages independently so a later delete cannot hide a bad insert.
    results = []

    def check(expected):
        checkpoint(case)
        with connect("127.0.0.1", 3306) as down:
            data = rows(down, f"SELECT id-{offset},label FROM {TABLE} "
                              f"WHERE id > {offset} AND id <= {offset+8} ORDER BY id")
            assert tuple((int(i), s) for i, s in data) == expected, data
            results.append(data)

    initial = ((2, "old-X"), (3, "new-X"), (4, "keep"), (5, "请保"),
               (6, "missing"), (7, "remove"), (8, "empty"))
    check(initial)
    case.sql(f"""UPDATE {TABLE} SET label='changed',
             doc=JSON_OBJECT('score', IF(id={offset+3}, '10', '9'))
             WHERE id BETWEEN {offset+2} AND {offset+4}""")
    updated = initial[:2] + ((4, "changed"),) + initial[3:]
    check(updated)
    case.sql(f"DELETE FROM {TABLE} WHERE id BETWEEN {offset+5} AND {offset+8}")
    check(updated[:5] + updated[6:])
    return results


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    for side in ("UP", "DOWN"):
        case.sql(f"CREATE DATABASE expr_filter; CREATE TABLE {TABLE}(id INT PRIMARY KEY, "
                 "label VARCHAR(32) COLLATE utf8mb4_bin, created DATETIME, doc JSON)", side)
    start = int(case.timestamp())
    with native_server(case, SERVER):
        request(FEEDS, "POST", {
            "changefeed_id": NAME, "start_ts": start, "sink_uri": case.env["DOWNSTREAM"] + "/",
            "replica_config": {"filter": {"rules": [TABLE], "event_filters": [RULE]}}})
        insert(case, 0)
        expected = exercise(case, 0)
    gid = metadata(case, "info", NAME)["id"]["id"]
    # These inserts must be recovered from TiKV while the TiDB SQL and status
    # endpoints supplied to the Rust server are deliberately unavailable.
    insert(case, 100)
    case.env.update(UPSTREAM="mysql://root@127.0.0.1:1", STATUS="http://127.0.0.1:1")
    case.server()
    assert exercise(case, 100) == expected
    assert metadata(case, "info", NAME)["id"]["id"] == gid
    case.finish()
