"""Compare native row predicates before and after a PD-only takeover."""
from harness import Case
from native_server import metadata, native_server, request
from sql import connect, rows


SERVER = "http://127.0.0.1:8300"
FEEDS = SERVER + "/api/v2/changefeeds"
NAME = "predicates"
RULES = {
    "ci_words": ("v VARCHAR(30) COLLATE utf8mb4_general_ci", "v = 'Ab'",
                 ["'Ab'", "'ab'", "'Ab '", "'Áb'", "NULL", "'Ab  '"]),
    "padded": ("v VARCHAR(30) COLLATE utf8mb4_bin", "v = 'Ab'",
               ["'Ab'", "'ab'", "'Ab '", "'Ab  '", "NULL"]),
    "wild": ("v VARCHAR(30) COLLATE utf8mb4_general_ci", "v LIKE 'A_'",
             ["'Ab'", "'A中'", "'A '", "'aX'", "NULL", "'Aé'"]),
    "notes": ("v TEXT", "CONCAT(TRIM(COALESCE(v, '')), '!') IN ('!', '跳过!')",
              ["'跳过'", "' 跳过 '", "'通过'", "NULL", "'  '", "'A'"]),
    "decisions": ("v INT", "CASE WHEN v IS NULL THEN 1 ELSE IF(v > 0, 0, 1) END = 1",
                  ["1", "0", "-1", "NULL", "12"]),
    "scores": ("v JSON", """JSON_EXTRACT(v, '$."a.b"[last]') >= 10""",
               ["""'{"a.b":[2,10]}'""", """'{"a.b":[11,9]}'""", """'{"a.b":[]}'""",
                """'{"a.b":[null]}'""", "'{}'", "NULL", """'{"a.b":["5"]}'"""]),
    "flags": ("v JSON", "JSON_EXTRACT(v, '$.ok') = TRUE",
              ["""'{"ok":true}'""", """'{"ok":false}'""", """'{"ok":1}'""",
               """'{"ok":"true"}'""", """'{"ok":null}'""", "'{}'", "NULL", """'{"ok":"1"}'"""]),
    "kinds": ("v JSON", "JSON_EXTRACT(v, '$.type') = '10'",
              ["""'{"type":"10"}'""", """'{"type":10}'""", """'{"type":"10 "}'""",
               """'{"type":null}'""", "'{}'", "NULL"]),
    "sizes": ("v JSON", "JSON_LENGTH(v, '$.items') = 1",
              ["""'{"items":[1]}'""", """'{"items":[]}'""", """'{"items":null}'""",
               "'{}'", "NULL", """'{"items":{"k":1}}'"""]),
    "deadlines": ("v DATETIME(6)", "v >= '2026-03-02 00:00:00.1'",
                  ["'2026-03-02 00:00:00.100000'", "'2026-03-02 00:00:00.099999'",
                   "'2026-03-02 00:00:01'", "'2026-03-01'", "NULL"]),
}


def insert(case, offset):
    for table, (_, _, values) in RULES.items():
        data = ",".join(f"({offset+i},{v})" for i, v in enumerate(values, 1))
        case.sql(f"INSERT INTO predicates.{table} VALUES {data}")


def received(case, offset):
    goal = int(case.timestamp())

    def caught_up():
        detail = request(f"{FEEDS}/{NAME}")
        assert detail["state"] != "failed", detail
        return detail["checkpoint_ts"] >= goal

    case.wait_for(60, caught_up, interval=1)
    with connect("127.0.0.1", 3306) as down:
        return {t: [int(r[0]) - offset for r in rows(
            down, f"SELECT id FROM predicates.{t} WHERE id > {offset} ORDER BY id")] for t in RULES}


with Case(__file__) as case:
    case.call("start_tidb_cluster", "--workdir", case.work)
    for side in ("UP", "DOWN"):
        case.sql("CREATE DATABASE predicates", side)
        for table, (definition, _, _) in RULES.items():
            case.sql(f"CREATE TABLE predicates.{table}(id INT PRIMARY KEY, {definition})", side)
    start = int(case.timestamp())
    with native_server(case, SERVER):
        filters = [{"matcher": [f"predicates.{t}"], "ignore_insert_value_expr": expr}
                   for t, (_, expr, _) in RULES.items()]
        request(FEEDS, "POST", {
            "changefeed_id": NAME, "start_ts": start, "sink_uri": case.env["DOWNSTREAM"] + "/",
            "replica_config": {"filter": {"rules": ["predicates.*"], "event_filters": filters}}})
        insert(case, 0)
        expected = received(case, 0)
        assert expected == {
            "ci_words": [2, 3, 4, 5, 6], "padded": [2, 3, 4, 5], "wild": [4, 5],
            "notes": [3, 6], "decisions": [1, 5], "scores": [2, 3, 4, 5, 6],
            "flags": [2, 3, 4, 5, 6, 7, 8], "kinds": [2, 3, 4, 5, 6],
            "sizes": [2, 4, 5], "deadlines": [2, 4, 5],
        }, expected
        print("Go delivered", expected, flush=True)
    gid = metadata(case, "info", NAME)["id"]["id"]
    insert(case, 100)
    case.env.update(UPSTREAM="mysql://root@127.0.0.1:1", STATUS="http://127.0.0.1:1")
    case.server()
    actual = received(case, 100)
    assert actual == expected, (actual, expected)
    print("Rust delivered", actual, flush=True)
    assert metadata(case, "info", NAME)["id"]["id"] == gid
    case.finish()
