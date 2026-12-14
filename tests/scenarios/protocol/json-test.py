"""Local CDC integration test for json."""

import json
import re
from textwrap import dedent

from stream_fixture import StreamFixture


def normalize_json(value):
    if isinstance(value, dict):
        return {key: normalize_json(item) for key, item in value.items()}
    if isinstance(value, list):
        return [normalize_json(item) for item in value]
    if value is None:
        return ("null",)
    if isinstance(value, bool):
        return ("boolean", value)
    if isinstance(value, int):
        return ("integer", value)
    if isinstance(value, float):
        if value.is_integer() and abs(value) <= 2**53:
            return ("integer", int(value))
        return ("double", value.hex())
    return ("string", value)


def compare_json(expected, actual):
    # MySQL and TiDB may display equivalent objects and floating-point numbers differently.
    def parse(output):
        if not output:
            return []
        return [
            [
                ("SQL_NULL",) if field == "NULL" else ("JSON", normalize_json(json.loads(field)))
                for field in line.split("\t")
            ]
            for line in output.decode().removesuffix("\n").split("\n")
        ]

    return parse(expected) == parse(actual)


def main():
    with StreamFixture("json", "test.json_items", 2, mysql_flag="JSON_MYSQL", raw=True) as fixture:
        if fixture.mysql:
            fixture.logical = "test.mysql_json"
        fixture.up(
            dedent(
                f"""\
            SET SESSION sql_mode='NO_BACKSLASH_ESCAPES';
            CREATE TABLE {fixture.logical}(id BIGINT PRIMARY KEY CLUSTERED,j JSON DEFAULT (JSON_OBJECT('seed',1)));
            INSERT INTO {fixture.logical} VALUES
             (1,NULL),(2,'null'),(3,'true'),(4,'false'),(5,'-9223372036854775808'),(6,'18446744073709551615'),
             (7,'1.7976931348623157e308'),(8,'5e-324'),(9,JSON_QUOTE(CONVERT(X'e4b8ade69687225c000a' USING utf8mb4))),
             (10,'[null,true,false,-9223372036854775808,18446744073709551615,1.25e-200,{{}},[],"nested"]'),
             (11,JSON_OBJECT('','empty key','a.b','dot key',CONVERT(X'71225c' USING utf8mb4),'quote key',CONVERT(X'00' USING utf8mb4),'NUL key','nested',JSON_ARRAY(JSON_OBJECT('v','value')))),
             (12,'{{}}'),(13,'[]'),(14,'-0e0'),(15,JSON_EXTRACT(JSON_OBJECT('u',CAST(7 AS UNSIGNED)),'$.u')),
             (16,JSON_EXTRACT(JSON_OBJECT('d',1e0),'$.d')),(17,JSON_OBJECT('u',CAST(7 AS UNSIGNED),'d',1e0)),
             (18,JSON_OBJECT('text',REPEAT('中',24000),'a',JSON_ARRAY(NULL,TRUE,18446744073709551615))),
             (19,CONCAT(REPEAT('[',90),'0',REPEAT(']',90))),(20,'"base64:type15:VQ=="');
            INSERT INTO {fixture.logical} VALUES(22,JSON_OBJECT('nested',JSON_ARRAY(
             CAST('2001-02-03' AS DATE),CAST('2001-02-03 04:05:06.123456' AS DATETIME(6)),
             CAST('-838:59:59' AS TIME(6)),CAST('0000-00-00' AS DATE))));
            INSERT INTO {fixture.logical}(id,j) SELECT 21,JSON_ARRAYAGG(a.n+10*b.n+100*c.n) FROM
             (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) a
             CROSS JOIN (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) b
             CROSS JOIN (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5) c;
            """
            ),
            from_file=True,
        )
        fixture.start()
        query = f"SELECT id,CAST(j AS CHAR) FROM {fixture.logical} ORDER BY id"
        fixture.compare(
            query,
            "JSON snapshot/auto-CREATE preserves nested scalars, Unicode/escapes, SQL NULL vs JSON null, u64/f64 extremes, 72 KB values, depth 90 and 600-element arrays",
            compare=compare_json,
        )
        assert (
            fixture.up(f"SELECT JSON_TYPE(JSON_EXTRACT(j,'$.nested[0]')) FROM {fixture.logical} WHERE id=22")
            == "DATE"
        )
        assert (
            fixture.down(
                f"SELECT JSON_TYPE(JSON_EXTRACT(j,'$.nested[0]')),JSON_TYPE(JSON_EXTRACT(j,'$.nested[1]')),JSON_TYPE(JSON_EXTRACT(j,'$.nested[2]')) FROM {fixture.logical} WHERE id=22"
            )
            == "STRING\tSTRING\tSTRING"
        )
        assert fixture.down(f"SELECT JSON_TYPE(j) FROM {fixture.logical} WHERE id=16") == "DOUBLE"
        assert fixture.down(f"SELECT JSON_TYPE(j) FROM {fixture.logical} WHERE id=14") == "DOUBLE"
        unsigned_type = fixture.down(
            "SELECT JSON_TYPE(JSON_EXTRACT(JSON_OBJECT('u',CAST(7 AS UNSIGNED)),'$.u'))"
        )
        assert fixture.down(f"SELECT JSON_TYPE(j) FROM {fixture.logical} WHERE id=15") == unsigned_type
        assert (
            fixture.down(f"SELECT JSON_TYPE(JSON_EXTRACT(j,'$.u')) FROM {fixture.logical} WHERE id=17")
            == unsigned_type
        )
        fixture.up(
            dedent(
                f"""\
            SET tidb_enable_1pc=OFF;
            SET tidb_enable_async_commit=OFF;
            BEGIN;
            UPDATE {fixture.logical} SET j=JSON_SET(j,'$.new',JSON_ARRAY(FALSE,18446744073709551615)) WHERE id=11;
            UPDATE {fixture.logical} SET j=NULL WHERE id=2;
            UPDATE {fixture.logical} SET j='null' WHERE id=1;
            UPDATE {fixture.logical} SET j=JSON_SET(j,'$.z_after','after large offset') WHERE id=18;
            UPDATE {fixture.logical} SET j=CONCAT(REPEAT('[',90),'true',REPEAT(']',90)) WHERE id=19;
            DELETE FROM {fixture.logical} WHERE id=3;
            INSERT INTO {fixture.logical} VALUES(30,JSON_OBJECT('u',CAST(7 AS UNSIGNED),'d',1e0,'a',JSON_ARRAY('中文',NULL,TRUE)));
            COMMIT;
            UPDATE {fixture.logical} SET id=31 WHERE id=30;
            BEGIN;
            INSERT INTO {fixture.logical}(id) VALUES(32);
            ROLLBACK;
            """
            ),
            from_file=True,
        )
        fixture.compare(
            query,
            "JSON 2PC mutations/PK change/rollback preserve values and NULL semantics",
            compare=compare_json,
        )
        assert (
            fixture.down(f"SELECT JSON_TYPE(JSON_EXTRACT(j,'$.u')) FROM {fixture.logical} WHERE id=31")
            == unsigned_type
        )
        fixture.up(
            f"ALTER TABLE {fixture.logical} ADD COLUMN added JSON; ALTER TABLE {fixture.logical} MODIFY added JSON DEFAULT (JSON_OBJECT('v','old','n',18446744073709551615)); INSERT INTO {fixture.logical}(id) VALUES(40)"
        )
        query = f"SELECT id,CAST(j AS CHAR),CAST(added AS CHAR) FROM {fixture.logical} ORDER BY id"
        fixture.compare(
            query,
            "JSON ADD and expression-default MODIFY preserve omitted old columns and new defaults",
            compare=compare_json,
        )
        fixture.stop()
        fixture.up(
            f"ALTER TABLE {fixture.logical} CHANGE added payload JSON DEFAULT (JSON_OBJECT('v','new','a',JSON_ARRAY(NULL,TRUE))) AFTER id; INSERT INTO {fixture.logical}(id,j) VALUES(41,JSON_ARRAY(18446744073709551615,5e-324)); UPDATE {fixture.logical} SET j=JSON_REMOVE(j,'$.new') WHERE id=11"
        )
        fixture.start()
        query = f"SELECT id,CAST(j AS CHAR),CAST(payload AS CHAR) FROM {fixture.logical} ORDER BY id"
        fixture.compare(
            query,
            "JSON restart replays offline column rename/reorder/default DDL and DML",
            compare=compare_json,
        )
        fixture.up(
            f"INSERT INTO {fixture.logical}(id,j) VALUES(999,JSON_OBJECT('nested',JSON_ARRAY(JSON_OBJECT('d',CAST(X'00ff' AS BINARY)))))"
        )
        fixture.expect_failure("invalid json definition")
        fixture.log_contains(re.escape("unsupported TiDB JSON extension/type code"))
        assert fixture.down(f"SELECT COUNT(*) FROM {fixture.logical} WHERE id=999") == "0"
        print(f"PASS: {fixture.label} nested opaque JSON in CDC stops without writing the row", flush=True)
        fixture.logical = f"{fixture.logical}_extension"
        fixture.up(
            f"CREATE TABLE {fixture.logical}(id BIGINT PRIMARY KEY CLUSTERED,j JSON); INSERT INTO {fixture.logical} VALUES(1,JSON_OBJECT('nested',JSON_ARRAY(JSON_OBJECT('d',CAST(X'00ff' AS BINARY)))))"
        )
        fixture.log = fixture.work / "extension.log"
        fixture.start()
        fixture.expect_failure("invalid json definition")
        fixture.log_contains(re.escape("unsupported TiDB JSON extension at path="))
        assert fixture.down(f"SELECT COUNT(*) FROM {fixture.logical}") == "0"
        assert (
            fixture.down(
                f"SELECT done=0 AND last_key IS NULL AND rows_copied=0 FROM tidb_cdc.snapshots {fixture.where_feed()}"
            )
            == "1"
        )
        print(
            f"PASS: {fixture.label} nested opaque JSON in snapshot stops before data/cursor commit",
            flush=True,
        )
        print(f"All {fixture.label} JSON checks passed. Logs: {fixture.work}", flush=True)


if __name__ == "__main__":
    main()
