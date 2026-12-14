"""Local CDC integration test for generated."""

import time
from textwrap import dedent

from stream_fixture import StreamFixture


def main():
    with StreamFixture("generated", None, 8, mysql_flag="GENERATED_MYSQL") as fixture:
        stem = "mysql_gen" if fixture.mysql else "gen_test"
        fixture.logical = f"test.{stem}_items"
        destination = f"generated_dest.{stem}_items"
        fixture.up(
            dedent(
                f"""\
            CREATE TABLE {fixture.logical}(g BIGINT AS(n+1) VIRTUAL,id BIGINT PRIMARY KEY CLUSTERED,n INT,price DECIMAL(20,6),s VARCHAR(40),payload JSON,ts TIMESTAMP(6) NULL DEFAULT '2001-01-01 00:00:00.123456',total DECIMAL(22,6) AS(price*2) STORED,label VARCHAR(60) AS(CONCAT(s,':',n)) STORED,jkey VARCHAR(40) AS(JSON_UNQUOTE(JSON_EXTRACT(payload,'$.k'))) VIRTUAL,jcopy JSON AS(JSON_EXTRACT(payload,'$.nested')) VIRTUAL,KEY gidx(g),KEY jidx(jkey));
            INSERT INTO {fixture.logical}(id,n,price,s,payload) VALUES(-9223372036854775808,NULL,NULL,NULL,NULL),(-1,0,0,'',JSON_OBJECT('k','','nested',NULL)),(0,-1,-12345678.123456,'中文',JSON_OBJECT('k','value','nested',JSON_ARRAY(1,NULL,'中'))),(9223372036854775807,2147483647,99999999999999.999999,'edge',JSON_OBJECT('nested',JSON_OBJECT('x',1)));
            INSERT INTO {fixture.logical}(id,n,price,s,payload) SELECT number,number,number+0.123456,CONCAT('seed-',number),JSON_OBJECT('k',CONCAT('key-',number),'nested',JSON_ARRAY(number,NULL,'中文')) FROM
             (SELECT 1+a.n+10*b.n+100*c.n AS number FROM
             (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) a
             CROSS JOIN (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) b
             CROSS JOIN (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5) c) numbers WHERE number<=512;
            """
            ),
            from_file=True,
        )
        fixture.start()
        fixture.observe_partial_snapshot(200)
        fixture.stop()
        assert (
            fixture.down(
                f"SELECT (SELECT COUNT(*) FROM {fixture.logical})=rows_copied FROM tidb_cdc.snapshots {fixture.where_feed()}"
            )
            == "1"
        )
        snapshot_ts = fixture.down(f"SELECT ts FROM tidb_cdc.snapshots {fixture.where_feed()}")
        fixture.up(
            dedent(
                f"""\
            DELETE FROM {fixture.logical} WHERE id=-9223372036854775808;
            INSERT INTO {fixture.logical}(id,n,price,s) VALUES(-2,5,1.234567,'insert before cursor');
            UPDATE {fixture.logical} SET n=11,s='updated while offline' WHERE id=1;
            ALTER TABLE {fixture.logical} DROP INDEX gidx;
            ALTER TABLE {fixture.logical} CHANGE g doubled BIGINT AS((n+1)*2) VIRTUAL AFTER total;
            ALTER TABLE {fixture.logical} ADD COLUMN extra BIGINT AS(n*3) VIRTUAL AFTER price;
            CREATE DATABASE IF NOT EXISTS generated_dest;
            RENAME TABLE {fixture.logical} TO {destination};
            """
            ),
            from_file=True,
        )
        fixture.start(0)
        query = f"SELECT id,n,price,HEX(s),CAST(payload AS CHAR),ts,total,doubled,HEX(label),HEX(jkey),CAST(jcopy AS CHAR),extra FROM {destination} ORDER BY id"
        fixture.compare(
            query,
            "516-row generated-column snapshot resumes at the original TSO across kill -9, DML, expression/type-position DDL and cross-DB rename",
            barrier=True,
            attempts=160,
        )
        assert fixture.down(f"SELECT ts FROM tidb_cdc.snapshots {fixture.where_feed()}") == snapshot_ts
        assert (
            fixture.down(f"SELECT done=1 AND rows_copied=516 FROM tidb_cdc.snapshots {fixture.where_feed()}")
            == "1"
        )
        fixture.up(
            dedent(
                f"""\
            SET tidb_enable_1pc=OFF;
            SET tidb_enable_async_commit=OFF;
            BEGIN;
            UPDATE {destination} SET n=NULL,price=NULL,s=NULL,payload=NULL WHERE id=0;
            UPDATE {destination} SET id=601,n=20,price=123.654321,s='after snapshot',payload=JSON_OBJECT('k','changed','nested',JSON_ARRAY(9,'new')) WHERE id=1;
            DELETE FROM {destination} WHERE id=-1;
            INSERT INTO {destination}(id,n) VALUES(700,1);
            DELETE FROM {destination} WHERE id=700;
            COMMIT;
            BEGIN;
            UPDATE {destination} SET n=100 WHERE id=2;
            ROLLBACK;
            """
            ),
            from_file=True,
        )
        fixture.compare(
            query,
            "generated INT/DECIMAL/string/JSON values recompute through 2PC, NULL, PK change, DELETE, no-op delete and rollback",
            barrier=True,
            attempts=160,
        )
        fixture.stop()
        fixture.up(
            dedent(
                f"""\
            ALTER TABLE {destination} DROP INDEX jidx;
            ALTER TABLE {destination} MODIFY jkey VARCHAR(50) AS(CONCAT('new:',JSON_UNQUOTE(JSON_EXTRACT(payload,'$.k')))) VIRTUAL;
            ALTER TABLE {destination} ADD COLUMN later BIGINT AS(n+7) VIRTUAL;
            UPDATE {destination} SET n=30,price=1.000001 WHERE id=601;
            ALTER TABLE {destination} DROP COLUMN extra;
            """
            ),
            from_file=True,
        )
        fixture.start()
        query = f"SELECT id,n,price,HEX(s),CAST(payload AS CHAR),ts,total,doubled,HEX(label),HEX(jkey),CAST(jcopy AS CHAR),later FROM {destination} ORDER BY id"
        fixture.compare(
            query,
            "offline generated expression/type change, ADD/DROP and historical schema replay",
            barrier=True,
            attempts=160,
        )
        fixture.stop()

        def simple(suffix, definition, seed, query, dml):
            fixture.logical = f"test.{stem}_{suffix}"
            fixture.log = fixture.work / f"{suffix}.log"
            fixture.up(f"CREATE TABLE {fixture.logical}{definition}; {seed}")
            fixture.start()
            fixture.compare(query, f"{suffix} generated snapshot/auto-CREATE", barrier=True, attempts=160)
            fixture.up(dml)
            fixture.compare(query, f"{suffix} generated key updates/deletes", barrier=True, attempts=160)
            fixture.stop()

        simple(
            "stored_key",
            "(v INT,g INT AS(v+10) STORED NOT NULL,UNIQUE KEY identity_key(g))",
            f"INSERT INTO test.{stem}_stored_key(v) VALUES(1),(2)",
            f"SELECT v,g FROM test.{stem}_stored_key ORDER BY g",
            f"BEGIN; UPDATE test.{stem}_stored_key SET v=3 WHERE v=1; UPDATE test.{stem}_stored_key SET v=1 WHERE v=2; UPDATE test.{stem}_stored_key SET v=2 WHERE v=3; COMMIT; INSERT INTO test.{stem}_stored_key(v) VALUES(5); UPDATE test.{stem}_stored_key SET v=6 WHERE v=5; DELETE FROM test.{stem}_stored_key WHERE v=6",
        )
        simple(
            "virtual_key",
            "(v INT,s CHAR(8) COLLATE utf8mb4_bin,payload JSON,g INT AS(COALESCE(v,0)+10) VIRTUAL NOT NULL,UNIQUE KEY identity_key(g))",
            f"INSERT INTO test.{stem}_virtual_key(v,s,payload) VALUES(1,'abc ',JSON_OBJECT('k',1)),(2,'中文',NULL),(NULL,NULL,JSON_ARRAY(1,NULL))",
            f"SELECT v,HEX(s),CAST(payload AS CHAR),g FROM test.{stem}_virtual_key ORDER BY g",
            f"BEGIN; UPDATE test.{stem}_virtual_key SET v=3 WHERE v=1; UPDATE test.{stem}_virtual_key SET v=1 WHERE v=2; UPDATE test.{stem}_virtual_key SET v=2 WHERE v=3; UPDATE test.{stem}_virtual_key SET v=-1 WHERE v IS NULL; COMMIT; DELETE FROM test.{stem}_virtual_key WHERE v=1",
        )
        simple(
            "precision",
            "(s VARCHAR(40) COLLATE utf8mb4_general_ci NOT NULL,payload JSON,g VARCHAR(80) COLLATE utf8mb4_bin AS(CONCAT(HEX(s),':',JSON_TYPE(JSON_EXTRACT(payload,'$.k')))) VIRTUAL NOT NULL,UNIQUE KEY identity_key(g))",
            f"INSERT INTO test.{stem}_precision(s,payload) VALUES('ab',JSON_OBJECT('k',1)),('AB',JSON_OBJECT('k',CAST(1 AS DOUBLE))),('ab',JSON_OBJECT('k',CAST(1 AS DOUBLE)))",
            f"SELECT HEX(s),JSON_TYPE(JSON_EXTRACT(payload,'$.k')),CAST(JSON_EXTRACT(payload,'$.k') AS DECIMAL(20,6)),g FROM test.{stem}_precision ORDER BY g",
            f"DELETE FROM test.{stem}_precision WHERE HEX(s)='6162' AND JSON_TYPE(JSON_EXTRACT(payload,'$.k'))='INTEGER'; UPDATE test.{stem}_precision SET s='Cd' WHERE HEX(s)='4142'; INSERT INTO test.{stem}_precision(s,payload) VALUES('ab',JSON_OBJECT('k',1))",
        )
        simple(
            "primary",
            "(v INT,g INT AS(v+10) STORED PRIMARY KEY CLUSTERED)",
            f"INSERT INTO test.{stem}_primary(v) VALUES(1),(2)",
            f"SELECT v,g FROM test.{stem}_primary ORDER BY g",
            f"UPDATE test.{stem}_primary SET v=5 WHERE v=1; DELETE FROM test.{stem}_primary WHERE v=2",
        )
        simple(
            "partition",
            "(id INT NOT NULL,n INT,g INT AS(n*2) VIRTUAL NOT NULL,UNIQUE KEY identity_key(id,g)) PARTITION BY RANGE(id)(PARTITION first VALUES LESS THAN(100),PARTITION last VALUES LESS THAN(MAXVALUE))",
            f"INSERT INTO test.{stem}_partition(id,n) VALUES(1,1),(101,2)",
            f"SELECT id,n,g FROM test.{stem}_partition ORDER BY id",
            f"UPDATE test.{stem}_partition SET id=102,n=7 WHERE id=1; ALTER TABLE test.{stem}_partition TRUNCATE PARTITION last; INSERT INTO test.{stem}_partition(id,n) VALUES(150,9); UPDATE test.{stem}_partition SET n=11 WHERE id=150",
        )
        fixture.logical = f"test.{stem}_mode"
        fixture.log = fixture.work / "mode.log"
        fixture.start()
        for _ in range(120):
            fixture.alive()
            if (
                fixture.down(
                    f"SELECT JSON_EXTRACT(schema_json,'$.absent') FROM tidb_cdc.checkpoints {fixture.where_feed()}",
                    check=False,
                )
                == "true"
            ):
                break
            time.sleep(0.1)
        assert (
            fixture.down(
                f"SELECT JSON_EXTRACT(schema_json,'$.absent') FROM tidb_cdc.checkpoints {fixture.where_feed()}"
            )
            == "true"
        )
        fixture.up(
            dedent(
                f"""\
            SET SESSION sql_mode='NO_BACKSLASH_ESCAPES';
            CREATE TABLE {fixture.logical}(id INT PRIMARY KEY CLUSTERED,s VARCHAR(40),g VARCHAR(80) AS(CONCAT(s,'a\\b''c')) STORED);
            INSERT INTO {fixture.logical}(id,s) VALUES(1,'中'),(2,NULL);
            """
            ),
            from_file=True,
        )
        query = f"SELECT id,HEX(s),HEX(g) FROM {fixture.logical} ORDER BY id"
        fixture.compare(
            query,
            "NO_BACKSLASH_ESCAPES CREATE preserves generated expression literals and values",
            barrier=True,
            attempts=160,
        )
        fixture.stop()
        fixture.logical = f"test.{stem}_shape"
        fixture.log = fixture.work / "shape.log"
        fixture.up(
            f"CREATE TABLE {fixture.logical}(id INT PRIMARY KEY CLUSTERED,n INT,g INT AS((n+1)*2) VIRTUAL); INSERT INTO {fixture.logical}(id,n) VALUES(1,5)"
        )
        saved_ts = ""
        for kind in (
            "expression",
            "storage",
            "ordinary",
        ):
            match str(kind):
                case "expression":
                    definition = "g INT AS(n+1*2) VIRTUAL"
                case "storage":
                    definition = "g INT AS((n+1)*2) STORED"
                case "ordinary":
                    definition = "g INT"
            fixture.down(
                f"DROP TABLE IF EXISTS {fixture.logical}; CREATE TABLE {fixture.logical}(id INT PRIMARY KEY,n INT,{definition})"
            )
            fixture.log = fixture.work / f"shape-{kind}.log"
            fixture.start()
            fixture.expect_failure("invalid generated definition")
            fixture.log_contains(
                "snapshot target schema: generated (expression|column storage|column kind) mismatch"
            )
            assert (
                fixture.down(
                    f"SELECT done=0 AND rows_copied=0 AND last_key IS NULL FROM tidb_cdc.snapshots {fixture.where_feed()}"
                )
                == "1"
            )
            ts = fixture.down(f"SELECT ts FROM tidb_cdc.snapshots {fixture.where_feed()}")
            if saved_ts:
                assert saved_ts == ts
            saved_ts = ts
        fixture.down(f"DROP TABLE {fixture.logical}")
        fixture.log = fixture.work / "shape-fixed.log"
        fixture.start()
        query = f"SELECT id,n,g FROM {fixture.logical} ORDER BY id"
        fixture.compare(
            query,
            "expression binding, storage and ordinary/generated mismatches stop before writes; fixing the target resumes the original TSO",
            barrier=True,
            attempts=160,
        )
        assert fixture.down(f"SELECT ts FROM tidb_cdc.snapshots {fixture.where_feed()}") == saved_ts
        fixture.stop()
        if fixture.mysql:
            fixture.logical = f"test.{stem}_crash"
            fixture.log = fixture.work / "crash.log"
            fixture.up(
                f"CREATE TABLE {fixture.logical}(id INT PRIMARY KEY CLUSTERED,n INT); INSERT INTO {fixture.logical} VALUES(1,5)"
            )
            fixture.start()
            query = f"SELECT id,n FROM {fixture.logical} ORDER BY id"
            fixture.compare(query, "generated DDL crash baseline", barrier=True, attempts=160)
            cols = f"FROM information_schema.columns WHERE table_schema='test' AND table_name='{stem}_crash' AND column_name='g'"
            query = f"SELECT id,n,g FROM {fixture.logical} ORDER BY id"
            fixture.crash_ddl(
                f"ALTER TABLE {fixture.logical} ADD COLUMN g INT AS(n*3) VIRTUAL",
                f"SELECT COUNT(*) {cols}",
                "ADD generated column",
                query=query,
            )
            fixture.crash_ddl(
                f"ALTER TABLE {fixture.logical} MODIFY g INT AS(n*4) VIRTUAL",
                f"SELECT COUNT(*) {cols} AND generation_expression LIKE '%* 4%'",
                "MODIFY generated expression",
                query=query,
            )
            query = f"SELECT id,n FROM {fixture.logical} ORDER BY id"
            fixture.crash_ddl(
                f"ALTER TABLE {fixture.logical} DROP COLUMN g",
                f"SELECT COUNT(*)=0 {cols}",
                "DROP generated column",
                query=query,
            )
        print(f"All {fixture.label} generated-column checks passed. Logs: {fixture.work}", flush=True)


if __name__ == "__main__":
    main()
