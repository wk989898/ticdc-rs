"""Local CDC integration test for common-key."""

from textwrap import dedent

from stream_fixture import StreamFixture


def main():
    with StreamFixture("common-key", "test.common_items", 8, mysql_flag="COMMON_KEY_MYSQL") as fixture:
        stem = "mysql_common" if fixture.mysql else "common"
        if fixture.mysql:
            fixture.logical = "test.mysql_common"
        destination = "common_key_dest.mysql_items" if fixture.mysql else "common_key_dest.items"
        fixture.up(
            dedent(
                f"""\
            CREATE TABLE {fixture.logical}(name VARCHAR(48) COLLATE utf8mb4_general_ci,shard BIGINT UNSIGNED,raw VARBINARY(16),payload JSON,v VARCHAR(50),PRIMARY KEY(shard,name,raw) CLUSTERED);
            INSERT INTO {fixture.logical} VALUES
             ('',0,X'',JSON_ARRAY(0,NULL,'中文'),'copied'),('Z',0,X'00',JSON_ARRAY(1),'upper'),('a',0,X'00',JSON_ARRAY(2),'lower'),
             ('m ',0,X'08',JSON_ARRAY(3),'space'),('m',0,X'09',JSON_ARRAY(4),'no space'),('中',0,X'0000FF',JSON_ARRAY(5),'Unicode'),
             ('high',9223372036854775808,X'00',JSON_ARRAY(6),'high bit'),('Max ',18446744073709551615,X'FF',JSON_ARRAY(7),'maximum');
            INSERT INTO {fixture.logical}(name,shard,raw,payload,v)
            SELECT CONCAT(IF(number%2=0,'Z','a'),LPAD(number,5,'0')),number DIV 500,UNHEX(LPAD(HEX(number),8,'0')),JSON_ARRAY(number,NULL,'中文'),CONCAT('seed-',number)
            FROM (SELECT 1+a.n+10*b.n+100*c.n+1000*d.n AS number FROM
             (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) a
             CROSS JOIN (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) b
             CROSS JOIN (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) c
             CROSS JOIN (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2) d) numbers WHERE number<=2048;
            """
            ),
            from_file=True,
        )
        fixture.start()
        fixture.observe_partial_snapshot(1024)
        fixture.stop()
        assert (
            fixture.down(
                f"SELECT (SELECT COUNT(*) FROM {fixture.logical})=rows_copied FROM tidb_cdc.snapshots {fixture.where_feed()}"
            )
            == "1"
        )
        snapshot_ts = fixture.down(f"SELECT ts FROM tidb_cdc.snapshots {fixture.where_feed()}")
        print(
            f"PASS: {fixture.label} composite snapshot data/tuple cursor commit atomically across kill -9",
            flush=True,
        )
        fixture.up(
            dedent(
                f"""\
            UPDATE {fixture.logical} SET v='changed copied row' WHERE shard=0 AND name='' AND raw=X'';
            DELETE FROM {fixture.logical} WHERE shard=0 AND name='' AND raw=X'';
            INSERT INTO {fixture.logical} VALUES(' ',0,X'01',JSON_ARRAY(8),'inserted before cursor');
            UPDATE {fixture.logical} SET name='MAX',v='case-only PK update' WHERE shard=18446744073709551615;
            ALTER TABLE {fixture.logical} ADD COLUMN score INT NOT NULL DEFAULT 7;
            ALTER TABLE {fixture.logical} CHANGE name label VARCHAR(48) COLLATE utf8mb4_general_ci NOT NULL AFTER raw;
            CREATE DATABASE IF NOT EXISTS common_key_dest;
            RENAME TABLE {fixture.logical} TO {destination};
            INSERT INTO {destination}(shard,label,raw,payload,v,score) VALUES(0,'AAA new',X'FF',JSON_ARRAY(9),'after rename',11);
            """
            ),
            from_file=True,
        )
        fixture.start(0)
        query = f"SELECT shard,HEX(label),HEX(raw),v,CAST(payload AS CHAR),score FROM {destination} ORDER BY shard,HEX(label),HEX(raw)"
        fixture.compare(
            query,
            "composite CI/string/binary/u64 snapshot resumes at its original TSO through offline DML/column rename/ADD/table rename",
        )
        assert fixture.down(f"SELECT ts FROM tidb_cdc.snapshots {fixture.where_feed()}") == snapshot_ts
        assert (
            fixture.down(
                f"SELECT done=1 AND rows_copied=2056 FROM tidb_cdc.snapshots {fixture.where_feed()}"
            )
            == "1"
        )
        fixture.up(
            dedent(
                f"""\
            SET tidb_enable_1pc=OFF;
            SET tidb_enable_async_commit=OFF;
            BEGIN;
            DELETE FROM {destination} WHERE shard=0 AND label='z' AND raw=X'00';
            UPDATE {destination} SET raw=CONCAT(raw,X'FF'),label='ABC ' WHERE shard=18446744073709551615;
            UPDATE {destination} SET label='aaa NEW' WHERE shard=0 AND label='AAA new';
            INSERT INTO {destination}(shard,label,raw,payload,v) VALUES(10,'no-op',X'01',JSON_ARRAY(0),'temporary');
            DELETE FROM {destination} WHERE shard=10;
            COMMIT;
            BEGIN;
            INSERT INTO {destination}(shard,label,raw) VALUES(11,'rollback',X'00');
            ROLLBACK;
            """
            ),
            from_file=True,
        )
        fixture.compare(
            query,
            "common-handle old values preserve case/trailing-space PK updates, DELETE, key changes, no-op deletes and rollback",
        )
        fixture.stop()

        def simple(suffix, definition, seed, query, dml):
            fixture.logical = f"test.{stem}_{suffix}"
            fixture.log = fixture.work / f"{suffix}.log"
            fixture.up(f"CREATE TABLE {fixture.logical}{definition}; {seed}")
            fixture.start()
            fixture.compare(query, f"{suffix} primary-key snapshot")
            fixture.up(dml)
            fixture.compare(query, f"{suffix} primary-key CDC update/delete")
            fixture.stop()

        simple(
            "binary",
            "(k VARBINARY(40) PRIMARY KEY CLUSTERED,v VARCHAR(50))",
            f"INSERT INTO test.{stem}_binary VALUES(X'','empty'),(X'0000FF','binary'),(X'6162636465666768','eight bytes'),(X'FF','maximum')",
            f"SELECT HEX(k),v FROM test.{stem}_binary ORDER BY k",
            f"DELETE FROM test.{stem}_binary WHERE k=X'0000FF'; UPDATE test.{stem}_binary SET k=X'0000',v='changed' WHERE k=X''",
        )
        simple(
            "prefix",
            "(k VARCHAR(40) COLLATE utf8mb4_bin,v VARCHAR(50),PRIMARY KEY(k(3)) CLUSTERED)",
            f"INSERT INTO test.{stem}_prefix VALUES('abc-long suffix ','prefix'),('中key','Unicode')",
            f"SELECT HEX(k),v FROM test.{stem}_prefix ORDER BY HEX(k)",
            f"DELETE FROM test.{stem}_prefix WHERE k='abc-long suffix '; UPDATE test.{stem}_prefix SET k='新key' WHERE k='中key'",
        )
        simple(
            "numeric",
            "(k DECIMAL(1,0) PRIMARY KEY CLUSTERED,v VARCHAR(50))",
            f"INSERT INTO test.{stem}_numeric VALUES(-9,'negative'),(0,'zero'),(9,'positive')",
            f"SELECT k,v FROM test.{stem}_numeric ORDER BY k",
            f"DELETE FROM test.{stem}_numeric WHERE k=-9; UPDATE test.{stem}_numeric SET k=1 WHERE k=0",
        )
        simple(
            "nonclustered",
            "(a VARCHAR(40) COLLATE utf8mb4_general_ci,b BIGINT UNSIGNED,v VARCHAR(50),PRIMARY KEY(b,a) NONCLUSTERED)",
            f"INSERT INTO test.{stem}_nonclustered VALUES('AbC ',1,'first'),('abc',2,'second'),('中',0,'delete'),('Max ',18446744073709551615,'maximum')",
            f"SELECT b,HEX(a),v FROM test.{stem}_nonclustered ORDER BY b,HEX(a)",
            f"BEGIN; DELETE FROM test.{stem}_nonclustered WHERE b=0; UPDATE test.{stem}_nonclustered SET b=3 WHERE b=1; UPDATE test.{stem}_nonclustered SET b=1 WHERE b=2; UPDATE test.{stem}_nonclustered SET a='ABC',b=2 WHERE b=3; UPDATE test.{stem}_nonclustered SET b=4 WHERE b=18446744073709551615; COMMIT; INSERT INTO test.{stem}_nonclustered VALUES('temporary',5,'temporary'); UPDATE test.{stem}_nonclustered SET b=6 WHERE b=5; DELETE FROM test.{stem}_nonclustered WHERE b=6",
        )
        simple(
            "temporal",
            "(k DECIMAL(30,10),t DATETIME(6),v VARCHAR(50),PRIMARY KEY(t,k) CLUSTERED)",
            f"INSERT INTO test.{stem}_temporal VALUES(-12345678901234567890.1234567890,'2024-02-29 23:59:59.123456','first'),(0,'2024-01-01 00:00:00.000001','second')",
            f"SELECT k,t,v FROM test.{stem}_temporal ORDER BY t,k",
            f"DELETE FROM test.{stem}_temporal WHERE k<0; UPDATE test.{stem}_temporal SET t='2025-01-01 00:00:00.654321' WHERE k=0",
        )
        fixture.logical = f"test.{stem}_shape"
        fixture.up(
            f"CREATE TABLE {fixture.logical}(a VARCHAR(40) COLLATE utf8mb4_general_ci,b BIGINT,PRIMARY KEY(b,a) CLUSTERED); INSERT INTO {fixture.logical} VALUES('AbC ',1)"
        )
        saved_ts = ""
        for attempt in (
            "1",
            "2",
        ):
            if attempt == "1":
                order = "a,b"
                collate = "utf8mb4_general_ci"
            else:
                order = "b,a"
                collate = "utf8mb4_bin"
            fixture.down(
                f"DROP TABLE IF EXISTS {fixture.logical}; CREATE TABLE {fixture.logical}(a VARCHAR(40) COLLATE {collate},b BIGINT,PRIMARY KEY({order}))"
            )
            fixture.log = fixture.work / f"shape-{attempt}.log"
            fixture.start()
            fixture.expect_failure("invalid common-key definition")
            fixture.log_contains("snapshot target schema: (index definition|primary key collation) mismatch")
            assert fixture.down(f"SELECT COUNT(*) FROM {fixture.logical}") == "0"
            assert (
                fixture.down(
                    f"SELECT done=0 AND last_key IS NULL AND rows_copied=0 FROM tidb_cdc.snapshots {fixture.where_feed()}"
                )
                == "1"
            )
            ts = fixture.down(f"SELECT ts FROM tidb_cdc.checkpoints {fixture.where_feed()}")
            if saved_ts:
                assert ts == saved_ts
            saved_ts = ts
        fixture.down(
            f"DROP TABLE {fixture.logical}; CREATE TABLE {fixture.logical}(a VARCHAR(40) COLLATE utf8mb4_general_ci,b BIGINT,PRIMARY KEY(b,a))"
        )
        fixture.log = fixture.work / "shape-fixed.log"
        fixture.start()
        query = f"SELECT b,HEX(a) FROM {fixture.logical} ORDER BY b,HEX(a)"
        fixture.compare(
            query,
            "primary order/collation mismatch is rejected before writes; fixing target resumes the original snapshot",
        )
        assert fixture.down(f"SELECT ts FROM tidb_cdc.snapshots {fixture.where_feed()}") == saved_ts
        print(f"All {fixture.label} common-key checks passed. Logs: {fixture.work}", flush=True)


if __name__ == "__main__":
    main()
