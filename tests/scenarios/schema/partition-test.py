"""Local CDC integration test for partition."""

import re
import time
from textwrap import dedent

from stream_fixture import StreamFixture


def main():
    with StreamFixture("partition", None, 8, mysql_flag="PARTITION_MYSQL") as fixture:
        stem = "mysql_partition" if fixture.mysql else "part_test"
        fixture.logical = f"test.{stem}_items"
        destination = f"partition_dest.{stem}_items"
        fixture.up(
            dedent(
                f"""\
            CREATE TABLE {fixture.logical}(id BIGINT PRIMARY KEY CLUSTERED,payload JSON,v VARCHAR(50)) PARTITION BY RANGE(id)(PARTITION neg VALUES LESS THAN(0),PARTITION mid VALUES LESS THAN(1000),PARTITION tail VALUES LESS THAN(MAXVALUE));
            INSERT INTO {fixture.logical} VALUES(-9223372036854775808,JSON_ARRAY(0),'minimum'),(9223372036854775807,JSON_ARRAY(1),'maximum');
            INSERT INTO {fixture.logical} SELECT number-256,JSON_ARRAY(number,NULL,'中文'),CONCAT('seed-',number) FROM
             (SELECT 1+a.n+10*b.n+100*c.n AS number FROM
             (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) a
             CROSS JOIN (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) b
             CROSS JOIN (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5) c) numbers WHERE number<=512;
            SPLIT TABLE {fixture.logical} PARTITION(neg) BY(-100);
            SPLIT TABLE {fixture.logical} PARTITION(mid) BY(100);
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
            INSERT INTO {fixture.logical} VALUES(-256,JSON_ARRAY(2),'insert before cursor');
            UPDATE {fixture.logical} SET id=1002,v='move partition offline' WHERE id=-2;
            ALTER TABLE {fixture.logical} ADD COLUMN score INT NOT NULL DEFAULT 7;
            CREATE DATABASE IF NOT EXISTS partition_dest;
            RENAME TABLE {fixture.logical} TO {destination};
            ALTER TABLE {destination} REORGANIZE PARTITION tail INTO(PARTITION upper VALUES LESS THAN(2000),PARTITION tail VALUES LESS THAN(MAXVALUE));
            INSERT INTO {destination}(id,payload,v) VALUES(1500,JSON_ARRAY(3),'new reorganized partition');
            """
            ),
            from_file=True,
        )
        fixture.start(0)
        query = f"SELECT id,CAST(payload AS CHAR),v,score FROM {destination} ORDER BY id"
        fixture.compare(
            query,
            "partition snapshot resumes from its original TSO across kill -9, DML, ADD COLUMN, cross-DB rename and REORGANIZE",
            barrier=True,
            attempts=160,
        )
        assert fixture.down(f"SELECT ts FROM tidb_cdc.snapshots {fixture.where_feed()}") == snapshot_ts
        assert (
            fixture.down(f"SELECT done=1 AND rows_copied=514 FROM tidb_cdc.snapshots {fixture.where_feed()}")
            == "1"
        )
        fixture.up(
            dedent(
                f"""\
            SET tidb_enable_1pc=OFF;
            SET tidb_enable_async_commit=OFF;
            BEGIN;
            INSERT INTO {destination}(id,payload,v) VALUES(-1000,JSON_ARRAY(4),'negative'),(500,JSON_ARRAY(5),'middle'),(9223372036854775806,JSON_ARRAY(6),'tail');
            UPDATE {destination} SET id=2001,v='move partition live' WHERE id=500;
            DELETE FROM {destination} WHERE id=1;
            COMMIT;
            BEGIN;
            INSERT INTO {destination}(id,v) VALUES(999,'rollback');
            ROLLBACK;
            SPLIT TABLE {destination} PARTITION(upper) BY(1500);
            UPDATE {destination} SET v='after physical Region split' WHERE id=1500;
            """
            ),
            from_file=True,
        )
        fixture.compare(
            query,
            "cross-partition 2PC, PK movement, DELETE, rollback and live physical Region split",
            barrier=True,
            attempts=160,
        )
        old_id = fixture.up(
            f"SELECT TIDB_PARTITION_ID FROM information_schema.partitions WHERE table_schema='partition_dest' AND table_name='{stem}_items' AND partition_name='mid'"
        )
        fixture.up(
            f"ALTER TABLE {destination} TRUNCATE PARTITION mid; INSERT INTO {destination}(id,v) VALUES(600,'new truncated physical ID')"
        )
        new_id = fixture.up(
            f"SELECT TIDB_PARTITION_ID FROM information_schema.partitions WHERE table_schema='partition_dest' AND table_name='{stem}_items' AND partition_name='mid'"
        )
        assert new_id != old_id
        fixture.compare(
            query,
            "TRUNCATE PARTITION switches physical IDs at the DDL barrier without skipping new writes",
            barrier=True,
            attempts=160,
        )
        fixture.stop()
        fixture.up(
            dedent(
                f"""\
            ALTER TABLE {destination} DROP PARTITION neg;
            ALTER TABLE {destination} DROP PARTITION tail;
            ALTER TABLE {destination} ADD PARTITION(PARTITION newer VALUES LESS THAN(3000),PARTITION tail VALUES LESS THAN(MAXVALUE));
            INSERT INTO {destination}(id,v) VALUES(2500,'added partition'),(3500,'new tail');
            """
            ),
            from_file=True,
        )
        fixture.start()
        fixture.compare(
            query,
            "offline DROP/ADD PARTITION removes discarded data and catches writes in new physical spans",
            barrier=True,
            attempts=160,
        )
        fixture.up(
            f"ALTER TABLE {destination} REMOVE PARTITIONING; INSERT INTO {destination}(id,v) VALUES(-1,'unpartitioned')"
        )
        fixture.compare(
            query, "REMOVE PARTITIONING switches to the new logical table ID", barrier=True, attempts=160
        )
        fixture.up(
            f"ALTER TABLE {destination} PARTITION BY HASH(id) PARTITIONS 3; INSERT INTO {destination}(id,v) VALUES(5000,'HASH repartitioned')"
        )
        fixture.compare(
            query,
            "PARTITION BY HASH switches logical and physical IDs while preserving existing data",
            barrier=True,
            attempts=160,
        )
        fixture.up(
            f"ALTER TABLE {destination} COALESCE PARTITION 1; INSERT INTO {destination}(id,v) VALUES(5001,'coalesced')"
        )
        fixture.compare(
            query, "COALESCE PARTITION refreshes all replacement physical spans", barrier=True, attempts=160
        )
        fixture.up(
            f"TRUNCATE TABLE {destination}; INSERT INTO {destination}(id,v) VALUES(1,'whole table truncate')"
        )
        fixture.compare(
            query,
            "whole-table TRUNCATE retains partition definitions and follows all new physical IDs",
            barrier=True,
            attempts=160,
        )
        fixture.stop()

        def simple(suffix, definition, seed, query, dml):
            fixture.logical = f"test.{stem}_{suffix}"
            fixture.log = fixture.work / f"{suffix}.log"
            fixture.up(
                f"SET SESSION tidb_enable_list_partition=ON; CREATE TABLE {fixture.logical}{definition}; {seed}"
            )
            fixture.start()
            fixture.compare(query, f"{suffix} partition snapshot/auto-CREATE", barrier=True, attempts=160)
            fixture.up(dml)
            fixture.compare(
                query, f"{suffix} partition CDC update/delete/movement", barrier=True, attempts=160
            )
            fixture.stop()

        simple(
            "columns",
            "(k DATE,tag VARCHAR(40) COLLATE utf8mb4_bin,v INT,PRIMARY KEY(k,tag) CLUSTERED) PARTITION BY RANGE COLUMNS(k,tag)(PARTITION old VALUES LESS THAN('2024-01-01','m'),PARTITION newer VALUES LESS THAN(MAXVALUE,MAXVALUE))",
            f"INSERT INTO test.{stem}_columns VALUES('2023-01-01','a',1),('2024-01-01','z',2)",
            f"SELECT k,HEX(tag),v FROM test.{stem}_columns ORDER BY k,tag",
            f"UPDATE test.{stem}_columns SET k='2025-01-01',tag='changed' WHERE v=1; DELETE FROM test.{stem}_columns WHERE v=2",
        )
        simple(
            "list",
            "(k VARCHAR(40) COLLATE utf8mb4_bin NOT NULL,v INT,UNIQUE KEY identity_key(k)) PARTITION BY LIST COLUMNS(k)(PARTITION first VALUES IN('a','b'),PARTITION second VALUES IN('中','z'))",
            f"INSERT INTO test.{stem}_list VALUES('a',1),('中',2)",
            f"SELECT HEX(k),v FROM test.{stem}_list ORDER BY HEX(k)",
            f"UPDATE test.{stem}_list SET k='z' WHERE k='a'; DELETE FROM test.{stem}_list WHERE k='中'",
        )
        simple(
            "tuples",
            "(a INT,b VARCHAR(40) COLLATE utf8mb4_bin,v INT,PRIMARY KEY(a,b) CLUSTERED) PARTITION BY LIST COLUMNS(a,b)(PARTITION first VALUES IN((1,'A B'),(2,'中')),PARTITION second VALUES IN((3,'a,b'),(4,'z')))",
            f"INSERT INTO test.{stem}_tuples VALUES(1,'A B',1),(2,'中',2)",
            f"SELECT a,HEX(b),v FROM test.{stem}_tuples ORDER BY a,b",
            f"UPDATE test.{stem}_tuples SET a=3,b='a,b' WHERE a=1; DELETE FROM test.{stem}_tuples WHERE a=2",
        )
        simple(
            "integers",
            "(id INT PRIMARY KEY NONCLUSTERED,v INT) PARTITION BY LIST(id)(PARTITION first VALUES IN(1,2),PARTITION last VALUES IN(3,4))",
            f"INSERT INTO test.{stem}_integers VALUES(1,1),(2,2)",
            f"SELECT id,v FROM test.{stem}_integers ORDER BY id",
            f"UPDATE test.{stem}_integers SET id=3 WHERE id=1; DELETE FROM test.{stem}_integers WHERE id=2",
        )
        simple(
            "key",
            "(id INT PRIMARY KEY CLUSTERED,v INT) PARTITION BY KEY() PARTITIONS 3",
            f"INSERT INTO test.{stem}_key VALUES(1,1),(2,2),(3,3)",
            f"SELECT id,v FROM test.{stem}_key ORDER BY id",
            f"UPDATE test.{stem}_key SET id=4 WHERE id=1; DELETE FROM test.{stem}_key WHERE id=2",
        )
        fixture.logical = f"test.{stem}_key"
        fixture.log = fixture.work / "key-truncate.log"
        partition = ""
        for p in fixture.up(
            f"SELECT PARTITION_NAME FROM information_schema.partitions WHERE table_schema='test' AND table_name='{stem}_key' ORDER BY partition_ordinal_position"
        ).splitlines():
            if fixture.up(f"SELECT COUNT(*) FROM {fixture.logical} PARTITION(`{p}`)") != "0":
                partition = p
                break
        assert bool(partition)
        before = fixture.down(f"SELECT COUNT(*) FROM {fixture.logical}")
        fixture.up(f"ALTER TABLE {fixture.logical} TRUNCATE PARTITION `{partition}`")
        fixture.start()
        if fixture.mysql:
            fixture.expect_failure("invalid partition definition")
            fixture.log_contains(re.escape("KEY partition TRUNCATE requires TiDB downstream"))
            assert fixture.down(f"SELECT COUNT(*) FROM {fixture.logical}") == before
            assert fixture.down(f"SELECT COUNT(*) FROM tidb_cdc.pending_ddl {fixture.where_feed()}") == "0"
            print(
                "PASS: MySQL KEY partition TRUNCATE rejects incompatible hash semantics before changing target data",
                flush=True,
            )
        else:
            fixture.compare(
                query,
                "TiDB KEY partition TRUNCATE follows the source partition membership",
                barrier=True,
                attempts=160,
            )
        fixture.stop()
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
            SET SESSION tidb_enable_list_partition=ON;
            CREATE TABLE {fixture.logical}(k VARCHAR(40) COLLATE utf8mb4_bin NOT NULL,v INT,UNIQUE KEY identity_key(k)) PARTITION BY LIST COLUMNS(k)(PARTITION first VALUES IN('a\\b','a''b','A B'),PARTITION last VALUES IN('中','z'));
            INSERT INTO {fixture.logical} VALUES('a\\b',1),('a''b',2),('A B',3);
            """
            ),
            from_file=True,
        )
        query = f"SELECT HEX(k),v FROM {fixture.logical} ORDER BY HEX(k)"
        fixture.compare(
            query,
            "CREATE with NO_BACKSLASH_ESCAPES preserves partition string boundaries and rows",
            barrier=True,
            attempts=160,
        )
        fixture.stop()
        fixture.logical = f"test.{stem}_shape"
        fixture.log = fixture.work / "shape.log"
        fixture.up(
            f"CREATE TABLE {fixture.logical}(id INT PRIMARY KEY CLUSTERED,v INT) PARTITION BY RANGE(id)(PARTITION first VALUES LESS THAN(100),PARTITION last VALUES LESS THAN(MAXVALUE)); INSERT INTO {fixture.logical} VALUES(1,1),(101,2)"
        )
        fixture.down(
            f"CREATE TABLE {fixture.logical}(id INT PRIMARY KEY,v INT) PARTITION BY RANGE(id)(PARTITION first VALUES LESS THAN(50),PARTITION last VALUES LESS THAN(MAXVALUE))"
        )
        fixture.start()
        fixture.expect_failure("invalid partition definition")
        fixture.log_contains(re.escape("snapshot target schema: partition definition mismatch"))
        assert (
            fixture.down(
                f"SELECT done=0 AND rows_copied=0 AND last_key IS NULL FROM tidb_cdc.snapshots {fixture.where_feed()}"
            )
            == "1"
        )
        ts = fixture.down(f"SELECT ts FROM tidb_cdc.snapshots {fixture.where_feed()}")
        fixture.down(f"DROP TABLE {fixture.logical}")
        fixture.start()
        query = f"SELECT id,v FROM {fixture.logical} ORDER BY id"
        fixture.compare(
            query,
            "partition-bound mismatch stops before writes; fixing the target resumes the original TSO",
            barrier=True,
            attempts=160,
        )
        assert fixture.down(f"SELECT ts FROM tidb_cdc.snapshots {fixture.where_feed()}") == ts
        fixture.stop()
        if fixture.mysql:
            fixture.logical = f"test.{stem}_crash"
            fixture.log = fixture.work / "crash.log"
            fixture.up(
                f"CREATE TABLE {fixture.logical}(id INT PRIMARY KEY CLUSTERED,v INT) PARTITION BY RANGE(id)(PARTITION first VALUES LESS THAN(100),PARTITION last VALUES LESS THAN(200)); INSERT INTO {fixture.logical} VALUES(1,1),(101,2)"
            )
            fixture.start()
            query = f"SELECT id,v FROM {fixture.logical} ORDER BY id"
            fixture.compare(query, "partition DDL crash baseline", barrier=True, attempts=160)
            parts = (
                f"FROM information_schema.partitions WHERE table_schema='test' AND table_name='{stem}_crash'"
            )
            fixture.crash_ddl(
                f"ALTER TABLE {fixture.logical} ADD PARTITION(PARTITION tail VALUES LESS THAN(MAXVALUE))",
                f"SELECT COUNT(*) {parts} AND partition_name='tail'",
                "ADD PARTITION",
                query=query,
            )
            fixture.crash_ddl(
                f"ALTER TABLE {fixture.logical} REORGANIZE PARTITION tail INTO(PARTITION upper VALUES LESS THAN(300),PARTITION tail VALUES LESS THAN(MAXVALUE))",
                f"SELECT COUNT(*) {parts} AND partition_name='upper'",
                "REORGANIZE PARTITION",
                query=query,
            )
            fixture.crash_ddl(
                f"ALTER TABLE {fixture.logical} DROP PARTITION upper",
                f"SELECT COUNT(*)=0 {parts} AND partition_name='upper'",
                "DROP PARTITION",
                query=query,
            )
            fixture.crash_ddl(
                f"ALTER TABLE {fixture.logical} TRUNCATE PARTITION first",
                f"SELECT COUNT(*)=0 FROM {fixture.logical} WHERE id<100",
                "TRUNCATE PARTITION",
                query=query,
            )
            fixture.stop()
            fixture.logical = f"test.{stem}_mode"
            fixture.log = fixture.work / "mode-crash.log"
            query = f"SELECT HEX(k),v FROM {fixture.logical} ORDER BY HEX(k)"
            fixture.start()
            fixture.compare(query, "escaped partition DDL crash baseline", barrier=True, attempts=160)
            parts = (
                f"FROM information_schema.partitions WHERE table_schema='test' AND table_name='{stem}_mode'"
            )
            fixture.crash_ddl(
                f"SET SESSION sql_mode='NO_BACKSLASH_ESCAPES'; ALTER TABLE {fixture.logical} ADD PARTITION(PARTITION extra VALUES IN('extra\\value'))",
                f"SELECT COUNT(*) {parts} AND partition_name='extra'",
                "NO_BACKSLASH_ESCAPES ADD PARTITION",
                query=query,
            )
        print(f"All {fixture.label} partition checks passed. Logs: {fixture.work}", flush=True)


if __name__ == "__main__":
    main()
