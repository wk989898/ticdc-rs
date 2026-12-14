"""Local CDC integration test for unique-key."""

import re
from textwrap import dedent

from stream_fixture import StreamFixture


def main():
    with StreamFixture("unique-key", None, 4, mysql_flag="UNIQUE_KEY_MYSQL") as fixture:
        stem = "mysql_unique" if fixture.mysql else "unique"
        fixture.logical = f"test.{stem}_items"
        destination = f"unique_key_dest.{stem}_items"
        fixture.up(
            dedent(
                f"""\
            CREATE TABLE {fixture.logical}(name VARCHAR(48) COLLATE utf8mb4_general_ci NOT NULL,shard BIGINT UNSIGNED NOT NULL,raw VARBINARY(8) NOT NULL,n BIGINT,payload JSON,v VARCHAR(50),UNIQUE KEY nullable_key(n),UNIQUE KEY identity_key(shard,name(16)),UNIQUE KEY binary_key(raw));
            INSERT INTO {fixture.logical} VALUES('',0,X'00',NULL,JSON_ARRAY(0),'copied'),('a',0,X'01',NULL,JSON_ARRAY(1),'first'),('Z',0,X'02',NULL,JSON_ARRAY(2),'second'),('Max long suffix with spaces ',18446744073709551615,X'FF',NULL,JSON_ARRAY(3),'maximum');
            INSERT INTO {fixture.logical}(name,shard,raw,payload,v)
            SELECT CONCAT(IF(number%2=0,'Z','a'),LPAD(number,5,'0')),1+number DIV 128,UNHEX(LPAD(HEX(number+16),4,'0')),JSON_ARRAY(number,NULL,'中文'),CONCAT('seed-',number)
            FROM (SELECT 1+a.n+10*b.n+100*c.n AS number FROM
             (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) a
             CROSS JOIN (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) b
             CROSS JOIN (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5) c) numbers WHERE number<=512;
            """
            ),
            from_file=True,
        )
        fixture.start()
        fixture.observe_partial_snapshot(256)
        fixture.stop()
        assert (
            fixture.down(
                f"SELECT (SELECT COUNT(*) FROM {fixture.logical})=rows_copied FROM tidb_cdc.snapshots {fixture.where_feed()}"
            )
            == "1"
        )
        snapshot_ts = fixture.down(f"SELECT ts FROM tidb_cdc.snapshots {fixture.where_feed()}")
        print(
            f"PASS: {fixture.label} NOT NULL UNIQUE snapshot data/tuple cursor commit atomically across kill -9",
            flush=True,
        )
        fixture.up(
            dedent(
                f"""\
            DELETE FROM {fixture.logical} WHERE shard=0 AND name='';
            INSERT INTO {fixture.logical} VALUES(' ',0,X'0001',NULL,JSON_ARRAY(4),'inserted before cursor');
            ALTER TABLE {fixture.logical} RENAME INDEX identity_key TO replica_key;
            ALTER TABLE {fixture.logical} ADD COLUMN score INT NOT NULL DEFAULT 7;
            ALTER TABLE {fixture.logical} CHANGE name label VARCHAR(48) COLLATE utf8mb4_general_ci NOT NULL AFTER raw;
            CREATE DATABASE IF NOT EXISTS unique_key_dest;
            RENAME TABLE {fixture.logical} TO {destination};
            UPDATE {destination} SET label='MAX LONG SUFFIX WITH SPACES' WHERE shard=18446744073709551615;
            """
            ),
            from_file=True,
        )
        fixture.start(0)
        query = f"SELECT shard,HEX(label),HEX(raw),n,CAST(payload AS CHAR),v,score FROM {destination} ORDER BY shard,HEX(label),HEX(raw)"
        fixture.compare(
            query,
            "NOT NULL composite/prefix/CI UNIQUE snapshot resumes at its original TSO through offline DML/index/column/table rename",
        )
        assert fixture.down(f"SELECT ts FROM tidb_cdc.snapshots {fixture.where_feed()}") == snapshot_ts
        assert (
            fixture.down(f"SELECT done=1 AND rows_copied=516 FROM tidb_cdc.snapshots {fixture.where_feed()}")
            == "1"
        )
        assert (
            fixture.down(
                f"SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema='unique_key_dest' AND table_name='{stem}_items' AND index_name='PRIMARY'"
            )
            == "0"
        )
        fixture.up(
            dedent(
                f"""\
            SET tidb_enable_1pc=OFF;
            SET tidb_enable_async_commit=OFF;
            BEGIN;
            UPDATE {destination} SET label='temporary' WHERE raw=X'01';
            UPDATE {destination} SET label='A ' WHERE raw=X'02';
            UPDATE {destination} SET label='z' WHERE raw=X'01';
            UPDATE {destination} SET raw=X'FEFE' WHERE v='first';
            UPDATE {destination} SET raw=X'01' WHERE v='second';
            UPDATE {destination} SET raw=X'02' WHERE v='first';
            UPDATE {destination} SET shard=99 WHERE v='seed-1';
            DELETE FROM {destination} WHERE v='maximum';
            INSERT INTO {destination}(shard,label,raw) VALUES(100,'no-op',X'FE');
            DELETE FROM {destination} WHERE shard=100;
            COMMIT;
            BEGIN;
            UPDATE {destination} SET shard=999 WHERE v='seed-2';
            ROLLBACK;
            """
            ),
            from_file=True,
        )
        fixture.compare(
            query,
            "hidden-rowid UNIQUE and secondary-UNIQUE swaps, DELETE, no-op delete and rollback preserve all rows",
        )
        fixture.stop()
        fixture.up(
            dedent(
                f"""\
            ALTER TABLE {destination} DROP INDEX replica_key;
            UPDATE {destination} SET raw=X'FFFF',v='new selected binary key' WHERE raw=X'02';
            DELETE FROM {destination} WHERE raw=X'01';
            INSERT INTO {destination}(shard,label,raw,v) VALUES(0,'same key now allowed',X'01','key reused');
            """
            ),
            from_file=True,
        )
        fixture.start()
        fixture.compare(
            query, "dropping the selected UNIQUE switches to the next NOT NULL UNIQUE across restart"
        )
        fixture.stop()
        fixture.logical = f"test.{stem}_default"
        fixture.log = fixture.work / "default.log"
        fixture.up(
            dedent(
                f"""\
            CREATE TABLE {fixture.logical}(v VARCHAR(40) NOT NULL,UNIQUE KEY old_key(v));
            INSERT INTO {fixture.logical} VALUES('omitted key column');
            ALTER TABLE {fixture.logical} ADD COLUMN k INT NOT NULL DEFAULT 7;
            ALTER TABLE {fixture.logical} DROP INDEX old_key, ADD UNIQUE KEY identity_key(k);
            """
            ),
            from_file=True,
        )
        fixture.start()
        query = f"SELECT k,v FROM {fixture.logical} ORDER BY k"
        fixture.compare(
            query, "snapshot restores an added NOT NULL UNIQUE column missing from the stored row"
        )
        fixture.up(
            f"ALTER TABLE {fixture.logical} ALTER COLUMN k SET DEFAULT 9; UPDATE {fixture.logical} SET v='stored origin default'; UPDATE {fixture.logical} SET k=11"
        )
        fixture.compare(query, "old UNIQUE values use the original column default before key update")
        fixture.stop()
        for suffix in (
            "none",
            "nullable",
            "composite",
        ):
            fixture.logical = f"test.{stem}_bad_{suffix}"
            fixture.log = fixture.work / f"bad-{suffix}.log"
            match str(suffix):
                case "none":
                    key = ""
                case "nullable":
                    key = ", UNIQUE KEY unusable(a)"
                case "composite":
                    key = ", UNIQUE KEY unusable(b,a)"
            fixture.up(
                f"CREATE TABLE {fixture.logical}(a INT,b INT NOT NULL{key}); INSERT INTO {fixture.logical} VALUES(NULL,1),(NULL,2)"
            )
            fixture.start()
            fixture.expect_failure("invalid unique-key definition")
            fixture.log_contains(
                re.escape("requires a PRIMARY KEY or a UNIQUE key with all columns NOT NULL")
            )
            assert (
                fixture.down(
                    f"SELECT COUNT(*) FROM tidb_cdc.checkpoints WHERE SUBSTRING_INDEX(CAST(feed AS CHAR),':',-1)='{fixture.logical}'"
                )
                == "0"
            )
            assert (
                fixture.down(
                    f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='test' AND table_name='{stem}_bad_{suffix}'"
                )
                == "0"
            )
        print(
            f"PASS: {fixture.label} missing/nullable/composite-nullable keys are rejected before checkpoint or target creation",
            flush=True,
        )
        print(f"All {fixture.label} unique-key checks passed. Logs: {fixture.work}", flush=True)


if __name__ == "__main__":
    main()
