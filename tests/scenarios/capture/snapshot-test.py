"""Local CDC integration test for snapshot."""

import time
from textwrap import dedent

from stream_fixture import StreamFixture


def main():
    with StreamFixture("snapshot", "test.snapshot_items", 16) as fixture:
        fixture.log = fixture.work / "full.log"
        fixture.up(
            dedent(
                """\
            CREATE TABLE test.snapshot_items(id BIGINT PRIMARY KEY CLUSTERED AUTO_INCREMENT,v VARCHAR(80),n BIGINT,u BIGINT UNSIGNED,f FLOAT,d DOUBLE,raw_bytes VARBINARY(16),bits BIT(64),e ENUM('a','b'),s SET('a','b'));
            SET SESSION sql_mode=CONCAT(@@sql_mode,',NO_AUTO_VALUE_ON_ZERO');
            INSERT INTO test.snapshot_items VALUES
             (-9223372036854775808,'中文',-9223372036854775808,18446744073709551615,1e-45,2.2250738585072014e-308,X'0027FF',18446744073709551615,'a','a,b'),
             (-1,'delete copied row',-1,1,-3.1415927,-1.2345678901234567,X'',0,'b','b'),
             (0,'zero auto_increment key',NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL),
             (9223372036854775807,'future page',9223372036854775807,0,3.4028234e38,1.7976931348623157e308,X'00',1,'a','a');
            INSERT INTO test.snapshot_items(id,v,n,u,f,d,raw_bytes,bits,e,s)
            SELECT number,CONCAT('seed-',number),-number,18446744073709551615-number,0.123456789,2.2250738585072014e-308,UNHEX(LPAD(HEX(number),8,'0')),number,'a','a,b'
            FROM (SELECT 1+a.n+10*b.n+100*c.n+1000*d.n+10000*e.n AS number FROM
             (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) a
             CROSS JOIN (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) b
             CROSS JOIN (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) c
             CROSS JOIN (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) d
             CROSS JOIN (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) e) numbers WHERE number<=16384;
            """
            ),
            from_file=True,
        )
        fixture.start()
        fixture.observe_partial_snapshot(8192)
        fixture.stop()
        assert fixture.down(f"SELECT done FROM tidb_cdc.snapshots {fixture.where_feed()}") == "0"
        assert (
            fixture.down(
                f"SELECT (SELECT COUNT(*) FROM test.snapshot_items)=rows_copied FROM tidb_cdc.snapshots {fixture.where_feed()}"
            )
            == "1"
        )
        snapshot_ts = fixture.down(f"SELECT ts FROM tidb_cdc.snapshots {fixture.where_feed()}")
        cursor = fixture.down(f"SELECT last_key FROM tidb_cdc.snapshots {fixture.where_feed()}")
        assert int(cursor) < 16384
        print(
            f"PASS: snapshot kill -9 leaves data/cursor/row-count atomic (ts={snapshot_ts} cursor={cursor})",
            flush=True,
        )
        # The fixture now has only legacy integer cursors. Exercise the
        # metadata upgrade while an actual integer snapshot is partially committed.
        fixture.down("ALTER TABLE tidb_cdc.snapshots MODIFY last_key VARCHAR(32)")
        fixture.down("RENAME TABLE test.snapshot_items TO test.snapshot_hidden")
        fixture.start()
        fixture.expect_failure("missing snapshot target")
        assert fixture.down(f"SELECT last_key FROM tidb_cdc.snapshots {fixture.where_feed()}") == cursor
        assert fixture.down(f"SELECT done FROM tidb_cdc.snapshots {fixture.where_feed()}") == "0"
        assert (
            fixture.down(
                "SELECT DATA_TYPE FROM information_schema.columns WHERE table_schema='tidb_cdc' AND table_name='snapshots' AND column_name='last_key'"
            )
            == "longtext"
        )
        assert (
            fixture.down(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='test' AND table_name='snapshot_items'"
            )
            == "0"
        )
        fixture.down("RENAME TABLE test.snapshot_hidden TO test.snapshot_items")
        print(
            "PASS: missing partial target is rejected without advancing or silently recreating it", flush=True
        )
        print("PASS: legacy integer snapshot cursor upgrades to LONGTEXT without losing progress", flush=True)
        fixture.up(
            dedent(
                """\
            UPDATE test.snapshot_items SET v='updated copied row',f=3.4028234e38,d=-1e-200 WHERE id=-9223372036854775808;
            UPDATE test.snapshot_items SET v='updated future page',f=1e-45,d=1.7976931348623157e308 WHERE id=9223372036854775807;
            DELETE FROM test.snapshot_items WHERE id IN (-1,16384);
            INSERT INTO test.snapshot_items(id,v) VALUES(-50,'inserted before snapshot cursor'),(20000,'inserted after snapshot cursor');
            ALTER TABLE test.snapshot_items ADD COLUMN added INT NOT NULL DEFAULT 7;
            UPDATE test.snapshot_items SET added=9,v='zero updated' WHERE id=0;
            CREATE DATABASE snapshot_dest;
            RENAME TABLE test.snapshot_items TO snapshot_dest.ready;
            INSERT INTO snapshot_dest.ready(id,v,added) VALUES(20001,'after rename',11);
            """
            ),
            from_file=True,
        )
        # Changing this flag on restart must not discard an already recorded snapshot.
        fixture.start(0)
        query = "SELECT id,HEX(v),n,u,CAST(f AS DOUBLE),d,HEX(raw_bytes),CAST(bits AS UNSIGNED),e+0,s+0,added FROM snapshot_dest.ready ORDER BY id"
        fixture.compare(
            query,
            "fixed-TS snapshot resumes across concurrent DML/ADD COLUMN/RENAME and hands off to CDC",
            label=False,
        )
        assert fixture.down(f"SELECT ts FROM tidb_cdc.snapshots {fixture.where_feed()}") == snapshot_ts
        assert fixture.down(f"SELECT done FROM tidb_cdc.snapshots {fixture.where_feed()}") == "1"
        assert fixture.down(f"SELECT rows_copied FROM tidb_cdc.snapshots {fixture.where_feed()}") == "16388"
        fixture.stop()
        fixture.logical = "test.snapshot_unsigned"
        fixture.log = fixture.work / "unsigned.log"
        fixture.up(
            "CREATE TABLE test.snapshot_unsigned(id BIGINT UNSIGNED PRIMARY KEY CLUSTERED,v VARCHAR(30)); INSERT INTO test.snapshot_unsigned VALUES(0,'zero'),(9223372036854775808,'high bit'),(18446744073709551615,'maximum')"
        )
        fixture.start()
        query = "SELECT id,v FROM test.snapshot_unsigned ORDER BY id"
        fixture.compare(
            query, "unsigned primary-key snapshot covers zero, high-bit and u64::MAX", label=False
        )
        assert (
            fixture.down(f"SELECT last_key FROM tidb_cdc.snapshots {fixture.where_feed()}")
            == "18446744073709551615"
        )
        fixture.up(
            "UPDATE test.snapshot_unsigned SET v='updated maximum' WHERE id=18446744073709551615; INSERT INTO test.snapshot_unsigned VALUES(1,'new below cursor')"
        )
        fixture.compare(query, "unsigned primary-key snapshot hands off to ordered CDC", label=False)
        fixture.stop()
        fixture.logical = "test.snapshot_skip"
        fixture.log = fixture.work / "skip.log"
        fixture.up(
            "CREATE TABLE test.snapshot_skip(id BIGINT PRIMARY KEY CLUSTERED,v VARCHAR(30)); INSERT INTO test.snapshot_skip VALUES(1,'preloaded')"
        )
        fixture.down(
            "CREATE TABLE test.snapshot_skip(id BIGINT PRIMARY KEY,v VARCHAR(30)); INSERT INTO test.snapshot_skip VALUES(1,'preloaded')"
        )
        fixture.start(0)
        for _ in range(120):
            fixture.alive()
            if (
                fixture.down(f"SELECT done FROM tidb_cdc.snapshots {fixture.where_feed()}", check=False)
                == "1"
            ):
                break
            time.sleep(0.1)
        assert fixture.down(f"SELECT rows_copied FROM tidb_cdc.snapshots {fixture.where_feed()}") == "0"
        fixture.up(
            "UPDATE test.snapshot_skip SET v='updated preloaded' WHERE id=1; INSERT INTO test.snapshot_skip VALUES(2,'incremental')"
        )
        query = "SELECT id,v FROM test.snapshot_skip ORDER BY id"
        fixture.compare(
            query, "SNAPSHOT=0 preserves an existing baseline and captures subsequent changes", label=False
        )
        print(f"All snapshot checks passed. Logs: {fixture.work}", flush=True)


if __name__ == "__main__":
    main()
