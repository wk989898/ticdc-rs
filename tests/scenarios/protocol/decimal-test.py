"""Local CDC integration test for decimal."""

from textwrap import dedent

from stream_fixture import StreamFixture


def main():
    with StreamFixture("decimal", "test.decimal_items", 1, mysql_flag="DECIMAL_MYSQL", utf8=False) as fixture:
        if fixture.mysql:
            fixture.logical = "test.mysql_decimal"
        fixture.up(
            dedent(
                f"""\
            CREATE TABLE {fixture.logical}(id BIGINT PRIMARY KEY CLUSTERED,a DECIMAL(65,30),whole DECIMAL(65,0),fraction DECIMAL(30,30),u DECIMAL(65,30) UNSIGNED,small DECIMAL(9,4),normal NUMERIC DEFAULT 12345,KEY ix_small(small));
            INSERT INTO {fixture.logical} VALUES
             (1,CONCAT(REPEAT('9',35),'.',REPEAT('9',30)),REPEAT('9',65),CONCAT('0.',REPEAT('0',29),'1'),CONCAT(REPEAT('9',35),'.',REPEAT('9',30)),99999.9999,12345),
             (2,CONCAT('-',REPEAT('9',35),'.',REPEAT('9',30)),CONCAT('-',REPEAT('9',65)),CONCAT('-0.',REPEAT('0',29),'1'),0,-99999.9999,0),
             (3,0,0,0,NULL,NULL,NULL);
            """
            ),
            from_file=True,
        )
        fixture.start()
        query = f"SELECT * FROM {fixture.logical} ORDER BY id"
        fixture.compare(
            query,
            "DECIMAL snapshot/auto-CREATE preserves 65 digits, 30 fractional digits, signs, zero, NULL and UNSIGNED",
        )
        fixture.up(
            dedent(
                f"""\
            SET tidb_enable_1pc=OFF;
            SET tidb_enable_async_commit=OFF;
            BEGIN;
            UPDATE {fixture.logical} SET a=-0.000000000000000000000000000001,whole=CONCAT('-',REPEAT('9',65)),fraction=-0.000000000000000000000000000001,u=0.000000000000000000000000000001,small=-12345.6789 WHERE id=1;
            UPDATE {fixture.logical} SET a=NULL,whole=NULL,fraction=NULL,u=NULL,small=NULL WHERE id=2;
            DELETE FROM {fixture.logical} WHERE id=3;
            INSERT INTO {fixture.logical}(id,a,whole,fraction,u,small) VALUES(4,12345678901234567890123456789012345.123456789012345678901234567890,12345678901234567890123456789012345678901234567890123456789012345,0.123456789012345678901234567890,99999999999999999999999999999999999.999999999999999999999999999999,0.0001);
            COMMIT;
            UPDATE {fixture.logical} SET id=5 WHERE id=4;
            BEGIN;
            INSERT INTO {fixture.logical}(id,a) VALUES(6,1.234567890123456789012345678901);
            ROLLBACK;
            """
            ),
            from_file=True,
        )
        fixture.compare(query, "DECIMAL 2PC updates/inserts/deletes/PK change/rollback remain exact")
        fixture.up(
            dedent(
                f"""\
            ALTER TABLE {fixture.logical} ADD COLUMN added DECIMAL(65,30) NOT NULL DEFAULT -12345678901234567890123456789012345.123456789012345678901234567890;
            ALTER TABLE {fixture.logical} ALTER COLUMN added SET DEFAULT 98765432109876543210987654321098765.987654321098765432109876543210;
            INSERT INTO {fixture.logical}(id) VALUES(7);
            """
            ),
            from_file=True,
        )
        fixture.compare(query, "DECIMAL ADD COLUMN and changed defaults preserve old and new values")
        fixture.stop()
        fixture.up(
            dedent(
                f"""\
            UPDATE {fixture.logical} SET small=98765.4321 WHERE id=5;
            ALTER TABLE {fixture.logical} MODIFY COLUMN small DECIMAL(14,6) DEFAULT 12345.670001;
            ALTER TABLE {fixture.logical} MODIFY COLUMN a DECIMAL(65,29);
            INSERT INTO {fixture.logical}(id,a) VALUES(8,123456789012345678901234567890123456.12345678901234567890123456789);
            UPDATE {fixture.logical} SET whole=-98765432109876543210987654321098765432109876543210987654321098765 WHERE id=1;
            """
            ),
            from_file=True,
        )
        fixture.start()
        fixture.compare(query, "DECIMAL restart replays offline precision/scale changes and exact DML")
        fixture.stop()
        # An empty target with a narrower precision, different scale or signedness must
        # fail before the snapshot writes even one row or acknowledges the baseline.
        fixture.logical = f"{fixture.logical}_shape"
        fixture.up(
            f"CREATE TABLE {fixture.logical}(id BIGINT PRIMARY KEY CLUSTERED,a DECIMAL(30,10)); INSERT INTO {fixture.logical} VALUES(1,12345678901234567890.1234567890)"
        )
        saved_ts = ""
        for spec in (
            "DECIMAL(20,10)",
            "DECIMAL(30,9)",
            "DECIMAL(30,10) UNSIGNED",
        ):
            fixture.down(
                f"DROP TABLE IF EXISTS {fixture.logical}; CREATE TABLE {fixture.logical}(id BIGINT PRIMARY KEY,a {spec})"
            )
            fixture.start()
            fixture.expect_failure("mismatched decimal target schema")
            fixture.log_contains(
                "snapshot target schema: (decimal precision/scale|signedness) mismatch for a"
            )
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
        print(
            f"PASS: {fixture.label} rejects DECIMAL precision/scale/signedness mismatch without writing data or advancing checkpoint",
            flush=True,
        )
        fixture.down(f"ALTER TABLE {fixture.logical} MODIFY a DECIMAL(30,10)")
        fixture.log = fixture.work / "shape-restored.log"
        fixture.start()
        query = f"SELECT * FROM {fixture.logical} ORDER BY id"
        fixture.compare(query, "DECIMAL snapshot recovers from the same TSO after fixing target schema")
        print(f"All {fixture.label} decimal checks passed. Logs: {fixture.work}", flush=True)


if __name__ == "__main__":
    main()
