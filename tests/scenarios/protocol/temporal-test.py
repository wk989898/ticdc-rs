"""Local CDC integration test for temporal."""

import re
from textwrap import dedent

from stream_fixture import StreamFixture


def main():
    with StreamFixture(
        "temporal", "test.temporal_items", 1, mysql_flag="TEMPORAL_MYSQL", utf8=False
    ) as fixture:
        if fixture.mysql:
            fixture.logical = "test.mysql_temporal"
        fixture.up(
            dedent(
                f"""\
            SET time_zone='+08:00';
            SET sql_mode='STRICT_ALL_TABLES,ALLOW_INVALID_DATES';
            CREATE TABLE {fixture.logical}(id BIGINT PRIMARY KEY CLUSTERED,d DATE,dt DATETIME(6),ts TIMESTAMP(6) NULL DEFAULT '2001-02-03 04:05:06.123456',duration TIME(6),t0 TIME,dt3 DATETIME(3),created TIMESTAMP(6) NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),KEY ix_dt(dt));
            INSERT INTO {fixture.logical} VALUES
             (1,'1000-01-01','1000-01-01 00:00:00.000001','2024-03-01 00:30:00.123456','-838:59:59.000000','-838:59:59','2024-02-29 23:59:59.123','2024-03-01 00:30:00.123456'),
             (2,'9999-12-31','9999-12-31 23:59:59.999999','2038-01-19 11:14:07.999999','838:59:59.000000','838:59:59','9999-12-31 23:59:59.999','2038-01-19 11:14:07.999999'),
             (3,'0000-00-00','0000-00-00 00:00:00','0000-00-00 00:00:00','-00:00:00.000001','00:00:00','0000-00-00 00:00:00','0000-00-00 00:00:00'),
             (4,NULL,NULL,NULL,NULL,NULL,NULL,NULL),
             (5,'2024-00-00','2024-02-31 00:00:00.654321','1970-01-01 08:00:01.000001','00:00:00.000001','00:00:01','2024-00-00 00:00:00.123','1970-01-01 08:00:01.000001');
            """
            ),
            from_file=True,
        )
        fixture.start()
        query = f"SELECT * FROM {fixture.logical} ORDER BY id"
        fixture.compare(
            query,
            "DATE/DATETIME/TIMESTAMP/TIME snapshot preserves microseconds, UTC, zero/invalid dates, NULL and signed TIME extremes",
        )
        fixture.up(
            dedent(
                f"""\
            SET time_zone='+05:45';
            SET sql_mode='STRICT_ALL_TABLES,ALLOW_INVALID_DATES';
            SET tidb_enable_1pc=OFF;
            SET tidb_enable_async_commit=OFF;
            BEGIN;
            UPDATE {fixture.logical} SET d='2024-02-29',dt='2024-02-29 23:59:59.987654',ts='2024-03-01 01:02:03.456789',duration='-00:00:00.000001' WHERE id=1;
            UPDATE {fixture.logical} SET d=NULL,dt=NULL,ts=NULL,duration=NULL WHERE id=2;
            DELETE FROM {fixture.logical} WHERE id=4;
            INSERT INTO {fixture.logical}(id,d,dt,ts,duration) VALUES(6,'0000-00-00','0000-00-00 00:00:00','0000-00-00 00:00:00','-00:00:00.000001');
            COMMIT;
            UPDATE {fixture.logical} SET id=10 WHERE id=6;
            BEGIN;
            INSERT INTO {fixture.logical}(id) VALUES(11);
            ROLLBACK;
            """
            ),
            from_file=True,
        )
        fixture.compare(
            query,
            "temporal 2PC updates/deletes/PK change/rollback and automatic source timestamps remain exact",
        )
        fixture.up(
            dedent(
                f"""\
            SET time_zone='+05:45';
            ALTER TABLE {fixture.logical} ADD COLUMN added_ts TIMESTAMP(6) NOT NULL DEFAULT '2010-01-02 03:04:05.654321' AFTER ts, ADD COLUMN added_dt DATETIME(6) NOT NULL DEFAULT '2012-03-04 05:06:07.123456';
            ALTER TABLE {fixture.logical} ADD INDEX ix_added(added_ts);
            ALTER TABLE {fixture.logical} ALTER COLUMN added_ts SET DEFAULT '2011-02-03 04:05:06.123456';
            ALTER TABLE {fixture.logical} RENAME INDEX ix_dt TO ix_datetime;
            INSERT INTO {fixture.logical}(id) VALUES(7);
            """
            ),
            from_file=True,
        )
        fixture.compare(
            query,
            "non-UTC temporal ADD/default DDL preserves UTC defaults, column positions, indexes and ON UPDATE",
        )
        fixture.stop()
        fixture.up(
            dedent(
                f"""\
            SET time_zone='-07:00';
            UPDATE {fixture.logical} SET ts='2025-01-01 23:59:59.654321' WHERE id=1;
            ALTER TABLE {fixture.logical} CHANGE COLUMN duration span TIME(3) AFTER d;
            ALTER TABLE {fixture.logical} MODIFY COLUMN dt3 DATETIME(6);
            INSERT INTO {fixture.logical}(id,span,ts) VALUES(8,'-12:34:56.789','2025-02-03 04:05:06.123456');
            """
            ),
            from_file=True,
        )
        fixture.start()
        fixture.compare(
            query,
            "temporal restart replays offline precision changes, column rename/reorder and writes in a different timezone",
        )
        fixture.stop()
        fixture.logical = f"{fixture.logical}_shape"
        fixture.up(
            f"CREATE TABLE {fixture.logical}(id BIGINT PRIMARY KEY CLUSTERED,a TIMESTAMP(6) NULL); SET time_zone='+08:00'; INSERT INTO {fixture.logical} VALUES(1,'2024-03-01 00:30:00.123456')"
        )
        fixture.down(f"CREATE TABLE {fixture.logical}(id BIGINT PRIMARY KEY,a TIMESTAMP(3) NULL)")
        fixture.log = fixture.work / "shape.log"
        fixture.start()
        fixture.expect_failure("mismatched temporal target schema")
        fixture.log_contains(re.escape("snapshot target schema: temporal precision mismatch for a"))
        assert fixture.down(f"SELECT COUNT(*) FROM {fixture.logical}") == "0"
        assert (
            fixture.down(
                f"SELECT done=0 AND last_key IS NULL AND rows_copied=0 FROM tidb_cdc.snapshots {fixture.where_feed()}"
            )
            == "1"
        )
        saved_ts = fixture.down(f"SELECT ts FROM tidb_cdc.snapshots {fixture.where_feed()}")
        fixture.down(f"ALTER TABLE {fixture.logical} MODIFY a TIMESTAMP(6) NULL")
        fixture.start()
        query = f"SELECT * FROM {fixture.logical} ORDER BY id"
        fixture.compare(
            query,
            "temporal precision mismatch stops before writes; fixing the target resumes the original snapshot",
        )
        assert fixture.down(f"SELECT ts FROM tidb_cdc.snapshots {fixture.where_feed()}") == saved_ts
        print(f"All {fixture.label} temporal checks passed. Logs: {fixture.work}", flush=True)


if __name__ == "__main__":
    main()
