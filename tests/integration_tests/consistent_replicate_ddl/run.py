import random
import time

from harness import Case


def main():
    with Case(__file__) as case:
        case.reset_workdir()
        case.work.mkdir(parents=True, exist_ok=True)

        def stop():
            # to distinguish whether the test failed in the DML synchronization phase or the DDL synchronization phase
            print(
                case.call(
                    "mysql",
                    f"-h{case.env['DOWN_TIDB_HOST']}",
                    f"-P{case.env['DOWN_TIDB_PORT']}",
                    "-uroot",
                    "-e",
                    "SELECT count(*) FROM consistent_replicate_ddl.usertable;",
                    capture=True, check=False,
                ),
                flush=True,
            )
            case.call("stop_test", case.work)

        def run():
            # we only support eventually consistent replication with MySQL sink
            if case.sink != "mysql":
                case.skip("unsupported configuration")
            case.call("start_tidb_cluster", "--workdir", case.work)
            case.sql("set @@global.tidb_enable_exchange_partition=on", "DOWN")
            case.server("--logsuffix", "consistent_replicate_ddl.server1")
            sink_uri = "mysql://normal:123456@127.0.0.1:3306/"
            changefeed_id = case.pipeline(
                [
                    (
                        (
                            "cdc_cli_changefeed",
                            "create",
                            f"--sink-uri={sink_uri}",
                            f"--config={str(case.directory) + '/conf/changefeed.toml'}",
                        ),
                        {},
                    ),
                    (("grep", "^ID:"), {}),
                    (("head", "-n1"), {}),
                    (("awk", "{print $2}"), {}),
                ],
                capture=True,
            )
            case.sql("CREATE DATABASE consistent_replicate_ddl CHARACTER SET utf8 COLLATE utf8_unicode_ci")
            case.call(
                "python3",
                "-B",
                f"{case.directory}/../_utils/workloads/ycsb.py",
                "load",
                "-P",
                f"{case.directory}/conf/workload",
                "-p",
                f"mysql.host={case.env['UP_TIDB_HOST']}",
                "-p",
                f"mysql.port={case.env['UP_TIDB_PORT']}",
                "-p",
                "mysql.user=root",
                "-p",
                "mysql.db=consistent_replicate_ddl",
            )
            case.sql("CREATE TABLE consistent_replicate_ddl.usertable1 like consistent_replicate_ddl.usertable")
            case.sql("CREATE TABLE consistent_replicate_ddl.usertable2 like consistent_replicate_ddl.usertable")
            case.sql("CREATE TABLE consistent_replicate_ddl.usertable3 like consistent_replicate_ddl.usertable")
            case.sql("CREATE TABLE consistent_replicate_ddl.usertable_bak like consistent_replicate_ddl.usertable")
            case.sql("CREATE DATABASE consistent_replicate_ddl_like_src")
            case.sql("CREATE TABLE consistent_replicate_ddl_like_src.src (id INT PRIMARY KEY, value VARCHAR(32))")
            case.sql(
                "USE consistent_replicate_ddl_like_src; CREATE TABLE consistent_replicate_ddl.table_cross_db_like_dst LIKE src"
            )
            case.sql(
                "CREATE TABLE consistent_replicate_ddl_like_src.src_partition (id INT PRIMARY KEY, value VARCHAR(32)) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (MAXVALUE))"
            )
            case.sql(
                "USE consistent_replicate_ddl_like_src; CREATE TABLE consistent_replicate_ddl.table_cross_db_partition_like_dst LIKE src_partition"
            )
            case.sql(
                "INSERT INTO consistent_replicate_ddl.table_cross_db_partition_like_dst VALUES (1, 'before truncate'), (11, 'p1')"
            )
            case.sql("ALTER TABLE consistent_replicate_ddl.table_cross_db_partition_like_dst TRUNCATE PARTITION p0")
            case.sql(
                "INSERT INTO consistent_replicate_ddl.table_cross_db_partition_like_dst VALUES (2, 'after truncate')"
            )
            for i in range(1, 101):
                case.sql(
                    f"CREATE TABLE IF NOT EXISTS consistent_replicate_ddl.table_{i} (id INT AUTO_INCREMENT PRIMARY KEY, data VARCHAR(255));"
                )
            case.downstream_table("consistent_replicate_ddl.usertable1")
            case.downstream_table("consistent_replicate_ddl.usertable2", "120")
            case.downstream_table("consistent_replicate_ddl.usertable3", "120")
            case.downstream_table("consistent_replicate_ddl.usertable_bak", "120")
            case.downstream_table("consistent_replicate_ddl.table_cross_db_like_dst", "120")
            case.downstream_table("consistent_replicate_ddl.table_cross_db_partition_like_dst", "120")
            for i in range(1, 101):
                case.downstream_table(f"consistent_replicate_ddl.table_{i}", "120")
            time.sleep(5)
            case.call("cleanup_process", case.binary)
            # Inject the failpoint to prevent sink execution, but the global resolved can be moved forward.
            # Then we can apply redo log to reach an eventual consistent state in downstream.
            case.env["TICDC_RS_FAILPOINTS"] = (
                'ticdc-rs/sql/MySQLSinkHangLongTime=return(true);ticdc-rs/sql/MySQLSinkExecDDLDelay=return("3600")'
            )
            case.server("--logsuffix", "consistent_replicate_ddl.server2")
            # case 1:
            # global ddl tests -> ActionRenameTable
            # table ddl tests -> ActionDropTable
            case.sql("DROP TABLE consistent_replicate_ddl.usertable1")
            case.sql("RENAME TABLE consistent_replicate_ddl.usertable_bak TO consistent_replicate_ddl.usertable1")
            case.sql(
                "INSERT INTO consistent_replicate_ddl.usertable1 SELECT * FROM consistent_replicate_ddl.usertable limit 10"
            )
            case.sql("RENAME TABLE consistent_replicate_ddl.usertable1 TO consistent_replicate_ddl.usertable1_1")
            case.sql(
                "INSERT IGNORE INTO consistent_replicate_ddl.usertable1_1 SELECT * FROM consistent_replicate_ddl.usertable"
            )
            # case 2:
            # global ddl tests -> ActionCreateSchema, ActionModifySchemaCharsetAndCollate
            # table ddl tests -> ActionMultiSchemaChange, ActionAddColumn, ActionDropColumn, ActionModifyTableCharsetAndCollate
            case.sql("CREATE DATABASE consistent_replicate_ddl1")
            case.sql("ALTER DATABASE consistent_replicate_ddl CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;")
            case.sql("ALTER TABLE consistent_replicate_ddl.usertable2 CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
            case.sql(
                "INSERT INTO consistent_replicate_ddl.usertable2 SELECT * FROM consistent_replicate_ddl.usertable limit 20"
            )
            case.sql("ALTER TABLE consistent_replicate_ddl.usertable2 DROP COLUMN FIELD0")
            case.sql("ALTER TABLE consistent_replicate_ddl.usertable2 ADD COLUMN dummy varchar(30)")
            # case 3:
            # global ddl tests -> ActionDropSchema, ActionRenameTables
            # table ddl tests -> ActionModifyColumn
            case.sql("DROP DATABASE consistent_replicate_ddl1")
            case.sql("ALTER TABLE consistent_replicate_ddl.usertable3 CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci")
            case.sql(
                "RENAME TABLE consistent_replicate_ddl.usertable2 to consistent_replicate_ddl.usertable2_1, consistent_replicate_ddl.usertable3 TO consistent_replicate_ddl.usertable3_1"
            )
            case.sql("ALTER TABLE consistent_replicate_ddl.usertable3_1 MODIFY COLUMN FIELD1 varchar(100)")
            case.sql(
                "INSERT INTO consistent_replicate_ddl.usertable3_1 SELECT * FROM consistent_replicate_ddl.usertable limit 31"
            )
            # case 4:
            # rename multiple tables
            for i in range(1, 101):
                case.sql(
                    f"INSERT INTO consistent_replicate_ddl.table_{i} (data) VALUES ('insert_{case.call('date', '+%s', capture=True)}_{random.randrange(32768)}')"
                )
                new_table_name = f"table_{int(i) + 500}"
                case.sql(
                    f"RENAME TABLE consistent_replicate_ddl.table_{i} TO consistent_replicate_ddl.{new_table_name};"
                )
            case.sql("CREATE table consistent_replicate_ddl.check1(id int primary key);")
            # to ensure row changed events have been replicated to ticdc-rs
            time.sleep(120)
            # For rename table, modify column ddl, drop column, drop index and drop table ddl, the struct of table is wrong when appling snapshot.
            # see https://github.com/pingcap/tidb/issues/63464.
            # So we can't check sync_diff with snapshot.
            storage_path = f"file://{case.work}/redo"
            tmp_download_path = f"{case.work}/cdc_data/redo/{changefeed_id}"
            current_tso = case.timestamp()
            case.retry(
                20, "check_redo_resolved_ts", changefeed_id, current_tso, storage_path, f"{tmp_download_path}/meta"
            )
            case.env["TICDC_RS_FAILPOINTS"] = ""
            case.call("cleanup_process", case.binary)
            rts = case.pipeline(
                [
                    (("cdc", "redo", "meta", f"--storage={storage_path}", f"--tmp-dir={tmp_download_path}"), {}),
                    (("grep", "-oE", "resolved-ts:[0-9]+"), {}),
                    (("awk", "-F:", "{print $2}"), {}),
                ],
                capture=True,
            )
            case.pipeline(
                [
                    (
                        ("sed", f"s/<placeholder>/{rts}/g", f"{case.directory}/conf/diff_config.toml"),
                        {"output": (f"{case.work}/diff_config.toml", "wb")},
                    )
                ]
            )
            case.call("cat", f"{case.work}/diff_config.toml")
            case.pipeline(
                [
                    (
                        (
                            "cdc",
                            "redo",
                            "apply",
                            "--log-level",
                            "debug",
                            f"--tmp-dir={str(tmp_download_path) + '/apply'}",
                            f"--storage={storage_path}",
                            "--sink-uri=mysql://normal:123456@127.0.0.1:3306/",
                        ),
                        {"output": (f"{case.work}/cdc_redo.log", "wb")},
                    )
                ]
            )
            case.compare(f"{case.work}/diff_config.toml", "200")

        case.cleanup = stop
        run()
        case.call("check_logs", case.work)
        case.success()


if __name__ == "__main__":
    main()
