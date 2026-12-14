use super::*;
use serde_json::json;

fn base(fixture: &Value) -> Value {
    let mut schema = fixture["tables"][0].clone();
    let mut text = schema["cols"][0].clone();
    text["id"] = json!(2);
    text["offset"] = json!(1);
    text["name"] = json!({"O":"txt","L":"txt"});
    text["type"]["Tp"] = json!(15);
    text["type"]["Flag"] = json!(0);
    text["type"]["Flen"] = json!(20);
    text["type"]["Charset"] = json!("utf8mb4");
    text["type"]["Collate"] = json!("utf8mb4_bin");
    schema["cols"].as_array_mut().unwrap().push(text);
    schema["max_col_id"] = json!(2);
    schema
}

#[tokio::test]
#[ignore = "requires disposable real SNAPSHOT_VALIDATION_TEST_TARGET"]
async fn fresh_snapshot_preserves_schema_checks_and_reports_validation_budget() -> Result<()> {
    let target = std::env::var("SNAPSHOT_VALIDATION_TEST_TARGET")?;
    let mut down = crate::sql_sink::connect(&target).await?;
    crate::configure_session(&mut down).await?;
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut down)
        .await?;
    let tidb = version.contains("TiDB");
    let db = format!("snapshot_é_{}", uuid::Uuid::new_v4().simple());
    down.execute(format!("CREATE DATABASE {}", quote(&db)).as_str())
        .await?;
    down.execute(format!("CREATE TABLE {}.parent(id INT PRIMARY KEY)", quote(&db)).as_str())
        .await?;
    down.execute(format!("INSERT INTO {}.parent VALUES(7)", quote(&db)).as_str())
        .await?;
    let fixture: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/preflight-catalog.json"))?;
    let mut weak = base(&fixture);
    weak["pk_is_handle"] = json!(false);
    weak["cols"][0]["type"]["Flag"] = json!(0);
    let mut indexed = base(&fixture);
    indexed["index_info"] = json!([{"id":1,"idx_name":{"O":"idx_txt","L":"idx_txt"},"idx_cols":[{"name":{"O":"txt","L":"txt"},"offset":1,"length":-1},{"name":{"O":"id","L":"id"},"offset":0,"length":-1}],"state":5,"tp":1,"is_unique":false,"is_primary":false,"is_invisible":false}]);
    indexed["max_idx_id"] = json!(1);
    let mut invisible = indexed.clone();
    invisible["index_info"][0]["is_invisible"] = json!(true);
    let mut foreign = base(&fixture);
    foreign["fk_info"] = json!([{"id":1,"state":5,"fk_name":{"O":"fk_parent","L":"fk_parent"},"cols":[{"O":"id","L":"id"}],"ref_cols":[{"O":"id","L":"id"}],"ref_schema":{"O":db,"L":db},"ref_table":{"O":"parent","L":"parent"},"on_delete":2,"on_update":1}]);
    let mut ttl = base(&fixture);
    ttl["cols"][1]["name"] = json!({"O":"created","L":"created"});
    ttl["cols"][1]["type"]["Tp"] = json!(12);
    ttl["cols"][1]["type"]["Flen"] = json!(19);
    ttl["cols"][1]["type"]["Decimal"] = json!(0);
    ttl["cols"][1]["type"]["Charset"] = json!("binary");
    ttl["cols"][1]["type"]["Collate"] = json!("binary");
    // TiDB 6.5 has TTL expressions and enable flags, but predates the job
    // interval option. Keep all five shapes and all drift checks on that target.
    let ttl_job_interval = if version.contains("TiDB-v6.5.") {
        ""
    } else {
        "1h"
    };
    ttl["ttl_info"] = json!({"column":{"O":"created","L":"created"},"interval_expr":"1","interval_time_unit":5,"enable":true,"job_interval":ttl_job_interval});
    let part = fixture["tables"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["name"]["O"] == "part")
        .unwrap()
        .clone();
    let mut tables = Vec::new();
    for (name, schema, force, values) in [
        ("weak", weak.clone(), true, "7,'row'"),
        ("indexed", indexed, false, "7,'row'"),
        ("foreign_child", foreign, false, "7,'row'"),
        ("ttl", ttl, false, "7,'2026-01-01 12:00:00'"),
        ("partitioned", part, false, "7"),
    ] {
        let table = Table::from_value_mode(&schema, &db, name, force)?;
        down.execute(table.create_sql(0)?.as_str()).await?;
        down.execute(format!("INSERT INTO {} VALUES({values})", table.target_qualified()).as_str())
            .await?;
        validate(&mut down, &table)
            .await
            .with_context(|| format!("valid {name} schema rejected"))?;
        tables.push((name.to_owned(), table));
    }
    let weak_table = &tables[0].1;
    let mut drift = weak.clone();
    drift["cols"][1]["type"]["Collate"] = json!("utf8mb4_general_ci");
    let different_collation = Table::from_value_mode(&drift, &db, "weak", true)?;
    ensure!(
        validate(&mut down, &different_collation)
            .await
            .unwrap_err()
            .to_string()
            .contains("collation mismatch"),
        "keyless collation drift admitted"
    );
    drift = weak;
    drift["cols"][0]["type"]["Flag"] = json!(32);
    let different_signedness = Table::from_value_mode(&drift, &db, "weak", true)?;
    ensure!(
        validate(&mut down, &different_signedness)
            .await
            .unwrap_err()
            .to_string()
            .contains("signedness mismatch"),
        "signedness drift admitted"
    );
    let indexed_table = &tables[1].1;
    let visibility_sql = |keyword| {
        format!(
            "ALTER TABLE {} ALTER INDEX idx_txt {keyword}",
            indexed_table.target_qualified()
        )
    };
    down.execute(visibility_sql("INVISIBLE").as_str()).await?;
    let (read_version, drift) =
        validate_indexes_with_version(&mut down, indexed_table, &Default::default()).await;
    ensure!(
        drift
            .unwrap_err()
            .to_string()
            .contains("index visibility mismatch")
            && read_version.as_deref() == Some(version.as_str()),
        "visibility drift or its connection version was lost"
    );
    let invisible_table = Table::from_value(&invisible, &db, "indexed")?;
    validate(&mut down, &invisible_table).await?;
    validate_indexes(
        &mut down,
        indexed_table,
        &std::collections::HashSet::from(["idx_txt".into()]),
    )
    .await?;
    down.execute(visibility_sql("VISIBLE").as_str()).await?;
    validate(&mut down, indexed_table).await?;
    let bundle_jobs = version.contains("TiDB-v8.5.8");
    let (observation, validation) =
        validate_indexes_with_jobs(&mut down, indexed_table, &Default::default(), bundle_jobs)
            .await;
    validation?;
    ensure!(
        observation.version.as_deref() == Some(version.as_str())
            && observation.active_jobs == bundle_jobs.then(Vec::new),
        "snapshot reported unexpected background index jobs"
    );
    crate::worker::metadata(&mut down).await?;
    crate::ddl_job::validate(&mut down, &db, indexed_table).await?;
    down.execute(
        format!(
            "ALTER TABLE {} ADD COLUMN extra INT",
            indexed_table.target_qualified()
        )
        .as_str(),
    )
    .await?;
    ensure!(
        validate(&mut down, indexed_table)
            .await
            .unwrap_err()
            .to_string()
            .contains("column count mismatch"),
        "extra column admitted"
    );
    down.execute(
        format!(
            "ALTER TABLE {} DROP COLUMN extra",
            indexed_table.target_qualified()
        )
        .as_str(),
    )
    .await?;
    let foreign_table = &tables[2].1;
    down.execute(
        format!(
            "ALTER TABLE {} DROP FOREIGN KEY fk_parent",
            foreign_table.target_qualified()
        )
        .as_str(),
    )
    .await?;
    ensure!(
        validate(&mut down, foreign_table)
            .await
            .unwrap_err()
            .to_string()
            .contains("foreign-key definition mismatch"),
        "missing foreign key admitted"
    );
    // Restore the complete expected table, including supporting indexes,
    // after the negative FK mutation rather than assume ALTER ADD is identical.
    down.execute(format!("DROP TABLE {}", foreign_table.target_qualified()).as_str())
        .await?;
    down.execute(foreign_table.create_sql(0)?.as_str()).await?;
    down.execute(
        format!(
            "INSERT INTO {} VALUES(7,'row')",
            foreign_table.target_qualified()
        )
        .as_str(),
    )
    .await?;
    if tidb {
        let ttl_table = &tables[3].1;
        down.execute(
            format!(
                "ALTER TABLE {} /*T![ttl] REMOVE TTL */",
                ttl_table.target_qualified()
            )
            .as_str(),
        )
        .await?;
        ensure!(
            validate(&mut down, ttl_table)
                .await
                .unwrap_err()
                .to_string()
                .contains("TTL definition mismatch"),
            "missing TTL admitted"
        );
        let source: Value = serde_json::from_str(&ttl_table.fingerprint)?;
        down.execute(
            format!(
                "ALTER TABLE {} {}",
                ttl_table.target_qualified(),
                crate::ttl::options(&source, 0)?
            )
            .as_str(),
        )
        .await?;
    }
    // The same physical SQL connection must observe a missing and recreated
    // table, including invalidated SHOW plans, rather than retain old facts.
    down.execute(format!("DROP TABLE {}", indexed_table.target_qualified()).as_str())
        .await?;
    ensure!(
        validate(&mut down, indexed_table).await.is_err(),
        "dropped target admitted"
    );
    down.execute(indexed_table.create_sql(0)?.as_str()).await?;
    down.execute(
        format!(
            "INSERT INTO {} VALUES(7,'row')",
            indexed_table.target_qualified()
        )
        .as_str(),
    )
    .await?;
    for (name, table) in &tables {
        validate(&mut down, table)
            .await
            .with_context(|| format!("restored {name} schema rejected"))?;
        let ids: Vec<i64> = sqlx::query_scalar(&format!(
            "SELECT id FROM {} ORDER BY id",
            table.target_qualified()
        ))
        .fetch_all(&mut down)
        .await?;
        ensure!(ids == vec![7], "schema checks changed actual rows");
    }
    let mut samples = Vec::new();
    for sample in 0..6 {
        let started = std::time::Instant::now();
        for _ in 0..25 {
            validate(&mut down, weak_table).await?;
        }
        if sample != 0 {
            samples.push(started.elapsed().as_secs_f64());
        }
    }
    down.execute(format!("DROP DATABASE {}", quote(&db)).as_str())
        .await?;
    down.close().await?;
    println!(
        "TARGET_VALIDATION_BUDGET {}",
        json!({"completed":true,"backend_version":version,"valid_shapes":5,
        "keyless_collation_drift_rejected":true,"signedness_drift_rejected":true,"extra_column_rejected":true,
        "missing_foreign_key_rejected":true,"ttl_drift_checked":tidb,"ttl_job_interval":ttl_job_interval,"drop_recreate_checked":true,
        "rows_preserved":true,"bundled_index_jobs_checked":bundle_jobs,"ddl_job_validation_checked":true,
        "samples":5,"validations_per_sample":25,"sample_seconds":samples,
        "scope":"Actual ddl::validate on real SQL with fresh metadata, Unicode database, FK/partition/index/TTL and negative schema checks; fixed weak-table validation timing only."})
    );
    Ok(())
}
