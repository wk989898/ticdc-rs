use super::*;

#[derive(Default)]
struct LiveRuntime {
    stop: Option<tokio::sync::watch::Sender<bool>>,
    task: Option<tokio::task::JoinHandle<Result<()>>>,
}
impl LiveRuntime {
    async fn start(&mut self, config: &Config, spec: &Spec, feed: &str) -> Result<()> {
        ensure!(self.task.is_none(), "live runtime is already running");
        let runtime = Multi::open(config.clone(), spec.clone(), feed.into()).await?;
        let (stop, control) = Control::new(config.upstream.clone());
        self.stop = Some(stop);
        self.task = Some(tokio::spawn(runtime.run(control)));
        Ok(())
    }
    async fn stop(&mut self) -> Result<()> {
        if let Some(stop) = self.stop.as_ref() {
            let _ = stop.send(true);
        }
        if let Some(mut task) = self.task.take() {
            match tokio::time::timeout(Duration::from_secs(30), &mut task).await {
                Ok(result) => {
                    self.stop = None;
                    result??;
                }
                Err(error) => {
                    self.task = Some(task);
                    return Err(error.into());
                }
            }
        }
        Ok(())
    }
    async fn wait(&mut self, down: &mut MySqlConnection, query: &str, expected: i64) -> Result<()> {
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                if self.task.as_ref().is_some_and(|task| task.is_finished()) {
                    let result = self.task.take().context("missing runtime task")?.await?;
                    self.stop = None;
                    anyhow::bail!(
                        "live catalog stopped before its assertion: {result:?}; query={query}"
                    );
                }
                match sqlx::query_scalar::<_, i64>(query)
                    .fetch_one(&mut *down)
                    .await
                {
                    Ok(actual) if actual == expected => return Ok(()),
                    Ok(_) => (),
                    Err(error)
                        if error
                            .as_database_error()
                            .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                            .is_some_and(|e| matches!(e.number(), 1049 | 1146)) => {}
                    Err(error) => return Err(error.into()),
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .with_context(|| format!("live catalog assertion timed out: {query}"))?
    }
}

async fn live_source_id(up: &mut MySqlConnection, db: &str, name: &str) -> Result<i64> {
    Ok(sqlx::query_scalar("SELECT CAST(TIDB_TABLE_ID AS SIGNED) FROM information_schema.tables WHERE table_schema=? AND table_name=?")
        .bind(db).bind(name).fetch_one(up).await?)
}
async fn live_tso(pd: &mut Pd) -> Result<u64> {
    let (physical, logical) = pd.tso().await?;
    Ok(((physical as u64) << 18) | (logical as u64))
}
async fn live_frontier(
    runtime: &mut LiveRuntime,
    down: &mut MySqlConnection,
    feed: &str,
    ts: u64,
) -> Result<()> {
    runtime
        .wait(
            down,
            &format!(
                "SELECT CAST(ts>={ts} AS SIGNED) FROM tidb_cdc.checkpoints WHERE feed={}",
                crate::codec::sql_string(feed, 0)
            ),
            1,
        )
        .await
}

#[tokio::test]
#[ignore = "requires TABLE_ROUTE_TEST_SOURCE/PD/STATUS/TARGET and retained TABLE_ROUTE_TEST_DIRECTORY"]
async fn real_routed_source_snapshot_restart_ddl_and_index_keep_source_identity() -> Result<()> {
    use std::{fs, path::PathBuf};
    let source_uri = std::env::var("TABLE_ROUTE_TEST_SOURCE")?;
    let target_uri = std::env::var("TABLE_ROUTE_TEST_TARGET")?;
    let pd_uri = std::env::var("TABLE_ROUTE_TEST_PD")?;
    let status_uri = std::env::var("TABLE_ROUTE_TEST_STATUS")?;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = format!("live_src_{suffix}");
    let extra = format!("live_extra_{suffix}");
    let target = format!("{source}_dst");
    let extra_target = format!("{extra}_dst");
    let directory =
        PathBuf::from(std::env::var("TABLE_ROUTE_TEST_DIRECTORY")?).join(format!("live-{suffix}"));
    fs::create_dir_all(&directory)?;
    let _ = crate::logging::init(Some(&directory.join("runtime.log")), log::LevelFilter::Info);
    let mut up = crate::sql_sink::connect(&source_uri).await?;
    let mut down = crate::sql_sink::connect(&target_uri).await?;
    let mut pd = Pd::connect(&pd_uri).await?;
    let feed = format!("{}:managed:live-routing-{suffix}", pd.cluster_id);
    let mut config = Config::from_env()?;
    config.upstream = source_uri.clone();
    config.downstream = target_uri.clone();
    config.pd = pd_uri;
    config.status = status_uri;
    config.table = "*.*".into();
    config.snapshot = true;
    config.start_ts = None;
    config.target_ts = 0;
    config.checkpoint_override = false;
    config.mq = None;
    config.authority = None;
    config.gc_revision = None;
    config.span_sinks = false;
    config.region_split = None;
    config.redo_table_scheduling = false;
    config.sorter_dir = Some(directory.join("sorter"));
    config.table_route = crate::table_route::Spec::from_replica(
        &json!({"sink":{"dispatchers":[{"matcher":[format!("{source}.*"),format!("{extra}.*")],"target-schema":"{schema}_dst","target-table":"{table}_dst"}]}}),
    )?;
    config.validate()?;
    let spec = Spec {
        rules: vec![format!("{source}.*"), format!("{extra}.*")],
        case_sensitive: true,
    };
    fs::write(
        directory.join("ownership.json"),
        serde_json::to_vec_pretty(
            &json!({"feed":feed,"source":[source,extra],"target":[target,extra_target],"rules":config.table_route}),
        )?,
    )?;
    let mut runtime = LiveRuntime::default();
    let result:Result<Value>=async {
        for db in [&source,&extra] {
            up.execute(format!("CREATE DATABASE {} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",quote(db)).as_str()).await?;
        }
        up.execute(format!("CREATE TABLE {}.base(id BIGINT PRIMARY KEY,u BIGINT,v BIGINT)",quote(&source)).as_str()).await?;
        up.execute(format!("CREATE TABLE {}.other(id BIGINT PRIMARY KEY,v BIGINT)",quote(&extra)).as_str()).await?;
        up.execute(format!("INSERT INTO {}.base VALUES(1,10,100)",quote(&source)).as_str()).await?;
        up.execute(format!("INSERT INTO {}.other VALUES(1,1000)",quote(&extra)).as_str()).await?;
        up.execute(format!("CREATE VIEW {}.v AS SELECT a.id,a.u,a.v,b.v AS other_v FROM {}.base a JOIN {}.other b ON a.id=b.id",quote(&source),quote(&source),quote(&extra)).as_str()).await?;
        let original_id=live_source_id(&mut up,&source,"base").await?;
        let other_id=live_source_id(&mut up,&extra,"other").await?;
        runtime.start(&config,&spec,&feed).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.v_dst WHERE id=1 AND u=10 AND v=100 AND other_v=1000",quote(&target)),1).await?;
        let baseline_tso=live_tso(&mut pd).await?;
        live_frontier(&mut runtime,&mut down,&feed,baseline_tso).await?;
        runtime.stop().await?;
        let (initial_checkpoint,initial)=load(&mut down,&feed).await?;
        ensure!(initial.table_route==config.table_route,"initial runtime did not persist its immutable route rules");
        let base=initial.tables()?.into_iter().find(|t|t.db==source&&t.name=="base").context("initial source table missing")?;
        ensure!(base.id==original_id&&base.target_db()==target&&base.target_name()=="base_dst","snapshot changed source identity or lost target projection");
        // Source changes commit while delivery is stopped. Reopening must use
        // the old durable catalog until each corresponding DDL is delivered.
        up.execute(format!("DROP VIEW {}.v",quote(&source)).as_str()).await?;
        up.execute(format!("ALTER TABLE {}.base ADD COLUMN note INT DEFAULT 7",quote(&source)).as_str()).await?;
        up.execute(format!("RENAME TABLE {}.base TO {}.moved,{}.other TO {}.other_new",quote(&source),quote(&extra),quote(&extra),quote(&extra)).as_str()).await?;
        up.execute(format!("INSERT INTO {}.moved VALUES(2,20,200,8)",quote(&extra)).as_str()).await?;
        up.execute(format!("INSERT INTO {}.other_new VALUES(2,2000)",quote(&extra)).as_str()).await?;
        up.execute(format!("CREATE VIEW {}.mv AS SELECT a.id,a.u,a.v,a.note,b.v AS other_v FROM {}.moved a JOIN {}.other_new b ON a.id=b.id",quote(&extra),quote(&extra),quote(&extra)).as_str()).await?;
        runtime.start(&config,&spec,&feed).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.mv_dst WHERE (id=1 AND note=7 AND other_v=1000) OR (id=2 AND note=8 AND other_v=2000)",quote(&extra_target)),2).await?;
        let resumed_tso=live_tso(&mut pd).await?;
        live_frontier(&mut runtime,&mut down,&feed,resumed_tso).await?;
        let (resumed_checkpoint,resumed)=load(&mut down,&feed).await?;
        ensure!(resumed_checkpoint>=initial_checkpoint&&resumed.table_route==config.table_route,"restart lost catalog progress or route binding");
        let moved=resumed.tables()?.into_iter().find(|t|t.db==extra&&t.name=="moved").context("renamed source member missing")?;
        ensure!(moved.id==original_id&&moved.target_qualified()==format!("{}.{}",quote(&extra_target),quote("moved_dst")),"cross-schema rename changed source ID or routed twice");
        ensure!(live_source_id(&mut up,&extra,"moved").await?==original_id&&live_source_id(&mut up,&extra,"other_new").await?==other_id,"source grouped rename did not preserve IDs");
        up.execute(format!("TRUNCATE TABLE {}.moved",quote(&extra)).as_str()).await?;
        let truncated_id=live_source_id(&mut up,&extra,"moved").await?;
        ensure!(truncated_id!=original_id,"source TRUNCATE did not replace its physical ID");
        up.execute(format!("INSERT INTO {}.moved VALUES(9,90,900,9)",quote(&extra)).as_str()).await?;
        up.execute(format!("INSERT INTO {}.other_new VALUES(9,9000)",quote(&extra)).as_str()).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.mv_dst WHERE id=9 AND u=90 AND v=900 AND note=9 AND other_v=9000",quote(&extra_target)),1).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.moved_dst",quote(&extra_target)),1).await?;
        up.execute(format!("ALTER TABLE {}.moved ADD INDEX idx_u(u)",quote(&extra)).as_str()).await?;
        let indexed_tso=live_tso(&mut pd).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema={} AND table_name='moved_dst' AND index_name='idx_u'",crate::codec::sql_string(&extra_target,0)),1).await?;
        live_frontier(&mut runtime,&mut down,&feed,indexed_tso).await?;
        runtime.stop().await?;
        // Validate the complete saved source catalog and target schemas again
        // on a new runtime, after downstream index execution has completed.
        runtime.start(&config,&spec,&feed).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.mv_dst WHERE id=9 AND note=9",quote(&extra_target)),1).await?;
        let final_tso=live_tso(&mut pd).await?;
        live_frontier(&mut runtime,&mut down,&feed,final_tso).await?;
        runtime.stop().await?;
        let (final_checkpoint,final_catalog)=load(&mut down,&feed).await?;
        let moved=final_catalog.tables()?.into_iter().find(|t|t.db==extra&&t.name=="moved").context("final source member missing")?;
        ensure!(moved.id==truncated_id&&moved.physical==[truncated_id]&&moved.target_db()==extra_target&&moved.target_name()=="moved_dst","TRUNCATE source identity/target binding was not durably restored");
        // Paused configuration replacement is supported. Opening the desired
        // route consumes its metadata at the same checkpoint, without running
        // a snapshot or creating the replacement target. Restore the original
        // route before continuing delivery and the schema-drop checks below.
        let mut changed=config.clone();let replacement=format!("replacement_{suffix}");
        changed.table_route.rules[0].target_schema=replacement.clone();
        drop(Multi::open(changed.clone(),spec.clone(),feed.clone()).await?);
        let (routed_checkpoint,routed_catalog)=load(&mut down,&feed).await?;
        ensure!(routed_checkpoint==final_checkpoint&&routed_catalog.table_route==changed.table_route&&routed_catalog.filter==spec,"route replacement changed checkpoint/filter or lost desired rules");
        for member in &final_catalog.tables {
            if !member.table()?.present() {continue;}
            let updated=routed_catalog.tables.iter().find(|updated|updated.key==member.key).context("route replacement lost a retained source member")?;
            let before=member.table()?;let after=updated.table()?;
            ensure!(before.source_table()?.fingerprint==after.source_table()?.fingerprint&&before.physical==after.physical&&after.target_db()==replacement&&after.target_name()==before.target_name(),"route replacement changed source identity or did not reproject its target");
        }
        drop(Multi::open(config.clone(),spec.clone(),feed.clone()).await?);
        let (restored_checkpoint,restored_catalog)=load(&mut down,&feed).await?;
        ensure!(restored_checkpoint==final_checkpoint&&restored_catalog.table_route==config.table_route&&restored_catalog.views==final_catalog.views,"route restoration lost checkpoint, rules or source view metadata");
        for member in &final_catalog.tables {
            if !member.table()?.present() {continue;}
            let restored=restored_catalog.tables.iter().find(|restored|restored.key==member.key).context("route restoration lost a retained source member")?;
            ensure!(serde_json::to_value(restored)?==serde_json::to_value(member)?,"route restoration changed retained member metadata");
        }
        let created:i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name IN (?,?,?)").bind(&source).bind(&extra).bind(&replacement).fetch_one(&mut down).await?;
        ensure!(created==0,"metadata-only route replacement created a SQL namespace");
        let names:Vec<String>=sqlx::query_scalar("SELECT CAST(table_name AS CHAR) FROM tidb_cdc.table_members WHERE feed=?").bind(&feed).fetch_all(&mut down).await?;
        ensure!(!names.is_empty()&&names.iter().all(|n|n.starts_with(&format!("{target}."))||n.starts_with(&format!("{extra_target}."))||n.starts_with(&format!("{replacement}."))),"source or unapproved names leaked into target memberships");
        fs::write(directory.join("before-drop-catalog.json"),serde_json::to_vec_pretty(&final_catalog)?)?;
        // Whole-schema events must also route an empty source namespace and
        // then the schema containing every remaining selected table/view.
        runtime.start(&config,&spec,&feed).await?;
        up.execute(format!("DROP DATABASE {}",quote(&source)).as_str()).await?;
        up.execute(format!("DROP DATABASE {}",quote(&extra)).as_str()).await?;
        let dropped_tso=live_tso(&mut pd).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name IN ({},{})",crate::codec::sql_string(&target,0),crate::codec::sql_string(&extra_target,0)),0).await?;
        live_frontier(&mut runtime,&mut down,&feed,dropped_tso).await?;
        runtime.stop().await?;
        let (dropped_checkpoint,dropped_catalog)=load(&mut down,&feed).await?;
        ensure!(dropped_catalog.views.is_empty()&&dropped_catalog.tables()?.iter().all(|t|!t.present()),"source DROP DATABASE retained live catalog members");
        ensure!(dropped_checkpoint>=final_checkpoint,"source DROP DATABASE lost durable progress");
        fs::write(directory.join("final-catalog.json"),serde_json::to_vec_pretty(&dropped_catalog)?)?;
        Ok(json!({"feed":feed,"source":[source,extra],"target":[target,extra_target],"initial_source_id":original_id,"other_source_id":other_id,"truncated_source_id":truncated_id,"initial_checkpoint":initial_checkpoint,"resumed_checkpoint":resumed_checkpoint,"post_index_checkpoint":final_checkpoint,"final_checkpoint":dropped_checkpoint,"completed":true,"restarts":3,"index":"idx_u","databases_dropped":true,"route_metadata_roundtrip":true,"route_roundtrip_checkpoint":restored_checkpoint,"replacement_namespace_not_created":true,"native_guard_relaxed":false}))
    }.await;
    let stopped = runtime.stop().await;
    let released: Result<()> = if stopped.is_ok() {
        async {
            if let Ok((_, catalog)) = load(&mut down, &feed).await {
                for member in catalog.tables {
                    pd.release(&child(&feed, member.key)).await?;
                }
            }
            pd.release(&feed).await
        }
        .await
    } else {
        anyhow::bail!("runtime stop is unconfirmed; retain owned GC protection and evidence in {}: {stopped:?}; test={result:?}",directory.display())
    };
    let outcome = json!({"completed":result.is_ok()&&stopped.is_ok()&&released.is_ok(),"result":result.as_ref().ok(),"error":result.as_ref().err().map(|e|format!("{e:#}")),"runtime_stopped":stopped.is_ok(),"gc_released":released.is_ok()});
    fs::write(
        directory.join("verification.json"),
        serde_json::to_vec_pretty(&outcome)?,
    )?;
    println!("TABLE_ROUTE_RUNTIME_RECEIPT {outcome}");
    result?;
    stopped?;
    released?;
    Ok(())
}

fn table(db: &str, name: &str, id: i64) -> Table {
    let mut fixture: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/sql-batch-native.json")).unwrap();
    let schema = &mut fixture["tables"]["pk"];
    schema["id"] = json!(id);
    schema["charset"] = json!("utf8mb4");
    schema["collate"] = json!("utf8mb4_bin");
    for column in schema["cols"].as_array_mut().unwrap() {
        column["type"]["Charset"] = json!("binary");
        column["type"]["Collate"] = json!("binary");
    }
    Table::from_value(schema, db, name).unwrap()
}
fn info(table: &Table) -> Value {
    let mut value: Value = serde_json::from_str(&table.fingerprint).unwrap();
    value["name"] = json!({"O":table.name,"L":table.name.to_lowercase()});
    value
}
fn catalog() -> Catalog {
    Catalog { catalog_version: 1, filter: Spec { rules: vec!["*.*".into()], case_sensitive: true },
        table_route: crate::table_route::Spec::from_replica(&json!({"case_sensitive":true,"sink":{"dispatchers":[{"matcher":["*.*"],"target-schema":"dst","target-table":"{table}_r"}]}})).unwrap(),
        force_replicate: false, next_key: 1, tables: Vec::new(), views: Vec::new() }
}
fn create(table: &Table) -> Value {
    json!({"type":3,"table_id":table.id,"schema_name":table.db,"table_name":table.name,"query":format!("CREATE TABLE {} (id BIGINT PRIMARY KEY,u BIGINT,v BIGINT)",table.qualified),"binlog":{"TableInfo":info(table)}})
}

#[test]
fn full_catalog_admission_and_restore_keep_source_identity_and_reject_collisions() {
    let mut catalog = catalog();
    catalog.add(&table("a", "t", 41)).unwrap();
    catalog.route_tables().unwrap();
    let restored: Catalog =
        serde_json::from_value(serde_json::to_value(&catalog).unwrap()).unwrap();
    assert_eq!(restored.table_route, catalog.table_route);
    let restored = restored.tables().unwrap();
    assert_eq!(
        (&*restored[0].db, &*restored[0].name, restored[0].id),
        ("a", "t", 41)
    );
    assert_eq!(restored[0].target_qualified(), "`dst`.`t_r`");
    catalog.add(&table("b", "t", 42)).unwrap();
    let before = serde_json::to_value(&catalog).unwrap();
    let error = catalog.route_tables().unwrap_err();
    assert_eq!(
        error
            .downcast_ref::<crate::table_route::Error>()
            .unwrap()
            .native_code(),
        "CDC:ErrTableRouteConflict"
    );
    assert_eq!(
        serde_json::to_value(&catalog).unwrap(),
        before,
        "rejected initial admission changed the catalog"
    );
    let legacy = json!({"catalog_version":1,"filter":{"rules":["*.*"],"case_sensitive":true},"next_key":1,"tables":[]});
    let legacy: Catalog = serde_json::from_value(legacy).unwrap();
    assert_eq!(legacy.table_route, crate::table_route::Spec::default());
    assert!(serde_json::to_value(legacy)
        .unwrap()
        .get("table_route")
        .is_none());
}

#[test]
fn ordered_create_drop_and_multi_rename_validate_the_complete_post_ddl_catalog() {
    let mut before = catalog();
    before.add(&table("a", "t", 41)).unwrap();
    before.add(&table("b", "tmp", 42)).unwrap();
    before.add(&table("b", "other_tmp", 43)).unwrap();
    before.route_tables().unwrap();
    let filter = before.filter.compile().unwrap();
    let original = serde_json::to_value(&before).unwrap();
    let error = plan(
        &mut before.clone(),
        &filter,
        &create(&table("b", "t", 44)),
        100,
    )
    .err()
    .unwrap();
    assert_eq!(
        error
            .downcast_ref::<crate::table_route::Error>()
            .unwrap()
            .code,
        "ErrTableRouteConflict"
    );
    let rename = json!({"type":47,"table_id":42,"schema_name":"b","query":"RENAME TABLE b.tmp TO b.t,b.other_tmp TO b.other_new",
        "involving_schema_info":[{"database":"b","table":"tmp"},{"database":"b","table":"t"},{"database":"b","table":"other_tmp"},{"database":"b","table":"other_new"}],
        "binlog":{"MultipleTableInfos":[info(&table("b","t",42)),info(&table("b","other_new",43))]}});
    let error = plan(&mut before.clone(), &filter, &rename, 101)
        .err()
        .unwrap();
    assert_eq!(
        error
            .downcast_ref::<crate::table_route::Error>()
            .unwrap()
            .code,
        "ErrTableRouteConflict"
    );
    assert_eq!(serde_json::to_value(&before).unwrap(), original);
    let drop =
        json!({"type":4,"table_id":41,"schema_name":"a","table_name":"t","query":"DROP TABLE a.t"});
    let changes = plan(&mut before, &filter, &drop, 102).unwrap();
    assert_eq!(changes.len(), 1);
    assert!(!changes[0].ddl.table.present());
    before
        .tables
        .iter_mut()
        .find(|m| m.key == changes[0].key)
        .unwrap()
        .set(&changes[0].ddl.table)
        .unwrap();
    let changes = plan(&mut before, &filter, &create(&table("b", "t", 44)), 103).unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].ddl.table.target_qualified(), "`dst`.`t_r`");
    assert!(changes[0].ddl.query.starts_with("CREATE TABLE `dst`.`t_r`"));
}

#[test]
fn cyclic_renames_route_source_queries_once_and_preserve_physical_ids() {
    let mut catalog = catalog();
    catalog.table_route.rules[0].target_schema = "{schema}_dst".into();
    catalog.add(&table("a", "x", 41)).unwrap();
    catalog.add(&table("a", "y", 42)).unwrap();
    catalog.route_tables().unwrap();
    let job = json!({"type":47,"table_id":41,"schema_name":"a","query":"RENAME TABLE a.x TO a.tmp,a.y TO a.x,a.tmp TO a.y",
        "involving_schema_info":[{"database":"a","table":"x"},{"database":"a","table":"tmp"},{"database":"a","table":"y"},{"database":"a","table":"x"},{"database":"a","table":"tmp"},{"database":"a","table":"y"}],
        "binlog":{"MultipleTableInfos":[info(&table("a","tmp",41)),info(&table("a","x",42)),info(&table("a","y",41))]}});
    let filter = catalog.filter.compile().unwrap();
    let changes = plan(&mut catalog, &filter, &job, 100).unwrap();
    assert_eq!(changes.len(), 2);
    let mut identities = changes
        .iter()
        .map(|c| (c.ddl.table.id, c.ddl.table.name.clone()))
        .collect::<Vec<_>>();
    identities.sort();
    assert_eq!(identities, [(41, "y".into()), (42, "x".into())]);
    for change in &changes {
        assert_eq!(change.ddl.table.physical, [change.ddl.table.id]);
        assert_eq!(change.ddl.table.target_db(), "a_dst");
        assert!(!change.ddl.query.contains("_dst_dst"));
        assert!(change.ddl.query.starts_with("RENAME TABLE `a_dst`."));
        assert!(change.ddl.query.contains(" TO `a_dst`."));
    }
}

async fn execute_one(
    catalog: &mut Catalog,
    down: &mut MySqlConnection,
    job: &Value,
    ts: u64,
) -> Table {
    let filter = catalog.filter.compile().unwrap();
    let mut prepared = catalog.clone();
    let mut changes = plan(&mut prepared, &filter, job, ts).unwrap();
    assert_eq!(changes.len(), 1);
    let change = changes.remove(0);
    change
        .ddl
        .execute(down, "1:managed:routing-ddl-probe", false)
        .await
        .unwrap();
    prepared
        .tables
        .iter_mut()
        .find(|m| m.key == change.key)
        .unwrap()
        .set(&change.ddl.table)
        .unwrap();
    *catalog = serde_json::from_value(serde_json::to_value(prepared).unwrap()).unwrap();
    change.ddl.table
}

#[tokio::test]
#[ignore = "requires TABLE_ROUTE_TEST_TARGET real MySQL or TiDB"]
async fn real_routed_table_ddl_preserves_data_and_source_identity_across_restore() {
    let uri = std::env::var("TABLE_ROUTE_TEST_TARGET").unwrap();
    let mut down = crate::sql_sink::connect(&uri).await.unwrap();
    crate::configure_session(&mut down).await.unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = format!("ddl_src_{suffix}");
    let moved = format!("ddl_moved_{suffix}");
    let mut catalog = catalog();
    catalog.table_route.rules[0].target_schema = "{schema}_dst".into();
    let mut current = execute_one(
        &mut catalog,
        &mut down,
        &create(&table(&source, "t", 41)),
        100,
    )
    .await;
    assert_eq!(current.id, 41);
    sqlx::query(&format!("{} (1,10,100)", current.replace_prefix()))
        .execute(&mut down)
        .await
        .unwrap();
    let mut after = info(&current.source_table().unwrap());
    let mut column = after["cols"][2].clone();
    column["id"] = json!(4);
    column["name"] = json!({"O":"n","L":"n"});
    column["offset"] = json!(3);
    column["default"] = json!(99);
    column["origin_default"] = json!(99);
    after["cols"].as_array_mut().unwrap().push(column);
    let alter = json!({"type":5,"table_id":41,"schema_name":source,"table_name":"t","query":format!("ALTER TABLE {} ADD COLUMN n BIGINT DEFAULT 99",current.qualified),"binlog":{"TableInfo":after}});
    current = execute_one(&mut catalog, &mut down, &alter, 101).await;
    let values: (i64, i64) = sqlx::query_as(&format!(
        "SELECT u,n FROM {} WHERE id=1",
        current.target_qualified()
    ))
    .fetch_one(&mut down)
    .await
    .unwrap();
    assert_eq!(values, (10, 99));
    let mut after = info(&current.source_table().unwrap());
    after["id"] = json!(42);
    let truncate = json!({"type":11,"table_id":41,"schema_name":source,"table_name":"t","query":format!("TRUNCATE TABLE {}",current.qualified),"binlog":{"TableInfo":after}});
    current = execute_one(&mut catalog, &mut down, &truncate, 102).await;
    assert_eq!(current.physical, [42]);
    let count: i64 = sqlx::query_scalar(&format!(
        "SELECT COUNT(*) FROM {}",
        current.target_qualified()
    ))
    .fetch_one(&mut down)
    .await
    .unwrap();
    assert_eq!(count, 0);
    sqlx::query(&format!("{} (2,20,200,299)", current.replace_prefix()))
        .execute(&mut down)
        .await
        .unwrap();
    let mut after = info(&current.source_table().unwrap());
    after["db_name"] = json!(moved);
    after["table_name"] = json!("renamed");
    after["name"] = json!({"O":"renamed","L":"renamed"});
    let rename = json!({"type":14,"table_id":42,"schema_name":moved,"table_name":"renamed","query":format!("RENAME TABLE {} TO {}.renamed",current.qualified,quote(&moved)),"binlog":{"TableInfo":after}});
    current = execute_one(&mut catalog, &mut down, &rename, 103).await;
    assert_eq!(
        (&*current.db, &*current.name, current.id),
        (&*moved, "renamed", 42)
    );
    assert_eq!(current.target_db(), format!("{moved}_dst"));
    let values: (i64, i64) = sqlx::query_as(&format!(
        "SELECT u,n FROM {} WHERE id=2",
        current.target_qualified()
    ))
    .fetch_one(&mut down)
    .await
    .unwrap();
    assert_eq!(values, (20, 299));
    let drop = json!({"type":4,"table_id":42,"schema_name":moved,"table_name":"renamed","query":format!("DROP TABLE {}",current.qualified)});
    current = execute_one(&mut catalog, &mut down, &drop, 104).await;
    assert!(!current.present());
    let parent = execute_one(
        &mut catalog,
        &mut down,
        &create(&table(&source, "parent", 51)),
        105,
    )
    .await;
    let mut child = table(&moved, "child", 52);
    let mut schema = info(&child);
    schema["fk_info"] = json!([{"state":5,"fk_name":{"O":"fk_parent","L":"fk_parent"},"cols":[{"O":"id"}],"ref_cols":[{"O":"id"}],"ref_schema":{"O":source,"L":source},"ref_table":{"O":"parent","L":"parent"},"on_delete":2,"on_update":2}]);
    child = Table::from_value(&schema, &moved, "child").unwrap();
    let child = execute_one(&mut catalog, &mut down, &create(&child), 106).await;
    assert!(child
        .create_sql(0)
        .unwrap()
        .contains(&format!("REFERENCES {}", parent.target_qualified())));
    for db in [&source, &moved] {
        let exists: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name=?",
        )
        .bind(db)
        .fetch_one(&mut down)
        .await
        .unwrap();
        assert_eq!(
            exists, 0,
            "source namespace was used as a downstream SQL namespace"
        );
    }
    println!("TABLE_ROUTE_DDL_RECEIPT {{\"source\":\"{source}\",\"moved\":\"{moved}\",\"ddl\":7}}");
    // Keep both target databases for the driver's pre-removal SQL dump.
}

// These actors run the production dispatcher in separate test processes so a
// suspended capture cannot help its successor clean up the old SQL session.
#[tokio::test]
#[ignore = "owned helper for real_routed_remote_dispatchers_migrate_and_fence_stale_sql"]
async fn routed_remote_dispatcher_actor() -> Result<()> {
    use std::{fs, path::PathBuf};
    let directory = PathBuf::from(std::env::var("TABLE_ROUTE_ACTOR_DIRECTORY")?);
    fs::create_dir_all(&directory)?;
    let _ = crate::logging::init(
        Some(&directory.join("dispatcher.log")),
        log::LevelFilter::Info,
    );
    let cluster = std::env::var("TABLE_ROUTE_ACTOR_CLUSTER")?;
    let mut config = Config::from_env()?;
    config.upstream = std::env::var("TABLE_ROUTE_TEST_SOURCE")?;
    config.downstream = std::env::var("TABLE_ROUTE_TEST_TARGET")?;
    config.pd = std::env::var("TABLE_ROUTE_TEST_PD")?;
    config.status = std::env::var("TABLE_ROUTE_TEST_STATUS")?;
    config.sorter_dir = Some(directory.join("sorter"));
    let source = Pd::connect(&config.pd).await?.cluster_id;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    let (failed, failure) = tokio::sync::watch::channel(false);
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let mut presence =
        crate::presence::Presence::register(&config.pd, &cluster, &address, failed).await?;
    let event_service = crate::source::remote::Service::new(
        config.clone(),
        presence.registration(),
        Pd::connect(&config.pd).await?,
        directory.clone(),
        stopped.clone(),
        failure.clone(),
    )?;
    let service = crate::dispatcher::Service::new(
        config,
        presence.registration(),
        source,
        directory.clone(),
        stopped.clone(),
        failure.clone(),
    );
    let mut shutdown = stopped;
    let router = service.clone().router().merge(event_service.router());
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move { crate::presence::fenced(&mut shutdown).await })
            .await
    });
    fs::write(
        directory.join("ready.json"),
        serde_json::to_vec_pretty(
            &json!({"capture":presence.capture_id,"address":address,"pid":std::process::id(),"source":source}),
        )?,
    )?;
    let mut failure = failure;
    let outcome = tokio::time::timeout(Duration::from_secs(300), async {
        loop {
            if *failure.borrow_and_update() || directory.join("stop").exists() {
                return Ok::<(), anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    stop.send_replace(true);
    let closed = tokio::time::timeout(Duration::from_secs(30), service.wait_closed()).await;
    let served = tokio::time::timeout(Duration::from_secs(30), server).await;
    let fenced = *failure.borrow();
    presence.close().await;
    let completed = outcome.is_ok()
        && closed.as_ref().is_ok_and(|r| r.is_ok())
        && served
            .as_ref()
            .is_ok_and(|r| r.as_ref().is_ok_and(|r| r.is_ok()));
    fs::write(
        directory.join("verification.json"),
        serde_json::to_vec_pretty(
            &json!({"completed":completed,"fenced":fenced,"capture":presence.capture_id,"pid":std::process::id(),"pools_closed":closed.as_ref().is_ok_and(|r|r.is_ok())}),
        )?,
    )?;
    outcome??;
    closed??;
    served???;
    Ok(())
}

struct RemoteActor {
    process: std::process::Child,
    directory: std::path::PathBuf,
    suspended: bool,
    info: Value,
}
impl RemoteActor {
    async fn start(directory: std::path::PathBuf, cluster: &str) -> Result<Self> {
        use std::{
            fs,
            process::{Command, Stdio},
        };
        fs::create_dir_all(&directory)?;
        let log = fs::File::create(directory.join("test.log"))?;
        let process = Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "--ignored",
                "catalog::route_test::routed_remote_dispatcher_actor",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("TABLE_ROUTE_ACTOR_DIRECTORY", &directory)
            .env("TABLE_ROUTE_ACTOR_CLUSTER", cluster)
            .stdout(Stdio::from(log.try_clone()?))
            .stderr(Stdio::from(log))
            .spawn()?;
        let mut actor = Self {
            process,
            directory,
            suspended: false,
            info: Value::Null,
        };
        tokio::time::timeout(Duration::from_secs(60), async {
            while !actor.directory.join("ready.json").exists() {
                ensure!(
                    actor.process.try_wait()?.is_none(),
                    "remote actor exited before ready: {}",
                    actor.directory.display()
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            actor.info = serde_json::from_slice(&fs::read(actor.directory.join("ready.json"))?)?;
            Ok::<(), anyhow::Error>(())
        })
        .await??;
        Ok(actor)
    }
    fn signal(&self, signal: &str) -> Result<()> {
        ensure!(
            std::process::Command::new("kill")
                .args([signal, &self.process.id().to_string()])
                .status()?
                .success(),
            "actor signal failed"
        );
        Ok(())
    }
    async fn close(&mut self) -> Result<Value> {
        if self.suspended {
            self.signal("-CONT")?;
            self.suspended = false;
        }
        std::fs::write(self.directory.join("stop"), b"stop owned actor\n")?;
        tokio::time::timeout(Duration::from_secs(45), async {
            loop {
                if let Some(status) = self.process.try_wait()? {
                    ensure!(
                        status.success(),
                        "remote actor failed: {}",
                        self.directory.display()
                    );
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Ok::<(), anyhow::Error>(())
        })
        .await??;
        Ok(serde_json::from_slice(&std::fs::read(
            self.directory.join("verification.json"),
        )?)?)
    }
}
impl Drop for RemoteActor {
    fn drop(&mut self) {
        if self.suspended {
            let _ = self.signal("-CONT");
        }
        let _ = std::fs::write(self.directory.join("stop"), b"parent cleanup\n");
        if self.process.try_wait().ok().flatten().is_none() {
            // Normal and failed test paths explicitly await close. This guard
            // covers an early startup error without leaving an orphan actor.
            let _ = self.process.kill();
            let _ = self.process.wait();
        }
    }
}

async fn remote_active(actor: &RemoteActor, feed: &str) -> Result<Option<Value>> {
    let data: Value = reqwest::get(format!(
        "http://{}/api/rust/dispatchers",
        actor.info["address"]
            .as_str()
            .context("actor address missing")?
    ))
    .await?
    .error_for_status()?
    .json()
    .await?;
    Ok(data["items"]
        .as_array()
        .context("dispatcher sessions missing")?
        .iter()
        .find(|v| v["feed"] == feed && v["state"] == "applying")
        .cloned())
}
async fn remote_wait_actor(
    actor: &RemoteActor,
    feed: &str,
    down: &mut MySqlConnection,
    processlist: &str,
    target: &str,
) -> Result<Value> {
    tokio::time::timeout(Duration::from_secs(60),async {
        loop {
            if let Some(mut session)=remote_active(actor,feed).await? {
                let id=session["session_id"].as_u64().context("dispatcher SQL session missing")?;
                // TiDB optimistic writes encounter a conflicting pessimistic
                // row lock at COMMIT. Keep the actor/session ownership checks
                // and record the actual blocking statement in either mode.
                let commit = if processlist == "cluster_processlist" {
                    " OR UPPER(TRIM(INFO))='COMMIT'"
                } else { "" };
                let query=format!("SELECT INFO FROM information_schema.{processlist} WHERE ID={id} AND (INFO LIKE {}{commit})",crate::codec::sql_string(&format!("%{target}%"),0));
                let statement:Option<String>=sqlx::query_scalar(&query).fetch_optional(&mut *down).await?;
                if let Some(statement)=statement {
                    session["blocked_at_commit"]=json!(statement.trim().eq_ignore_ascii_case("COMMIT"));
                    session["blocked_statement"]=json!(statement);
                    return Ok::<Value,anyhow::Error>(session);
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await?
}
async fn remote_socket(
    actor: &RemoteActor,
    session: &Value,
    down: &mut MySqlConnection,
    processlist: &str,
) -> Result<Value> {
    let id = session["session_id"]
        .as_u64()
        .context("missing SQL session")?;
    let host: String = sqlx::query_scalar(&format!(
        "SELECT CAST(HOST AS CHAR) FROM information_schema.{processlist} WHERE ID={id}"
    ))
    .fetch_one(down)
    .await?;
    let port: u16 = host
        .rsplit(':')
        .next()
        .context("SQL peer port missing")?
        .parse()?;
    let pid = actor.process.id();
    let mut sockets = std::collections::BTreeSet::new();
    for fd in std::fs::read_dir(format!("/proc/{pid}/fd"))? {
        if let Ok(link) = std::fs::read_link(fd?.path()) {
            let link = link.to_string_lossy();
            if let Some(inode) = link
                .strip_prefix("socket:[")
                .and_then(|s| s.strip_suffix(']'))
            {
                sockets.insert(inode.to_owned());
            }
        }
    }
    let mut owned = false;
    for protocol in ["tcp", "tcp6"] {
        for line in std::fs::read_to_string(format!("/proc/{pid}/net/{protocol}"))?
            .lines()
            .skip(1)
        {
            let fields = line.split_whitespace().collect::<Vec<_>>();
            if fields.len() > 9
                && sockets.contains(fields[9])
                && u16::from_str_radix(
                    fields[1].rsplit(':').next().context("TCP port missing")?,
                    16,
                )? == port
            {
                owned = true;
            }
        }
    }
    ensure!(
        owned,
        "advertised remote SQL connection is not owned by actor {pid}: {host}"
    );
    Ok(
        json!({"pid":pid,"capture":actor.info["capture"],"session":session,"host":host,"owned_socket":true}),
    )
}
async fn remote_move(
    authority: &crate::presence::Authority,
    config: &Config,
    feed: &str,
    table: i64,
    target: &Value,
    source: u64,
) -> Result<()> {
    let capture = target["capture"]
        .as_str()
        .context("missing target capture")?;
    authority
        .assign(
            &crate::dispatcher::hint(feed, table),
            serde_json::to_vec(&json!({"capture":capture,"address":target["address"]}))?,
            capture,
        )
        .await?;
    let barrier = authority
        .assign(
            &crate::dispatcher::barrier(feed),
            b"true".to_vec(),
            &authority.capture_id,
        )
        .await?;
    let guard = barrier
        .assign(
            &crate::dispatcher::slot(feed),
            b"{\"guard\":true}".to_vec(),
            &authority.capture_id,
        )
        .await?;
    let mut down = crate::sql_sink::connect(&config.downstream).await?;
    crate::configure_session(&mut down).await?;
    crate::sql_session::claim(
        &mut down,
        Some(&guard),
        &crate::dispatcher::slot(feed),
        Some(source),
    )
    .await?;
    let mut config = config.clone();
    config.authority = Some(guard.clone());
    crate::dispatcher::recover_parallel(&config, feed, source).await?;
    crate::dispatcher::recover_spans(&config, feed, source).await?;
    crate::worker::cancel_stale_ddl(&mut down, feed, Some(&guard)).await?;
    down.close().await?;
    // The prior barrier authority is bound to the exact revision being retired.
    barrier
        .assign(
            &crate::dispatcher::barrier(feed),
            b"false".to_vec(),
            &authority.capture_id,
        )
        .await?;
    Ok(())
}

async fn remote_wait_owned_assignment(
    actor: &RemoteActor,
    authority: &crate::presence::Authority,
    feed: &str,
    down: &mut MySqlConnection,
    processlist: &str,
    target: &str,
) -> Result<(Value, Value, String, (Vec<u8>, u64))> {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut retired_observations = Vec::new();
        loop {
            let session = remote_wait_actor(actor, feed, down, processlist, target).await?;
            let id = session["session_id"].as_u64().context("missing old SQL session")?;
            let revision = session["revision"].as_u64().context("missing blocked assignment revision")?;
            let role: Option<String> = sqlx::query_scalar("SELECT CAST(feed AS CHAR) FROM tidb_cdc.worker_connections WHERE session_id=? AND epoch=? AND LEFT(feed,?)=? LIMIT 1")
                .bind(id).bind(revision).bind(crate::dispatcher::slot(feed).len() as u64).bind(crate::dispatcher::slot(feed)).fetch_optional(&mut *down).await?;
            if let Some(role) = role {
                if let Some(saved) = authority.assignment(&role).await? {
                    if saved.1 == revision {
                        match remote_socket(actor, &session, down, processlist).await {
                            Ok(mut socket) => {
                                let registered: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE feed=? AND session_id=? AND epoch=?")
                                    .bind(&role).bind(id).bind(revision).fetch_one(&mut *down).await?;
                                if registered == 1 {
                                    socket["retired_setup_observations"] = json!(retired_observations);
                                    return Ok((session, socket, role, saved));
                                }
                            }
                            Err(error) if matches!(error.downcast_ref::<sqlx::Error>(), Some(sqlx::Error::RowNotFound)) => (),
                            Err(error) => return Err(error),
                        }
                    }
                }
            }
            // A placement rebuild can retire an observed blocked socket before
            // the test has acquired its role witness. Reobserve setup while the
            // row lock remains held; every migration/fencing assertion follows
            // only after a live socket, SQL role and assignment agree.
            retired_observations.push(json!({"session_id":id,"revision":revision}));
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("blocked remote SQL ownership did not stabilize before migration")?
}

#[tokio::test]
#[ignore = "requires TABLE_ROUTE_TEST_SOURCE/PD/STATUS/TARGET and retained TABLE_ROUTE_TEST_DIRECTORY"]
async fn real_routed_remote_dispatchers_migrate_and_fence_stale_sql() -> Result<()> {
    // Keep this multi-actor case on the heap; its unboxed composition
    // overflows the default libtest stack on the supported toolchain.
    Box::pin(remote_dispatcher_migration_case_body()).await
}

async fn remote_dispatcher_migration_case_body() -> Result<()> {
    use std::{fs, path::PathBuf};
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let cluster = format!("route-{suffix}");
    let source = format!("remote_src_{suffix}");
    let extra = format!("remote_extra_{suffix}");
    let target = format!("{source}_dst");
    let extra_target = format!("{extra}_dst");
    let directory = PathBuf::from(std::env::var("TABLE_ROUTE_TEST_DIRECTORY")?)
        .join(format!("remote-{suffix}"));
    fs::create_dir_all(&directory)?;
    let _ = crate::logging::init(Some(&directory.join("runtime.log")), log::LevelFilter::Info);
    let mut config = Config::from_env()?;
    config.upstream = std::env::var("TABLE_ROUTE_TEST_SOURCE")?;
    config.downstream = std::env::var("TABLE_ROUTE_TEST_TARGET")?;
    config.pd = std::env::var("TABLE_ROUTE_TEST_PD")?;
    config.status = std::env::var("TABLE_ROUTE_TEST_STATUS")?;
    config.table = "*.*".into();
    config.snapshot = true;
    config.start_ts = None;
    config.target_ts = 0;
    config.checkpoint_override = false;
    config.force_replicate = true;
    config.mq = None;
    config.span_sinks = false;
    config.region_split = None;
    config.redo_table_scheduling = false;
    config.sorter_dir = Some(directory.join("sorter"));
    config.table_route = crate::table_route::Spec::from_replica(
        &json!({"sink":{"dispatchers":[{"matcher":[format!("{source}.*"),format!("{extra}.*")],"target-schema":"{schema}_dst","target-table":"{table}_dst"}]}}),
    )?;
    let spec = Spec {
        rules: vec![format!("{source}.*"), format!("{extra}.*")],
        case_sensitive: true,
    };
    let mut pd = Pd::connect(&config.pd).await?;
    let source_id = pd.cluster_id;
    let feed = format!("{source_id}:managed:remote:{suffix}");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    let (failed, failure) = tokio::sync::watch::channel(false);
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let mut presence =
        crate::presence::Presence::register(&config.pd, &cluster, &address, failed).await?;
    ensure!(
        presence.try_lead().await?,
        "first isolated capture did not become coordinator"
    );
    let authority = presence.authority()?;
    let parent = authority
        .assign(
            &feed,
            b"{\"route_test\":true}".to_vec(),
            &authority.capture_id,
        )
        .await?;
    config.gc_revision = Some(parent.epoch);
    config.authority = Some(parent);
    config.validate()?;
    let event_service = crate::source::remote::Service::new(
        config.clone(),
        presence.registration(),
        pd.clone(),
        directory.join("coordinator"),
        stopped.clone(),
        failure.clone(),
    )?;
    let service = crate::dispatcher::Service::new(
        config.clone(),
        presence.registration(),
        source_id,
        directory.join("coordinator"),
        stopped.clone(),
        failure,
    );
    let router = service.clone().router().merge(event_service.router());
    let mut shutdown = stopped;
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move { crate::presence::fenced(&mut shutdown).await })
            .await
    });
    let mut actors = Vec::new();
    let mut runtime = LiveRuntime::default();
    let mut blocker: Option<MySqlConnection> = None;
    let mut up = crate::sql_sink::connect(&config.upstream).await?;
    let mut down = crate::sql_sink::connect(&config.downstream).await?;
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut down)
        .await?;
    let processlist = if version.contains("TiDB") {
        "cluster_processlist"
    } else {
        "processlist"
    };
    fs::write(
        directory.join("ownership.json"),
        serde_json::to_vec_pretty(
            &json!({"feed":feed,"source":[source,extra],"target":[target,extra_target],"cluster":cluster,"coordinator":authority.capture_id,"pid":std::process::id(),"rules":config.table_route}),
        )?,
    )?;
    let result:Result<Value>=async {
        actors.push(RemoteActor::start(directory.join("actor1"),&cluster).await?);actors.push(RemoteActor::start(directory.join("actor2"),&cluster).await?);
        for db in [&source,&extra]{up.execute(format!("CREATE DATABASE {} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",quote(db)).as_str()).await?;}
        for query in [format!("CREATE TABLE {}.a(id BIGINT PRIMARY KEY,n BIGINT)",quote(&source)),format!("CREATE TABLE {}.b(id BIGINT PRIMARY KEY,n BIGINT)",quote(&extra)),format!("CREATE TABLE {}.weak(id BIGINT,n BIGINT)",quote(&extra)),format!("INSERT INTO {}.a VALUES(1,10)",quote(&source)),format!("INSERT INTO {}.b VALUES(1,100)",quote(&extra)),format!("CREATE VIEW {}.v AS SELECT a.id,a.n,b.n AS other_n FROM {}.a a JOIN {}.b b ON a.id=b.id",quote(&source),quote(&source),quote(&extra))]{up.execute(query.as_str()).await?;}
        let initial_id=live_source_id(&mut up,&source,"a").await?;let b_id=live_source_id(&mut up,&extra,"b").await?;
        runtime.start(&config,&spec,&feed).await?;runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.v_dst WHERE id=1 AND n=10 AND other_n=100",quote(&target)),1).await?;
        let baseline=live_tso(&mut pd).await?;live_frontier(&mut runtime,&mut down,&feed,baseline).await?;
        remote_move(&authority,&config,&feed,initial_id,&actors[0].info,source_id).await?;
        let mut lock=crate::sql_sink::connect(&config.downstream).await?;
        if processlist=="cluster_processlist"{lock.execute("SET tidb_txn_mode='pessimistic'").await?;}
        lock.execute("BEGIN").await?;lock.execute(format!("SELECT n FROM {}.a_dst WHERE id=1 FOR UPDATE",quote(&target)).as_str()).await?;blocker=Some(lock);
        up.execute(format!("BEGIN;UPDATE {}.a SET n=n+1 WHERE id=1;UPDATE {}.b SET n=n+1 WHERE id=1;INSERT INTO {}.weak VALUES(7,70),(7,70);COMMIT",quote(&source),quote(&extra),quote(&extra)).as_str()).await?;
        let (first,first_socket,role,saved)=remote_wait_owned_assignment(&actors[0],&authority,&feed,&mut down,processlist,&target).await?;
        let weak:i64=sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {}.weak_dst",quote(&extra_target))).fetch_one(&mut down).await?;ensure!(weak==0,"blocked remote transaction exposed keyless writes");
        let old_id=first["session_id"].as_u64().context("missing old SQL session")?;
        // Default SQL workers use parallel roles. Capture the assignment that
        // owns this actual blocked socket, rather than the ordered DDL slot.
        let old_revision=first["revision"].as_u64().context("missing blocked assignment revision")?;
        ensure!(saved.1==old_revision,"blocked socket assignment changed before move");
        fs::write(directory.join("blocked-assignment.json"),serde_json::to_vec_pretty(&json!({"role":role,"revision":saved.1,"work":serde_json::from_slice::<Value>(&saved.0)?,"socket":first_socket}))?)?;
        remote_move(&authority,&config,&feed,initial_id,&actors[1].info,source_id).await?;
        let gone:i64=sqlx::query_scalar(&format!("SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={old_id}")).fetch_one(&mut down).await?;ensure!(gone==0,"move acknowledged before draining old Target SQL");
        blocker.as_mut().context("missing row blocker")?.execute("ROLLBACK").await?;blocker=None;
        let moved_tso=live_tso(&mut pd).await?;live_frontier(&mut runtime,&mut down,&feed,moved_tso).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.weak_dst WHERE id=7 AND n=70",quote(&extra_target)),2).await?;
        let mut lock=crate::sql_sink::connect(&config.downstream).await?;if processlist=="cluster_processlist"{lock.execute("SET tidb_txn_mode='pessimistic'").await?;}lock.execute("BEGIN").await?;lock.execute(format!("SELECT n FROM {}.a_dst WHERE id=1 FOR UPDATE",quote(&target)).as_str()).await?;blocker=Some(lock);
        up.execute(format!("BEGIN;UPDATE {}.a SET n=n+2 WHERE id=1;INSERT INTO {}.weak VALUES(8,80),(8,80);COMMIT",quote(&source),quote(&extra)).as_str()).await?;
        let expired=remote_wait_actor(&actors[1],&feed,&mut down,processlist,&target).await?;let expired_socket=remote_socket(&actors[1],&expired,&mut down,processlist).await?;
        let expired_id=expired["session_id"].as_u64().context("missing suspended SQL session")?;
        actors[1].signal("-STOP")?;actors[1].suspended=true;
        tokio::time::timeout(Duration::from_secs(60),async{
            loop {if !authority.captures().await?.iter().any(|(id,_)|Some(id.as_str())==actors[1].info["capture"].as_str()){return Ok::<(),anyhow::Error>(());}tokio::time::sleep(Duration::from_millis(100)).await;}
        }).await??;
        // This waits while the row lock is still held and the old actor is
        // suspended. Only the successor can drain the server-side transaction.
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={expired_id}"),0).await?;
        blocker.as_mut().context("missing row blocker")?.execute("ROLLBACK").await?;blocker=None;
        let takeover_tso=live_tso(&mut pd).await?;live_frontier(&mut runtime,&mut down,&feed,takeover_tso).await?;
        actors[1].signal("-CONT")?;actors[1].suspended=false;
        // The resumed process must detect expiry itself; a normal stop marker
        // could otherwise race with its registration failure notification.
        tokio::time::timeout(Duration::from_secs(45),async {
            loop {
                if let Some(status)=actors[1].process.try_wait()? {ensure!(status.success(),"stale actor helper failed");return Ok::<(),anyhow::Error>(());}
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }).await??;
        let fenced:Value=serde_json::from_slice(&fs::read(actors[1].directory.join("verification.json"))?)?;ensure!(fenced["completed"]==true&&fenced["fenced"]==true&&fenced["pools_closed"]==true,"resumed stale actor did not fence: {fenced}");
        fs::write(directory.join("fencing-proof.json"),serde_json::to_vec_pretty(&json!({"first_socket":first_socket,"suspended_socket":expired_socket,"stale_actor":fenced,"lock_released_after_old_session_gone":true}))?)?;
        let (checkpoint,catalog)=load(&mut down,&feed).await?;ensure!(catalog.table_route==config.table_route,"remote delivery changed immutable routing rules");
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.weak_dst WHERE id IN(7,8)",quote(&extra_target)),4).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.a_dst WHERE id=1 AND n=13",quote(&target)),1).await?;
        // A header carrying a retired assignment must be rejected before its
        // forged future frontier or catalog can reach SQL.
        let mut jobs:Value=reqwest::get(format!("{}/schema/mysql/tidb_ddl_job",config.status)).await?.error_for_status()?.json().await?;jobs["db_name"]=json!("mysql");jobs["table_name"]=json!("tidb_ddl_job");
        let old:Value=serde_json::from_slice(&saved.0)?;
        let header=serde_json::to_vec(&json!({"feed":feed,"revision":saved.1,"checkpoint":checkpoint,"ts":checkpoint+(1<<30),"catalog":catalog,"jobs":jobs,"operation":old["operation"]}))?;
        let mut body=(header.len() as u32).to_be_bytes().to_vec();body.extend(header);body.extend([0;4]);
        let response=reqwest::Client::new().post(format!("http://{}/api/rust/dispatchers/apply",actors[0].info["address"].as_str().context("missing actor address")?)).body(body).send().await?;let status=response.status();let rejected:Value=response.json().await?;ensure!(status.as_u16()==503&&rejected["error"].as_str().is_some_and(|s|s.contains("assignment changed")),"stale routed header accepted: {status} {rejected}");
        for query in [format!("DROP VIEW {}.v",quote(&source)),format!("ALTER TABLE {}.a ADD COLUMN note INT DEFAULT 7",quote(&source)),format!("RENAME TABLE {}.a TO {}.moved,{}.b TO {}.other_new",quote(&source),quote(&extra),quote(&extra),quote(&extra)),format!("TRUNCATE TABLE {}.moved",quote(&extra)),format!("INSERT INTO {}.moved VALUES(9,90,9)",quote(&extra)),format!("INSERT INTO {}.other_new VALUES(9,900)",quote(&extra)),format!("DELETE FROM {}.weak WHERE id=7 LIMIT 1",quote(&extra)),format!("CREATE VIEW {}.mv AS SELECT a.id,a.n,a.note,b.n AS other_n FROM {}.moved a JOIN {}.other_new b ON a.id=b.id",quote(&extra),quote(&extra),quote(&extra)),format!("ALTER TABLE {}.moved ADD INDEX idx_n(n)",quote(&extra))]{up.execute(query.as_str()).await?;}
        let truncated_id=live_source_id(&mut up,&extra,"moved").await?;ensure!(truncated_id!=initial_id,"TRUNCATE kept original Source ID");
        let ddl_tso=live_tso(&mut pd).await?;live_frontier(&mut runtime,&mut down,&feed,ddl_tso).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.mv_dst WHERE id=9 AND n=90 AND note=9 AND other_n=900",quote(&extra_target)),1).await?;
        runtime.wait(&mut down,&format!("SELECT COUNT(*) FROM {}.weak_dst",quote(&extra_target)),3).await?;
        runtime.stop().await?;
        let(final_checkpoint,final_catalog)=load(&mut down,&feed).await?;
        ensure!(final_checkpoint>=checkpoint&&final_catalog.table_route==config.table_route,"remote DDL lost progress or routing");
        let moved=final_catalog.tables()?.into_iter().find(|t|t.db==extra&&t.name=="moved").context("remote renamed member missing")?;
        ensure!(moved.id==truncated_id&&moved.target_db()==extra_target&&moved.target_name()=="moved_dst","remote catalog lost Source identity/Target overlay");
        let source_names:i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name IN (?,?)").bind(&source).bind(&extra).fetch_one(&mut down).await?;ensure!(source_names==0,"remote SQL created Source namespace");
        let memberships:Vec<String>=sqlx::query_scalar("SELECT CAST(table_name AS CHAR) FROM tidb_cdc.table_members WHERE feed=?").bind(&feed).fetch_all(&mut down).await?;
        ensure!(memberships.iter().all(|name|name.starts_with(&format!("{target}."))||name.starts_with(&format!("{extra_target}."))),"remote memberships leaked Source names: {memberships:?}");
        // Recover an actual current Rows assignment before testing the SQL
        // catalog guard. Its revision is valid, while its route spec is forged.
        crate::dispatcher::recover(&config,&feed,source_id).await?;
        let current=authority.assignment(&crate::dispatcher::slot(&feed)).await?.context("missing recovered assignment")?;
        let current_work:Value=serde_json::from_slice(&current.0)?;
        let mut forged=serde_json::to_value(&final_catalog)?;
        forged["table_route"]["rules"][0]["target-schema"]=json!("unexpected_remote_target");
        let header=serde_json::to_vec(&json!({"feed":feed,"revision":current.1,"checkpoint":final_checkpoint,"ts":final_checkpoint+1,"catalog":forged,"jobs":jobs,"operation":current_work["operation"]}))?;
        // Rows requests require a nonempty transaction. A correctly framed
        // delete for the current Source physical key reaches the catalog guard
        // before DML, unlike an empty request rejected by transport admission.
        use prost::Message as _;
        let mut key=moved.prefix.clone();key.extend_from_slice(&(9_u64^(1<<63)).to_be_bytes());
        let event=crate::cdcpb::event::Row{key,start_ts:final_checkpoint,commit_ts:final_checkpoint+1,op_type:2,r#type:crate::cdcpb::event::LogType::Committed as i32,..Default::default()};
        let entries=crate::cdcpb::event::Entries{entries:vec![event]}.encode_to_vec();
        let mut body=(header.len() as u32).to_be_bytes().to_vec();body.extend(header);body.extend((entries.len() as u32).to_be_bytes());body.extend(entries);body.extend([0;4]);
        let response=reqwest::Client::builder().timeout(Duration::from_secs(20)).build()?.post(format!("http://{}/api/rust/dispatchers/apply",current_work["target"]["address"].as_str().context("current actor address missing")?)).body(body).send().await?;
        let status=response.status();let mutated:Value=response.json().await?;
        ensure!(status.as_u16()==503&&mutated["error"].as_str().is_some_and(|s|s.contains("catalog changed")),"mutated routed catalog accepted: {status} {mutated}");
        ensure!(load(&mut down,&feed).await?.0==final_checkpoint,"mutated route advanced the durable checkpoint");
        let retained:i64=sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {}.moved_dst WHERE id=9 AND n=90 AND note=9",quote(&extra_target))).fetch_one(&mut down).await?;
        ensure!(retained==1,"forged route request changed Target data");
        fs::write(directory.join("rejected-catalog.json"),serde_json::to_vec_pretty(&mutated)?)?;
        fs::write(directory.join("final-catalog.json"),serde_json::to_vec_pretty(&final_catalog)?)?;
        Ok(json!({"completed":true,"feed":feed,"source":[source,extra],"target":[target,extra_target],"initial_id":initial_id,"other_id":b_id,"truncated_id":truncated_id,"final_checkpoint":final_checkpoint,"checkpoint_before_ddl":checkpoint,"first_socket":first_socket,"suspended_socket":expired_socket,"stale_actor":fenced,"stale_header_rejected":rejected,"weak_rows":3,"native_guard_relaxed":false,"separate_actor_processes":true}))
    }.await;
    // Release test locks even on failure, then stop the actual source runtime.
    if let Some(mut lock) = blocker.take() {
        let _ = lock.execute("ROLLBACK").await;
    }
    let runtime_stopped = runtime.stop().await;
    let mut actor_results = Vec::new();
    let mut actors_closed = true;
    for actor in &mut actors {
        match actor.close().await {
            Ok(v) => actor_results.push(v),
            Err(e) => {
                actors_closed = false;
                actor_results.push(json!({"error":format!("{e:#}"),"directory":actor.directory}));
            }
        }
    }
    stop.send_replace(true);
    let pools_closed = tokio::time::timeout(Duration::from_secs(30), service.wait_closed()).await;
    let http_closed = tokio::time::timeout(Duration::from_secs(30), server).await;
    let gc_released = if runtime_stopped.is_ok() && actors_closed {
        config.source_pd().await?.release_prefix(&feed).await
    } else {
        Err(anyhow::anyhow!(
            "owned runtime shutdown unconfirmed; retain GC protection"
        ))
    };
    presence.close().await;
    let completed = result.is_ok()
        && runtime_stopped.is_ok()
        && actors_closed
        && pools_closed.as_ref().is_ok_and(|r| r.is_ok())
        && http_closed
            .as_ref()
            .is_ok_and(|r| r.as_ref().is_ok_and(|r| r.is_ok()))
        && gc_released.is_ok();
    let outcome = json!({"completed":completed,"result":result.as_ref().ok(),"error":result.as_ref().err().map(|e|format!("{e:#}")),"runtime_stopped":runtime_stopped.is_ok(),"actors_closed":actors_closed,"actors":actor_results,"gc_released":gc_released.is_ok()});
    fs::write(
        directory.join("verification.json"),
        serde_json::to_vec_pretty(&outcome)?,
    )?;
    println!("TABLE_ROUTE_REMOTE_RECEIPT {outcome}");
    result?;
    runtime_stopped?;
    gc_released?;
    ensure!(completed, "remote route test cleanup failed");
    Ok(())
}

#[test]
fn original_static_route_conflicts_preserve_all_source_groups_and_native_diagnostics() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-router-registry-cases.json"
    ))
    .unwrap();
    assert_eq!(
        fixture["commit"],
        "07713a9579ca948514e5e208cb8aa81a2afc6790"
    );
    let rows: Vec<_> = fixture["observations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["root"] == "TestValidateNoStaticRouteConflict")
        .collect();
    assert_eq!(rows.len(), 3);
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(row["sequence"], index + 1);
        assert_eq!(row["kind"], "static");
        let mut catalog = catalog();
        catalog.table_route = crate::table_route::Spec {
            case_sensitive: row["case_sensitive"].as_bool().unwrap(),
            rules: serde_json::from_value(row["rules"].clone()).unwrap(),
        };
        let mut source_id = 1;
        // Both original groups belong to the same initial catalog. Preserve
        // group and name order so the first conflicting source pair agrees.
        for group in row["groups"].as_array().unwrap() {
            for name in group.as_array().unwrap() {
                catalog
                    .add(&table(
                        name["schema"].as_str().unwrap(),
                        name["table"].as_str().unwrap(),
                        source_id,
                    ))
                    .unwrap();
                source_id += 1;
            }
        }
        let before = serde_json::to_value(&catalog).unwrap();
        let result = catalog.validate_routes(&[]);
        let code = result.as_ref().err().map(|error| {
            error
                .downcast_ref::<crate::table_route::Error>()
                .expect("static conflict lost its native error type")
                .native_code()
        });
        assert_eq!(serde_json::to_value(code).unwrap(), row["code"], "{row}");
        let message = result
            .err()
            .map(|error| error.to_string())
            .unwrap_or_default();
        // Exact observed diagnostics include all target and source substrings
        // asserted in the original Go root, as well as its error category.
        assert_eq!(message, row["error"].as_str().unwrap(), "{row}");
        assert_eq!(serde_json::to_value(&catalog).unwrap(), before);
    }
}
