//! Read only complete buffered DDL; never publish speculative catalog state.
use super::*;

pub(crate) async fn creates(
    catalog: &Catalog,
    names: &crate::database_names::Names,
    filter: &Filter,
    jobs: &Table,
    store: &mut crate::sorter::Store,
    after: u64,
    resolved: u64,
) -> Result<Vec<(Table, u64)>> {
    let mut shadow = catalog.clone();
    let mut names = names.clone();
    let mut future = Vec::new();
    let mut physical = 0;
    'stamps: for ts in store.prefix_stamps(after, resolved, &jobs.prefix).await? {
        let mut cursor = Vec::new();
        let mut job = None;
        loop {
            let rows = store.batch(ts, &cursor, Some(&jobs.prefix)).await?;
            if rows.is_empty() {
                break;
            }
            cursor = rows.last().unwrap().key.clone();
            for row in rows {
                let Ok(decoded) = ddl::read_job(&row, jobs) else {
                    break 'stamps;
                };
                if let Some(decoded) = decoded {
                    if job.replace(decoded).is_some() {
                        break 'stamps;
                    }
                }
            }
        }
        let Some(job) = job else { continue };
        let Ok(job) = names.job(job) else { break };
        // Schema CREATE may precede the selected tables. Other DDL is a
        // speculation barrier; the normal path owns validation and errors.
        if !matches!(job["type"].as_u64(), Some(1 | 3 | 60)) {
            break;
        }
        let Ok(changes) = plan(&mut shadow, filter, &job, ts) else {
            break;
        };
        let new_physical = changes
            .iter()
            .map(|c| c.ddl.table.physical.len())
            .sum::<usize>();
        if physical + new_physical > 32 {
            break;
        }
        for change in changes {
            let table = change.ddl.table;
            if !table.present() || catalog.tables.iter().any(|m| m.schema["id"] == table.id) {
                break 'stamps;
            }
            shadow
                .tables
                .iter_mut()
                .find(|m| m.key == change.key)
                .unwrap()
                .set(&table)?;
            physical += table.physical.len();
            future.push((table, ts));
        }
    }
    Ok(future)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cdcpb::event::Row;

    #[tokio::test]
    async fn only_complete_selected_creates_are_prefetched_without_changing_catalog_or_names() {
        let mut job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let mut schema = job["binlog"]["TableInfo"].clone();
        schema["id"] = 1.into();
        schema["cols"][1]["name"]["O"] = "job_meta".into();
        schema["cols"][1]["id"] = 5.into();
        let jobs = Table::from_value(&schema, "mysql", "tidb_ddl_job").unwrap();
        let catalog = Catalog {
            catalog_version: 1,
            table_route: Default::default(),
            filter: Spec {
                rules: vec!["MiXeD.t*".into()],
                case_sensitive: true,
            },
            force_replicate: false,
            next_key: 1,
            tables: vec![],
            views: vec![],
        };
        let original = serde_json::to_value(&catalog).unwrap();
        let names = crate::database_names::Names::default();
        let root = std::env::temp_dir().join(format!("ddl-lookahead-{}", uuid::Uuid::new_v4()));
        let mut store =
            crate::sorter::Store::open(&root, "lookahead", Default::default(), Default::default())
                .await
                .unwrap();
        let row = |job: &Value, ts: u64| {
            let data = job.to_string();
            let mut value = vec![128, 0, 1, 0, 0, 0, 5];
            value.extend_from_slice(&(data.len() as u16).to_le_bytes());
            value.extend_from_slice(data.as_bytes());
            let mut key = jobs.prefix.clone();
            key.extend_from_slice(&ts.to_be_bytes());
            Row {
                key,
                value,
                commit_ts: ts,
                start_ts: ts - 1,
                op_type: 1,
                ..Default::default()
            }
        };
        let schema_job = json!({"state":4,"type":1,"schema_id":10,"schema_name":"mixed","binlog":{"DBInfo":{"id":10,"db_name":{"O":"MiXeD","L":"mixed"}}},"query":"CREATE DATABASE `MiXeD`"});
        store.committed(&row(&schema_job, 30)).await.unwrap();
        job["state"] = 4.into();
        job["type"] = 3.into();
        job["schema_id"] = 10.into();
        job["schema_name"] = "mixed".into();
        for (ts, id, name) in [
            (40, 40, "t1"),
            (50, 50, "excluded"),
            (60, 60, "t2"),
            (80, 80, "t3"),
        ] {
            job["table_id"] = id.into();
            job["binlog"]["TableInfo"]["id"] = id.into();
            job["binlog"]["TableInfo"]["name"] = json!({"O":name,"L":name});
            job["query"] = format!("CREATE TABLE `MiXeD`.`{name}` (id INT PRIMARY KEY)").into();
            store.committed(&row(&job, ts)).await.unwrap();
        }
        // Outside the DDL key prefix, malformed data cannot affect lookahead.
        store
            .committed(&Row {
                key: b"other".to_vec(),
                value: vec![255],
                commit_ts: 45,
                ..Default::default()
            })
            .await
            .unwrap();
        let filter = catalog.filter.compile().unwrap();
        let future = creates(&catalog, &names, &filter, &jobs, &mut store, 20, 60)
            .await
            .unwrap();
        assert_eq!(
            future
                .iter()
                .map(|(t, ts)| (t.id, t.db.as_str(), *ts))
                .collect::<Vec<_>>(),
            [(40, "MiXeD", 40), (60, "MiXeD", 60)]
        );
        assert_eq!(serde_json::to_value(&catalog).unwrap(), original);
        let mut unchanged_names = names.clone();
        assert!(unchanged_names
            .job(json!({"type":3,"schema_id":10}))
            .is_err());
        assert_eq!(store.first(100).await.unwrap(), Some(30));
        assert_eq!(
            store.prefix_stamps(40, 60, &jobs.prefix).await.unwrap(),
            [50, 60]
        );
        // An unsupported/ordinary DDL stops speculation; canonical processing
        // remains responsible for its error and for all subsequent jobs.
        let barrier = json!({"state":4,"type":5,"schema_id":10});
        store.committed(&row(&barrier, 55)).await.unwrap();
        let future = creates(&catalog, &names, &filter, &jobs, &mut store, 20, 100)
            .await
            .unwrap();
        assert_eq!(future.iter().map(|(t, _)| t.id).collect::<Vec<_>>(), [40]);
        // ActionRecoverTable (25) restores an old physical ID; it is not a
        // fresh CREATE range and must stay on the ordinary DDL barrier path.
        let recover = json!({"state":4,"type":25,"schema_id":10});
        store.committed(&row(&recover, 35)).await.unwrap();
        assert!(
            creates(&catalog, &names, &filter, &jobs, &mut store, 20, 100)
                .await
                .unwrap()
                .is_empty()
        );
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
}
