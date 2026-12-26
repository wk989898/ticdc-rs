//! Downstream queries for coordinator status snapshots.
use super::*;

pub(super) static STATUS_QUERIES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(32);

pub(super) enum InfoTarget {
    Redo {
        location: crate::redo::Location,
        owner: String,
        delivery: Value,
        single_table: bool,
    },
    Blackhole {
        authority: Box<crate::presence::Authority>,
        key: String,
        cluster_id: u64,
        start: u64,
    },
    NativeSql {
        config: Box<Config>,
        key: String,
    },
    Sql {
        uri: String,
        key: String,
        table: String,
        native: bool,
    },
}

impl InfoTarget {
    pub(super) fn describe_error(&self, error: anyhow::Error) -> String {
        let description = format!("{error:#}");
        match self {
            Self::Redo { location, .. } => mask_description_uri(&description, &location.uri),
            Self::NativeSql { config, .. } => {
                mask_description_uri(&description, &config.downstream)
            }
            Self::Sql { uri, .. } => mask_description_uri(&description, uri),
            Self::Blackhole { .. } => description,
        }
    }

    pub(super) async fn read(&self, info: Value) -> Result<Value> {
        let confirmed = info["coordinator_checkpoint_tso"].as_u64();
        let mut result = tokio::time::timeout(Duration::from_secs(3), async {
            let _permit = STATUS_QUERIES.acquire().await?;
            self.read_details(info).await
        })
        .await
        .context("changefeed status query timed out")??;
        if matches!(self, Self::Sql { .. } | Self::NativeSql { .. }) {
            if let (Some(saved), Some(barrier)) = (confirmed, result["checkpoint_tso"].as_u64()) {
                result["checkpoint_tso"] = json!(saved.max(barrier));
            }
        }
        Ok(result)
    }

    async fn read_details(&self, mut info: Value) -> Result<Value> {
        match self {
            Self::Redo {
                location,
                owner,
                delivery,
                single_table,
            } => {
                info["redo"] = json!({"archive_uri":location.uri,"initialized":false});
                if let Some(meta) = crate::redo::managed::meta(location, owner).await? {
                    let status = crate::redo::managed::status(&meta);
                    info.as_object_mut()
                        .unwrap()
                        .extend(status.as_object().unwrap().clone());
                    info["redo"]["initialized"] = json!(true);
                    if *single_table {
                        if let Some(table) =
                            info["tables"].as_array().and_then(|t| t.first()).cloned()
                        {
                            info["current_table"] = table["table"].clone();
                            info["table_id"] = table["table_id"].clone();
                            info["present"] = table["present"].clone();
                        }
                    }
                }
                info["redo"]["delivery"] = delivery.clone();
            }
            Self::Blackhole {
                authority,
                key,
                cluster_id,
                start,
            } => {
                if let Some(record) =
                    crate::blackhole::read(authority, key, *cluster_id, *start).await?
                {
                    info["checkpoint_tso"] = json!(record.checkpoint);
                    info["snapshot_done"] = json!(true);
                    info["blackhole"] = json!({"rows":record.rows,"ddls":record.ddls,"last_synced_ts":record.last_synced});
                }
            }
            Self::NativeSql { config, key } => {
                if let Some(state) = crate::catalog::native::read(config, key).await? {
                    info["checkpoint_tso"] = json!(state.ts);
                    info["table"] = Value::Null;
                    info["snapshot_done"] = json!(true);
                    info["rows_copied"] = json!(0);
                    info["filter"] = json!(state.catalog.filter);
                    info["tables"] = Value::Array(state.catalog.tables()?.iter().map(|table| {
                        json!({"table":format!("{}.{}", table.db, table.name), "table_id":table.id,
                            "present":table.present(), "snapshot_done":true, "rows_copied":0})
                    }).collect());
                }
            }
            Self::Sql {
                uri,
                key,
                table,
                native,
            } => {
                let mut down = connect_feed(uri).await?;
                let row = sqlx::query("SELECT c.ts,c.schema_json,CAST(s.done AS UNSIGNED) AS done,s.rows_copied FROM tidb_cdc.checkpoints c LEFT JOIN tidb_cdc.snapshots s USING(feed) WHERE c.feed=?")
                    .bind(key).fetch_optional(&mut down).await;
                let row = match row {
                    Ok(row) => row,
                    Err(sqlx::Error::Database(error))
                        if *native
                            && error
                                .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                                .is_some_and(|error| matches!(error.number(), 1146 | 1049)) =>
                    {
                        return Ok(info)
                    }
                    Err(error) => return Err(error.into()),
                };
                if let Some(row) = row {
                    info["checkpoint_tso"] = json!(row.try_get::<u64, _>("ts")?);
                    info["snapshot_done"] =
                        json!(row.try_get::<Option<u64>, _>("done")? == Some(1));
                    info["rows_copied"] =
                        json!(row.try_get::<Option<u64>, _>("rows_copied")?.unwrap_or(0));
                    let schema: Value =
                        serde_json::from_str(&row.try_get::<String, _>("schema_json")?)?;
                    if crate::catalog::is_catalog(&schema) {
                        let status = crate::catalog::status(&mut down, key).await?;
                        info.as_object_mut()
                            .unwrap()
                            .extend(status.as_object().unwrap().clone());
                        info["table"] = Value::Null;
                        return Ok(info);
                    }
                    info["table_id"] = json!(schema["id"].as_i64().unwrap_or(0));
                    info["present"] = json!(schema["absent"] != true);
                    info["current_table"] = json!(format!(
                        "{}.{}",
                        schema["db_name"]
                            .as_str()
                            .unwrap_or_else(|| table.split_once('.').unwrap().0),
                        schema["table_name"]
                            .as_str()
                            .unwrap_or_else(|| table.split_once('.').unwrap().1)
                    ));
                }
            }
        }
        Ok(info)
    }
}
