//! TiDB jobs use lower-case schema names; persisted DBInfo keeps the original
//! spelling. Resolve before filtering, planning or publishing a DDL event.
use crate::compat::collections::BTreeMap;
use crate::{ddl::Fatal, metadata::Snapshot, source::Pd};
use anyhow::{ensure, Context, Result};
use serde_json::Value;
use std::time::Duration;

#[derive(Clone, Default)]
pub(crate) struct Names {
    databases: BTreeMap<i64, (String, String)>,
    aliases: BTreeMap<String, i64>,
}

impl Names {
    pub(crate) async fn at(pd: Pd, checkpoint: u64) -> Result<Self> {
        tokio::time::timeout(Duration::from_secs(30), async {
            let mut snapshot = Snapshot::open(pd, checkpoint).await?;
            let mut names = Self::default();
            for (_, bytes) in snapshot.hash(b"DBs").await? {
                names.insert(&serde_json::from_slice::<Value>(&bytes)?)?;
            }
            Ok(names)
        })
        .await
        .context("database-name metadata read timed out")?
    }

    fn insert(&mut self, info: &Value) -> Result<()> {
        let id = info["id"]
            .as_i64()
            .filter(|id| *id > 0)
            .context("invalid database ID")?;
        let original = info["db_name"]["O"]
            .as_str()
            .filter(|name| !name.is_empty())
            .context("missing original database name")?;
        let lower = info["db_name"]["L"]
            .as_str()
            .filter(|name| !name.is_empty())
            .context("missing lower-case database name")?;
        if let Some(old) = self.databases.get(&id) {
            ensure!(
                old.0 == original && old.1 == lower,
                "database ID changed its name"
            );
        }
        for name in [original, lower] {
            ensure!(
                self.aliases.get(name).is_none_or(|old| *old == id),
                "database name belongs to multiple source IDs"
            );
            self.aliases.insert(name.to_owned(), id);
        }
        self.databases
            .insert(id, (original.to_owned(), lower.to_owned()));
        Ok(())
    }

    fn name(&self, alias: &str) -> Result<&str> {
        let id = self
            .aliases
            .get(alias)
            .with_context(|| format!("unknown source database name {alias}"))?;
        Ok(&self.databases[id].0)
    }

    pub(crate) fn job(&mut self, mut job: Value) -> Result<Value> {
        self.resolve(&mut job)
            .map_err(|error| Fatal(format!("cannot resolve DDL database names: {error:#}")))?;
        Ok(job)
    }

    /// RecoverSchema may omit the table list entirely. Read the objects at
    /// the Done commit, never from the current SQL schema or a later DDL.
    /// Carry the result in the durable job so recovery needs no new snapshot.
    pub(crate) async fn catalog_job(
        &mut self,
        job: Value,
        pd: &Pd,
        filter: &crate::filter::Filter,
    ) -> Result<Value> {
        let mut job = self.job(job)?;
        if job["type"] == 63 {
            let Some(db) = crate::catalog::object_job(filter, &job) else {
                return Ok(job);
            };
            let id = job["binlog"]["DBInfo"]["id"]
                .as_i64()
                .context("missing recovered schema ID")?;
            let ts = job["binlog"]["FinishedTS"]
                .as_u64()
                .context("missing recovery commit timestamp")?;
            let objects = tokio::time::timeout(Duration::from_secs(30), async {
                let mut snapshot = Snapshot::open(pd.clone(), ts).await?;
                snapshot.hash(format!("DB:{id}").as_bytes()).await
            })
            .await
            .context("recovered schema metadata read timed out")??;
            let mut tables = Vec::new();
            for (field, bytes) in objects {
                if field.starts_with(b"Table") {
                    let info: Value =
                        serde_json::from_slice(&bytes).context("decode recovered object")?;
                    let name = info["name"]["O"]
                        .as_str()
                        .context("missing recovered object name")?;
                    if filter.matches(db, name) && info["sequence"].is_null() {
                        tables.push(info);
                    }
                }
            }
            tables.sort_by_key(|table| table["id"].as_i64());
            job["binlog"]["MultipleTableInfos"] = Value::Array(tables);
        }
        Ok(job)
    }

    fn resolve(&mut self, job: &mut Value) -> Result<()> {
        let schema = crate::schema_ddl::is_schema(job);
        if schema && !job["binlog"]["DBInfo"].is_null() {
            self.insert(&job["binlog"]["DBInfo"])?;
        }
        if let Some(id) = job["schema_id"].as_i64().filter(|id| *id > 0) {
            let name = self
                .databases
                .get(&id)
                .with_context(|| format!("unknown source database ID {id}"))?
                .0
                .clone();
            job["schema_name"] = name.into();
        } else if let Some(name) = job["schema_name"].as_str().filter(|name| !name.is_empty()) {
            job["schema_name"] = self.name(name)?.to_owned().into();
        }
        // FLASHBACK DATABASE old TO new involves both names, but DROP
        // already retired old. Its spelling belongs to this recovery job
        // only and must not become an alias of the restored database.
        let recovered = crate::schema_ddl::recovered_from(job).cloned();
        if let Some(references) = job["involving_schema_info"].as_array_mut() {
            for reference in references {
                if let Some(name) = reference["database"]
                    .as_str()
                    .filter(|name| !name.is_empty() && *name != "*")
                {
                    reference["database"] = match &recovered {
                        Some(old) if old["O"] == name || old["L"] == name => old["O"].clone(),
                        _ => self.name(name)?.to_owned().into(),
                    };
                }
            }
        }
        if job["type"] == 2 {
            if let Some(id) = job["schema_id"].as_i64() {
                if let Some((original, lower)) = self.databases.remove(&id) {
                    self.aliases.remove(&original);
                    self.aliases.remove(&lower);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn info(id: i64, original: &str, lower: &str) -> Value {
        json!({"id":id,"db_name":{"O":original,"L":lower}})
    }

    #[test]
    fn names_follow_source_ids_and_all_schema_events() {
        let mut names = Names::default();
        names.insert(&info(10, "MiXeD_库", "mixed_库")).unwrap();
        // Excluded databases still participate in later cross-database DDL.
        let create = names
            .job(json!({"type":1,"schema_id":20,"schema_name":"other_é",
            "binlog":{"DBInfo":info(20,"Other_É","other_é")}}))
            .unwrap();
        assert_eq!(create["schema_name"], "Other_É");
        let rename = names
            .job(json!({"type":47,"schema_id":20,"schema_name":"other_é",
            "involving_schema_info":[{"database":"mixed_库"},{"database":"other_é"},
                {"database":"*"},{"database":""}]}))
            .unwrap();
        assert_eq!(rename["schema_name"], "Other_É");
        assert_eq!(rename["involving_schema_info"][0]["database"], "MiXeD_库");
        assert_eq!(rename["involving_schema_info"][1]["database"], "Other_É");
        assert_eq!(rename["involving_schema_info"][2]["database"], "*");
        let drop = names
            .job(json!({"type":2,"schema_id":10,"schema_name":"mixed_库",
            "binlog":{"DBInfo":info(10,"MiXeD_库","mixed_库")}}))
            .unwrap();
        assert_eq!(drop["schema_name"], "MiXeD_库");
        assert!(names.job(json!({"type":3,"schema_id":10})).is_err());
        names
            .job(json!({"type":1,"schema_id":30,
            "binlog":{"DBInfo":info(30,"MIXED_库","mixed_库")}}))
            .unwrap();
        assert_eq!(
            names.job(json!({"type":3,"schema_id":30})).unwrap()["schema_name"],
            "MIXED_库"
        );
    }

    #[test]
    fn flashback_to_resolves_only_the_retired_name_from_job_metadata() {
        let recovery = json!({"OldSchemaName":{"O":"Old_DB","L":"old_db"}});
        for args in [json!({"recover_info":recovery}), json!([recovery])] {
            let mut names = Names::default();
            let job = json!({"type":63,"schema_id":10,"raw_args":args,
                "binlog":{"DBInfo":info(10,"New_DB","new_db")},
                "involving_schema_info":[{"database":"new_db"},{"database":"old_db"}]});
            let mut restored = names.job(job).unwrap();
            assert_eq!(restored["schema_name"], "New_DB");
            assert_eq!(restored["involving_schema_info"][0]["database"], "New_DB");
            assert_eq!(restored["involving_schema_info"][1]["database"], "Old_DB");
            assert!(names.name("old_db").is_err());
            restored["involving_schema_info"][1]["database"] = json!("missing");
            assert!(names.job(restored).is_err());
        }
    }

    #[test]
    fn native_lower_name_is_authoritative_and_unknown_names_fail() {
        let mut names = Names::default();
        // TiCDC's CIStr lower value has no contextual final sigma.
        names.insert(&info(10, "ΟΣ", "οσ")).unwrap();
        assert_eq!(
            names.job(json!({"type":3,"schema_name":"οσ"})).unwrap()["schema_name"],
            "ΟΣ"
        );
        let error = names
            .job(json!({"type":3,"schema_id":99,"schema_name":"unknown"}))
            .unwrap_err();
        assert!(error.downcast_ref::<Fatal>().is_some());
        assert!(names.insert(&info(11, "ΟΣ", "οσ")).is_err());
        assert!(names.insert(&info(10, "Other", "other")).is_err());
    }
}
