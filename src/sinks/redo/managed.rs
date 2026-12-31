//! Managed redo configuration and archive-backed control-plane observations.
use super::{
    apply,
    archive::{Meta, Reader},
    remote::Location,
};
use crate::{source::Pd, worker};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{Connection, Executor, MySqlConnection};
use std::{
    fs::{File, OpenOptions},
    path::Path,
    sync::Mutex,
    time::Duration,
};

fn none() -> String {
    "none".into()
}
fn quota() -> u64 {
    10 << 30
}
fn concurrency() -> i64 {
    1
}
fn single(value: &i64) -> bool {
    *value == 1
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Consistent {
    #[serde(default = "none")]
    pub level: String,
    #[serde(default)]
    pub storage: String,
    #[serde(default = "quota", rename = "disk-quota-bytes")]
    pub disk_quota_bytes: u64,
    #[serde(default, skip_serializing_if = "super::Compression::is_none")]
    pub compression: super::Compression,
    #[serde(
        default = "concurrency",
        rename = "flush-concurrency",
        skip_serializing_if = "single"
    )]
    pub flush_concurrency: i64,
    #[serde(
        default,
        rename = "retention-seconds",
        skip_serializing_if = "Option::is_none"
    )]
    pub retention_seconds: Option<u64>,
}
impl Consistent {
    pub fn enabled(&self) -> Result<bool> {
        ensure!(
            matches!(self.level.as_str(), "none" | "eventual"),
            "consistent.level must be none or eventual"
        );
        if self.level == "none" {
            ensure!(
                self.storage.is_empty(),
                "consistent.storage requires level=eventual"
            );
            ensure!(
                self.retention_seconds.is_none(),
                "consistent.retention-seconds requires level=eventual"
            );
            return Ok(false);
        }
        Location::parse(&self.storage)?;
        ensure!(
            (1 << 20..=1 << 40).contains(&self.disk_quota_bytes),
            "redo disk quota must be 1 MiB..1 TiB"
        );
        Ok(true)
    }
    pub fn location(&self, controller: &str, id: &str, generation: &str) -> Result<Location> {
        Location::parse(&self.storage)?.child(&[controller, id, generation])
    }
}
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicaConfig {
    #[serde(default)]
    pub integrity: Option<crate::integrity::Spec>,
    #[serde(default, alias = "force-replicate")]
    pub force_replicate: Option<bool>,
    #[serde(default)]
    pub consistent: Option<Consistent>,
}
impl ReplicaConfig {
    pub fn redo(&self) -> Result<Option<Consistent>> {
        self.consistent
            .as_ref()
            .map(|spec| {
                Ok(if spec.enabled()? {
                    Some(spec.clone())
                } else {
                    None
                })
            })
            .transpose()
            .map(Option::flatten)
    }
}
#[derive(Default)]
pub struct Delivery(Mutex<Value>);
impl Delivery {
    pub fn snapshot(&self) -> Value {
        self.0.lock().unwrap().clone()
    }
    pub fn bind(&self, archive: &str, checkpoint: u64) {
        *self.0.lock().unwrap() = json!({"state":"initializing","archive_id":archive,"checkpoint_tso":checkpoint,"last_synced_tso":0,"error":null});
    }
    pub fn acknowledged(&self, checkpoint: u64, last: u64) {
        let mut value = self.0.lock().unwrap();
        if value.is_null() {
            *value = json!({});
        }
        value["checkpoint_tso"] = json!(checkpoint);
        value["last_synced_tso"] = json!(last.max(value["last_synced_tso"].as_u64().unwrap_or(0)));
    }
    pub fn result(&self, result: &Result<u64>) {
        let mut value = self.0.lock().unwrap();
        if value.is_null() {
            *value = json!({});
        }
        match result {
            Ok(ts) => {
                value["state"] = json!("normal");
                value["checkpoint_tso"] = json!(ts);
                value["error"] = Value::Null;
            }
            Err(error) => {
                value["state"] = json!("retrying");
                value["error"] = json!(format!("{error:#}"));
            }
        }
    }
}
pub async fn meta(location: &Location, owner: &str) -> Result<Option<Meta>> {
    if location.s3 {
        let Some(meta) = location
            .client()
            .await?
            .root()
            .await?
            .and_then(|root| root.meta)
        else {
            return Ok(None);
        };
        ensure!(
            meta.capture["owner"].as_str() == Some(owner),
            "redo archive belongs to a different managed changefeed"
        );
        return Ok(Some(meta));
    }
    let root = &location.root;
    if !root.join("archive.sqlite").is_file() {
        return Ok(None);
    }
    let mut reader = Reader::open(root).await?;
    let meta = match reader.meta().await {
        Ok(meta) => meta,
        Err(error)
            if error.downcast_ref::<sqlx::Error>().is_some_and(|e| {
                matches!(e, sqlx::Error::RowNotFound)
                    || e.as_database_error()
                        .is_some_and(|e| e.message() == "no such table: state")
            }) =>
        {
            return Ok(None)
        }
        Err(error) => return Err(error),
    };
    ensure!(
        meta.capture["owner"].as_str() == Some(owner),
        "redo archive belongs to a different managed changefeed"
    );
    Ok(Some(meta))
}
pub async fn gc_meta(location: &Location, owner: &str) -> Result<Option<Meta>> {
    if location.s3 {
        if let Some(meta) = super::archive::cached_meta(location).await? {
            ensure!(
                meta.capture["owner"].as_str() == Some(owner),
                "cached S3 redo belongs to another changefeed"
            );
            return Ok(Some(meta));
        }
    }
    meta(location, owner).await
}
pub fn gc(meta: &Meta, cluster: u64) -> Result<(String, u64)> {
    ensure!(
        meta.capture["cluster_id"].as_u64() == Some(cluster),
        "redo source cluster changed"
    );
    Ok((
        format!("{cluster}:redo:{}", meta.id),
        meta.capture["source_ts"]
            .as_u64()
            .context("missing redo source watermark")?,
    ))
}
pub fn status(meta: &Meta) -> Value {
    let tables=meta.capture["catalog"]["tables"].as_array().into_iter().flatten().map(|member| {
        let schema=&member["schema"];
        json!({"table":format!("{}.{}",schema["db_name"].as_str().unwrap_or(""),schema["table_name"].as_str().unwrap_or("")),"table_id":schema["id"].as_i64().unwrap_or(0),"present":schema["absent"]!=true})
    }).collect::<Vec<_>>();
    json!({"archive_id":meta.id,"checkpoint_tso":meta.checkpoint,"resolved_tso":meta.resolved,"retained_from_tso":meta.floor(),"snapshot_tso":meta.capture["baseline"],"snapshot_done":meta.capture["snapshot_done"]==true,"rows_copied":meta.capture["copied"],"tables":tables})
}
async fn capture_lock(root: &Path, authority: Option<&crate::presence::Authority>) -> Result<File> {
    std::fs::create_dir_all(root)?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join("capture.lock"))?;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(authority) = authority {
                authority.check().await?;
            }
            match lock.try_lock() {
                Ok(()) => return Ok::<_, anyhow::Error>(()),
                Err(std::fs::TryLockError::WouldBlock) => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
    })
    .await
    .context("redo capture is still active")??;
    Ok(lock)
}
/// Called after drain has fenced the applier. A partial DDL or range
/// receipt cannot be represented by a single checkpoint on a new target.
pub(crate) async fn verify_handoff(location: &Location, owner: &str, url: &str) -> Result<()> {
    let Some(meta) = meta(location, owner).await? else {
        return Ok(());
    };
    let mut down = crate::sql_sink::connect(url).await?;
    let pending: Option<u64> =
        sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_pending WHERE id=?")
            .bind(&meta.id)
            .fetch_optional(&mut down)
            .await?;
    ensure!(
        pending.is_none(),
        "cannot switch redo while a DDL is pending"
    );
    let checkpoint: Option<u64> =
        sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=?")
            .bind(&meta.id)
            .fetch_optional(&mut down)
            .await?;
    let partial: Option<u64> =
        sqlx::query_scalar("SELECT MAX(deleted_ts) FROM tidb_cdc.redo_range_progress WHERE feed=?")
            .bind(super::ranges::feed(owner, &meta.id))
            .fetch_one(&mut down)
            .await?;
    ensure!(checkpoint.unwrap_or(0).max(partial.unwrap_or(0)) <= meta.checkpoint,
        "redo SQL progress is ahead of the archive checkpoint; resume and pause after it catches up");
    down.close().await?;
    Ok(())
}

/// Stop residual delivery only while the capture lock proves no active worker
/// can reconnect. The SQL session lock also covers implicit DDL commits.
pub async fn drain(
    location: &Location,
    owner: &str,
    url: &str,
    remove: bool,
    authority: Option<&crate::presence::Authority>,
) -> Result<()> {
    if let Some(authority) = authority {
        authority.check().await?;
    }
    if meta(location, owner).await?.is_none() {
        return Ok(());
    }
    let root = &location.root;
    // Assignment revocation reaches a remote maintainer asynchronously. Wait
    // for its actual lock release, then observe its final published prefix.
    let lock = capture_lock(root, authority).await?;
    let Some(meta) = meta(location, owner).await? else {
        return Ok(());
    };
    let lease = if location.s3 {
        let cached = std::fs::read_to_string(root.join("writer.session")).ok();
        Some(location.client().await?.claim(cached.as_deref()).await?)
    } else {
        None
    };
    let result = reclaim(&meta, url, remove, authority).await;
    if let Some(lease) = lease {
        lease.close().await?;
    }
    drop(lock);
    result
}
/// Fence both SQL roles using the stable manifest feed/generation identity.
pub(crate) async fn fence_sessions(
    down: &mut MySqlConnection,
    authority: &crate::presence::Authority,
    feed: &str,
    source: u64,
) -> Result<()> {
    // Drain old handlers before claiming their data lock. A handler may hold
    // both roles on its one connection while cleaning metadata.
    crate::sql_session::claim(
        down,
        Some(authority),
        &crate::sql_session::Role::Control.key(feed),
        Some(source),
    )
    .await?;
    crate::sql_session::claim(down, Some(authority), feed, Some(source)).await?;
    fence_ranges(down, authority, feed, source).await
}
pub(super) async fn fence_ranges(
    down: &mut MySqlConnection,
    authority: &crate::presence::Authority,
    feed: &str,
    source: u64,
) -> Result<()> {
    let prefix = super::ranges::role_prefix(feed);
    let roles: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT CAST(feed AS CHAR) FROM tidb_cdc.worker_connections WHERE LEFT(feed,?)=?",
    )
    .bind(prefix.len() as u64)
    .bind(prefix)
    .fetch_all(&mut *down)
    .await?;
    for role in roles {
        let mut admission = authority.admit(&role).await?;
        let result = async {
            let fence = admission
                .authority
                .assign(&role, b"{\"guard\":true}".to_vec(), &authority.capture_id)
                .await?;
            crate::sql_session::claim(down, Some(&fence), &role, Some(source)).await?;
            crate::sql_session::release(down, &role).await
        }
        .await;
        admission.close().await;
        result?;
    }
    Ok(())
}

pub(super) async fn reclaim(
    meta: &Meta,
    url: &str,
    remove: bool,
    authority: Option<&crate::presence::Authority>,
) -> Result<()> {
    if meta.capture["snapshot"] == true && meta.capture["snapshot_done"] != true {
        return Ok(());
    }
    let mut down = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        crate::sql_sink::connect(url),
    )
    .await??;

    crate::configure_session(&mut down).await?;
    if let Some(authority) = authority {
        fence_sessions(
            &mut down,
            authority,
            apply::session_feed(meta)?,
            apply::source_cluster(meta)?,
        )
        .await?;
    }
    let name = format!("ticdc-redo-{}", meta.id);
    let mut held = false;
    for _ in 0..100 {
        let locked: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?,0)")
            .bind(&name)
            .fetch_one(&mut down)
            .await?;
        if locked == Some(1) {
            held = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    ensure!(held, "previous redo SQL session is still running");
    worker::cancel_stale_ddl(&mut down, &apply::feed(&meta.id), authority).await?;
    if remove {
        worker::metadata(&mut down).await?;
        let mut tx = down.begin().await?;
        for table in [
            "redo_pending",
            "redo_checkpoints",
            "redo_targets",
            "redo_syncpoints",
            "redo_syncpoint_resets",
            "redo_range_roots",
        ] {
            let exists: i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='tidb_cdc' AND table_name=?").bind(table).fetch_one(&mut *tx).await?;
            if exists != 0 {
                sqlx::query(&format!("DELETE FROM tidb_cdc.{table} WHERE id=?"))
                    .bind(&meta.id)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        sqlx::query("DELETE FROM tidb_cdc.redo_range_progress WHERE feed=?")
            .bind(super::ranges::feed(apply::session_feed(meta)?, &meta.id))
            .execute(&mut *tx)
            .await?;
        crate::syncpoint::retire_pending(&mut tx, apply::session_feed(meta)?, u64::MAX).await?;
        for table in ["table_owners", "table_members", "synced_status"] {
            sqlx::query(&format!("DELETE FROM tidb_cdc.{table} WHERE feed=?"))
                .bind(apply::feed(&meta.id))
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        let prefix = format!("redo_{}_", &meta.id.replace('-', "")[..16]);
        let names: Vec<String>=sqlx::query_scalar("SELECT table_name FROM information_schema.tables WHERE table_schema='tidb_cdc' AND LEFT(table_name,?)=?").bind(prefix.len() as u64).bind(prefix).fetch_all(&mut down).await?;
        for name in names {
            down.execute(format!("DROP TABLE tidb_cdc.{}", crate::codec::quote(&name)).as_str())
                .await?;
        }
    }
    down.close().await?;
    Ok(())
}
pub async fn release(location: &Location, owner: &str, pd: &mut Pd) -> Result<()> {
    if let Some(meta) = meta(location, owner).await? {
        let (feed, _) = gc(&meta, pd.cluster_id)?;
        pd.release(&feed).await?;
    }
    Ok(())
}

pub use super::archive::unique_id;

#[cfg(test)]
mod tests {
    use super::super::archive;
    use super::*;
    use std::path::PathBuf;
    #[tokio::test]
    async fn draining_waits_for_capture_release_and_keeps_the_lock_exclusive() {
        let root = std::env::temp_dir().join(format!("redo-drain-lock-{}", unique_id().unwrap()));
        let capture = capture_lock(&root, None).await.unwrap();
        let draining = root.clone();
        let mut waiter = tokio::spawn(async move { capture_lock(&draining, None).await });
        assert!(tokio::time::timeout(Duration::from_millis(50), &mut waiter)
            .await
            .is_err());
        drop(capture);
        let drain = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let other = OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.join("capture.lock"))
            .unwrap();
        assert!(matches!(
            other.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        drop(drain);
        other.try_lock().unwrap();
        drop(other);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn config_requires_explicit_supported_consistency_and_scopes_archive_generations() {
        let spec: Consistent =
            serde_json::from_value(json!({"level":"eventual","storage":"file:///tmp/redo%20root"}))
                .unwrap();
        assert!(spec.enabled().unwrap());
        assert_eq!(spec.disk_quota_bytes, 10 << 30);
        assert_ne!(
            spec.location("controller", "feed", "generation-a")
                .unwrap()
                .root,
            spec.location("controller", "feed", "generation-b")
                .unwrap()
                .root
        );
        assert_eq!(
            spec.location("controller", "feed", "generation-a")
                .unwrap()
                .root,
            PathBuf::from("/tmp/redo root/controller/feed/generation-a")
        );
        for uri in [
            "gs://bucket/path",
            "gcs://bucket/path",
            "azblob://container/path",
            "azure://container/path",
        ] {
            let remote =
                serde_json::from_value::<Consistent>(json!({"level":"eventual","storage":uri}))
                    .unwrap();
            assert!(remote.enabled().unwrap());
            assert!(
                remote
                    .location("controller", "feed", "generation")
                    .unwrap()
                    .s3
            );
        }
        for value in [
            json!({"level":"strict"}),
            json!({"level":"eventual","storage":"gcs:///path"}),
            json!({"level":"eventual","storage":"file:///tmp","disk-quota-bytes":1}),
            json!({"level":"none","storage":"file:///tmp"}),
            json!({"level":"none","retention-seconds":0}),
        ] {
            assert!(serde_json::from_value::<Consistent>(value)
                .unwrap()
                .enabled()
                .is_err());
        }
        assert!(serde_json::from_value::<Consistent>(
            json!({"level":"eventual","storage":"file:///tmp","flush-interval":100})
        )
        .is_err());
        assert!(ReplicaConfig::default().redo().unwrap().is_none());
    }
    #[tokio::test]
    async fn managed_metadata_is_owned_and_protects_the_snapshot_baseline_before_publication() {
        let root =
            std::env::temp_dir().join(format!("ticdc-rs-managed-redo-{}", unique_id().unwrap()));
        let state = json!({"owner":"controller/feed/generation","cluster_id":7,"source_ts":100,"baseline":100,"snapshot":true,"snapshot_done":false,"copied":5,"catalog":{"tables":[{"schema":{"db_name":"db","table_name":"new","id":11}}]},"reservations":[["db","old"]]});
        let writer = archive::Writer::open(&root, Some(Meta::new(97, state).unwrap()), 10 << 20)
            .await
            .unwrap();
        assert!(meta(&Location::file(&root).unwrap(), "another-owner")
            .await
            .is_err());
        let saved = meta(
            &Location::file(&root).unwrap(),
            "controller/feed/generation",
        )
        .await
        .unwrap()
        .unwrap();
        let (feed, ts) = gc(&saved, 7).unwrap();
        assert_eq!(ts, 100);
        assert!(feed.starts_with("7:redo:"));
        assert!(gc(&saved, 8).is_err());
        assert_eq!(status(&saved)["resolved_tso"], 97);
        assert_eq!(status(&saved)["rows_copied"], 5);
        assert_eq!(status(&saved)["tables"][0]["table"], "db.new");
        assert!(drain(
            &Location::file(&root).unwrap(),
            "controller/feed/generation",
            "mysql://root@127.0.0.1:1",
            false,
            None,
        )
        .await
        .is_err());
        drop(writer);
        // No SQL session can have run against an unpublished initial snapshot.
        drain(
            &Location::file(&root).unwrap(),
            "controller/feed/generation",
            "mysql://root@127.0.0.1:1",
            true,
            None,
        )
        .await
        .unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
}
