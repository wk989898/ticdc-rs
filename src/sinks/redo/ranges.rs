//! Native redo SQL ranges. Delete and insert receipts commit with user data;
//! an acknowledged geometry remains evidence after split, merge or takeover.
pub(super) mod admission;
mod input;
mod rpc;
use input::Input;
pub(super) mod window;
use super::{
    apply,
    archive::{Meta, Reader},
    codec::Record,
};
use crate::{
    presence::Authority,
    source::{layout, Span},
};
use anyhow::{ensure, Context, Result};
pub(crate) use rpc::Service;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Connection, MySqlConnection};
use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, File},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::watch;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Phase {
    Delete,
    Insert,
}

pub(crate) fn feed(owner: &str, archive: &str) -> String {
    format!("{owner}/replay/{archive}")
}
pub(crate) fn role_prefix(owner: &str) -> String {
    format!("{owner}/replay-span/")
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Shape {
    pub(super) table: i64,
    pub(super) replica: String,
    pub(super) span: Option<Span>,
}
impl Shape {
    pub(super) fn id(&self) -> Result<String> {
        Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(self)?)))
    }
    fn legacy() -> Self {
        Self {
            table: 0,
            replica: "legacy".into(),
            span: None,
        }
    }
    fn accepts(&self, record: &Record) -> Result<bool> {
        let ext = record.row_identity()?;
        let key = ext
            .as_ref()
            .map(|e| e.row_key(record))
            .transpose()?
            .flatten();
        let Some(key) = key else {
            return Ok(self.span.is_none());
        };
        Ok(self.span.as_ref().is_some_and(|s| s.contains(key))
            && ext
                .as_ref()
                .and_then(|e| e.schema.as_ref())
                .and_then(|s| s["id"].as_i64())
                == Some(self.table))
    }
}

#[derive(Clone)]
struct Progress {
    span: Option<Span>,
    done: u64,
    deleted: u64,
}
// Keep the previous per-receipt implementation as an independent test oracle.
#[cfg(test)]
include!("ranges/ranges_inline_tests.rs");

// Decode one immutable row identity per receipt scan. Every receipt and its
// phase boundary is still checked; nothing survives this call.
fn covered(saved: &[Progress], record: &Record, phase: Phase) -> Result<bool> {
    if saved.is_empty() {
        return Ok(false);
    }
    let extension = record.row_identity()?;
    let key = extension
        .as_ref()
        .map(|extension| extension.row_key(record))
        .transpose()?
        .flatten()
        .map(crate::codec::comparable);
    for progress in saved {
        let matches = match (&progress.span, &key) {
            (Some(span), Some(key)) => span.start <= *key && *key < span.end,
            (None, None) => true,
            _ => false,
        };
        if matches
            && match phase {
                Phase::Delete => progress.deleted.max(progress.done),
                Phase::Insert => progress.done,
            } >= record.ts()?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

type Receipt = (i64, Vec<u8>, Vec<u8>, u64, u64);
async fn progress(down: &mut MySqlConnection, namespace: &str) -> Result<Vec<Progress>> {
    let rows:Vec<Receipt>=sqlx::query_as("SELECT table_id,start_key,end_key,ts,deleted_ts FROM tidb_cdc.redo_range_progress WHERE feed=?")
        .bind(namespace).fetch_all(down).await?;
    rows.into_iter()
        .map(|(table_id, start, end, done, deleted)| {
            ensure!(
                done <= deleted && (table_id == 0 || start < end),
                "invalid redo range receipt"
            );
            Ok(Progress {
                span: (table_id != 0).then_some(Span {
                    table_id,
                    start,
                    end,
                }),
                done,
                deleted,
            })
        })
        .collect()
}

pub(super) const FRAME_LIMIT: usize = super::codec::MAX_RECORD + 8;
pub(super) fn packet(writer: &mut impl Write, bytes: &[u8]) -> Result<()> {
    ensure!(bytes.len() <= FRAME_LIMIT, "redo range frame exceeds limit");
    writer.write_all(&(bytes.len() as u32).to_be_bytes())?;
    writer.write_all(bytes)?;
    Ok(())
}
pub(super) fn next_packet(reader: &mut impl Read) -> Result<Option<Vec<u8>>> {
    let mut length = [0; 4];
    let first = reader.read(&mut length[..1])?;
    if first == 0 {
        return Ok(None);
    }
    reader.read_exact(&mut length[1..])?;
    let length = u32::from_be_bytes(length) as usize;
    ensure!(
        length > 0 && length <= FRAME_LIMIT,
        "invalid redo range frame size"
    );
    let mut bytes = vec![0; length];
    reader.read_exact(&mut bytes)?;
    Ok(Some(bytes))
}
fn decode(bytes: &[u8]) -> Result<(i64, Record)> {
    ensure!(bytes.len() > 8, "truncated redo range row");
    let seq = i64::from_be_bytes(bytes[..8].try_into()?);
    ensure!(seq > 0, "invalid redo range sequence");
    Ok((seq, Record::decode(&bytes[8..])?))
}

struct Spool {
    root: PathBuf,
    size: u64,
    quota: u64,
    indexed: bool,
    groups: BTreeMap<String, (Shape, File)>,
}
impl Spool {
    fn new(quota: u64) -> Result<Self> {
        Self::within(&std::env::temp_dir(), quota)
    }
    fn for_replay(quota: u64, local: bool) -> Result<Self> {
        let mut spool = Self::new(quota)?;
        // Local replay retains exact sequence membership; the immutable
        // native bodies remain in the source archive until acknowledgement.
        spool.indexed = local;
        Ok(spool)
    }
    fn input<'a>(
        &self,
        path: &Path,
        reader: &'a mut Reader,
        ts: u64,
        bytes: usize,
    ) -> Result<Input<'a>> {
        if self.indexed {
            Input::archive(path, reader, ts, bytes)
        } else {
            Input::file(path)
        }
    }
    fn within(directory: &Path, quota: u64) -> Result<Self> {
        fs::create_dir_all(directory)?;
        let root = directory.join(format!(
            "ticdc-rs-redo-ranges-{}",
            super::archive::unique_id()?
        ));
        fs::create_dir(&root)?;
        Ok(Self {
            root,
            size: 0,
            quota,
            indexed: false,
            groups: BTreeMap::new(),
        })
    }
    fn push(&mut self, shape: Shape, seq: i64, record: &Record) -> Result<()> {
        let id = shape.id()?;
        if !self.groups.contains_key(&id) {
            self.groups.insert(
                id.clone(),
                (shape, super::archive::secure_file(&self.root.join(&id))?),
            );
        }
        let mut bytes = seq.to_be_bytes().to_vec();
        if !self.indexed {
            bytes.extend(record.encode()?);
        }
        self.size = self
            .size
            .checked_add(bytes.len() as u64 + 4)
            .context("redo replay spool size overflow")?;
        ensure!(
            self.size <= self.quota,
            "redo replay spool exceeds sorter disk quota"
        );
        packet(&mut self.groups.get_mut(&id).unwrap().1, &bytes)
    }
}
impl Drop for Spool {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn apply_file(
    down: &mut MySqlConnection,
    meta: &Meta,
    shape: &Shape,
    root: u64,
    ts: u64,
    phase: Phase,
    path: &Path,
    authority: Option<&Authority>,
    root_token: Option<(&str, &str, &admission::Probes)>,
    validated: &mut HashSet<String>,
    batch: &mut apply::Rows,
) -> Result<u64> {
    apply_input(
        down,
        meta,
        shape,
        root,
        ts,
        phase,
        Input::file(path)?,
        authority,
        root_token,
        validated,
        batch,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn apply_input(
    down: &mut MySqlConnection,
    meta: &Meta,
    shape: &Shape,
    root: u64,
    ts: u64,
    phase: Phase,
    mut input: Input<'_>,
    authority: Option<&Authority>,
    root_token: Option<(&str, &str, &admission::Probes)>,
    validated: &mut HashSet<String>,
    batch: &mut apply::Rows,
) -> Result<u64> {
    let namespace = feed(
        meta.capture["owner"]
            .as_str()
            .context("redo replay owner absent")?,
        &meta.id,
    );
    let id = shape.id()?;
    let physical = shape.span.as_ref().map_or(0, |s| s.table_id);
    let start = shape.span.as_ref().map_or(&[][..], |s| s.start.as_slice());
    let end = shape.span.as_ref().map_or(&[][..], |s| s.end.as_slice());
    // Membership rows are shared by all ranges of a table. Register and
    // validate them before opening the data transaction, so a blocked range
    // cannot hold that shared metadata lock against independent ranges.
    let earlier = progress(down, &namespace).await?;
    input.rewind()?;
    while let Some(record) = input.next().await? {
        if covered(&earlier, &record, phase)? {
            continue;
        }
        if let Some(schema) = record.row_identity()?.and_then(|ext| ext.schema) {
            let table = crate::codec::Table::from_value(&schema, "", "")?;
            if validated.insert(table.fingerprint.clone()) {
                crate::worker::track_table(down, &apply::feed(&meta.id), &table.db, &table.name)
                    .await?;
                crate::ddl::validate(down, &table).await?;
            }
        }
    }
    let mut tx = down.begin().await?;
    let actual: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=?")
        .bind(&meta.id)
        .fetch_one(&mut *tx)
        .await?;
    ensure!(actual >= root, "redo root checkpoint regressed");
    if actual >= ts {
        tx.commit().await?;
        return Ok(0);
    }
    sqlx::query("INSERT IGNORE INTO tidb_cdc.redo_range_progress VALUES(?,?,?,?,?,?,?)")
        .bind(&namespace)
        .bind(&id)
        .bind(physical)
        .bind(start)
        .bind(end)
        .bind(actual)
        .bind(actual)
        .execute(&mut *tx)
        .await?;
    let saved:Receipt=sqlx::query_as("SELECT table_id,start_key,end_key,ts,deleted_ts FROM tidb_cdc.redo_range_progress WHERE feed=? AND span=? FOR UPDATE").bind(&namespace).bind(&id).fetch_one(&mut *tx).await?;
    ensure!(
        saved.0 == physical && saved.1 == start && saved.2 == end && saved.3 <= saved.4,
        "redo range geometry or progress changed"
    );
    if match phase {
        Phase::Delete => saved.4,
        Phase::Insert => saved.3,
    } >= ts
    {
        tx.commit().await?;
        return Ok(0);
    }
    if phase == Phase::Insert {
        ensure!(
            saved.4 >= ts,
            "redo inserts precede the complete delete phase"
        );
    }
    let acknowledged = progress(&mut tx, &namespace).await?;
    input.rewind()?;
    let mut count = 0;
    while let Some(record) = input.next().await? {
        ensure!(
            record.kind()? == 1 && record.ts()? == ts && shape.accepts(&record)?,
            "redo range contains a different row or timestamp"
        );
        if covered(&acknowledged, &record, phase)? {
            continue;
        }
        batch
            .write(&mut tx, &record, validated, &apply::feed(&meta.id))
            .await?;
        count += 1;
    }
    batch.flush(&mut tx).await?;
    let sql = if phase == Phase::Delete {
        "UPDATE tidb_cdc.redo_range_progress SET deleted_ts=? WHERE feed=? AND span=?"
    } else {
        "UPDATE tidb_cdc.redo_range_progress SET ts=? WHERE feed=? AND span=?"
    };
    sqlx::query(sql)
        .bind(ts)
        .bind(&namespace)
        .bind(&id)
        .execute(&mut *tx)
        .await?;
    if let Some(authority) = authority {
        authority.check().await?;
    }
    if let Some((token, url, probes)) = root_token {
        // Observe the probe generation after preparing this transaction.
        // Admission's earlier proof cannot authorize a later precommit check.
        probes.alive(&mut tx, token, url).await?;
    }
    if phase == Phase::Insert && count != 0 {
        crate::synced_status::record(&mut tx, &apply::feed(&meta.id), &format!("range/{id}"), ts)
            .await?;
    }
    tx.commit().await?;
    Ok(count)
}

fn root_shape(record: &Record) -> Result<Shape> {
    let ext = record.row_identity()?;
    let Some(ext) = ext else {
        return Ok(Shape::legacy());
    };
    let Some(key) = ext.row_key(record)? else {
        return Ok(Shape::legacy());
    };
    let table = crate::codec::Table::from_value(
        ext.schema.as_ref().context("redo row schema absent")?,
        "",
        "",
    )?;
    let span = table
        .physical
        .iter()
        .zip(table.spans())
        .find(|(_, (start, end))| {
            let key = crate::codec::comparable(key);
            *start <= key && key < *end
        })
        .map(|(table_id, (start, end))| Span {
            table_id: *table_id,
            start,
            end,
        })
        .context("redo source key is outside its schema")?;
    Ok(Shape {
        table: table.id,
        replica: "root".into(),
        span: Some(span),
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn rows(
    reader: &mut Reader,
    down: &mut MySqlConnection,
    meta: &Meta,
    root: u64,
    ts: u64,
    end: Option<i64>,
    options: apply::Options,
    stop: &watch::Receiver<bool>,
    authority: Option<&Authority>,
    downstream: &str,
    validated: &mut HashSet<String>,
) -> Result<bool> {
    let Some(owner) = meta.capture["owner"].as_str() else {
        return Ok(false);
    };
    let namespace = feed(owner, &meta.id);
    let (mut plan, mut revision) = if let Some(authority) = authority {
        layout::Plan::load(authority, &namespace).await?
    } else {
        (layout::Plan::default(), 0)
    };
    if revision == 0 && progress(down, &namespace).await?.is_empty() {
        return Ok(false);
    }
    // The marker commits before any assignment can start a range transaction.
    // It also fences standalone replay if the very first range is still
    // uncommitted when the coordinator dies. Its baseline covers no new rows.
    sqlx::query(
        "INSERT IGNORE INTO tidb_cdc.redo_range_progress VALUES(?,'enabled',0,X'',X'',?,?)",
    )
    .bind(&namespace)
    .bind(root)
    .bind(root)
    .execute(&mut *down)
    .await?;
    sqlx::query(
        "INSERT IGNORE INTO tidb_cdc.redo_range_progress VALUES(?,'admitted-v1',0,X'',X'',?,?)",
    )
    .bind(&namespace)
    .bind(root)
    .bind(root)
    .execute(&mut *down)
    .await?;
    if let Some(end) = end {
        let pending: Option<(u64, i64, i64)> = sqlx::query_as(
            "SELECT ts,seq,CAST(done AS SIGNED) FROM tidb_cdc.redo_pending WHERE id=?",
        )
        .bind(&meta.id)
        .fetch_optional(&mut *down)
        .await?;
        if let Some((saved, seq, done)) = pending {
            ensure!(
                saved == ts && seq >= end && (seq > end || done == 1),
                "invalid redo mixed-row progress"
            );
            // Central replay may have staged this prefix before SQL ranges
            // were enabled. Its atomic marker already proves every row done.
            reader.check()?;
            return Ok(true);
        }
    }
    if let Some(authority) = authority {
        let captures = authority.captures().await?;
        ensure!(!captures.is_empty(), "redo replay has no live capture");
        let mut changed = false;
        for span in plan.tables.values_mut().flat_map(|l| &mut l.spans) {
            if !captures.iter().any(|(id, _)| id == &span.capture) {
                let hash = Sha256::digest(span.id.as_bytes());
                let index = u64::from_be_bytes(hash[..8].try_into()?) as usize % captures.len();
                span.capture = captures[index].0.clone();
                changed = true;
            }
        }
        if changed {
            revision = plan.commit(authority, &namespace, revision).await?;
        }
    }
    let mut spool = Spool::for_replay(options.disk_bytes, authority.is_none())?;
    let mut after = 0;
    loop {
        if *stop.borrow() {
            return Err(crate::worker::Stopped.into());
        }
        let batch = reader.batch(ts, after, options.bytes).await?;
        if batch.is_empty() {
            break;
        }
        after = batch.last().unwrap().0;
        let mut finished = false;
        for (seq, record) in batch {
            if end.is_some_and(|end| seq > end) {
                finished = true;
                break;
            }
            ensure!(record.kind()? == 1, "redo row prefix contains DDL");
            let mut shape = root_shape(&record)?;
            let extension = record.row_identity()?;
            if let Some(key) = extension
                .as_ref()
                .map(|e| e.row_key(&record))
                .transpose()?
                .flatten()
            {
                if let Some(replica) = plan
                    .tables
                    .get(&shape.table)
                    .and_then(|l| l.spans.iter().find(|r| r.span.contains(key)))
                {
                    shape = Shape {
                        table: shape.table,
                        replica: replica.id.clone(),
                        span: Some(replica.span.clone()),
                    };
                }
            }
            spool.push(shape, seq, &record)?;
        }
        if finished {
            break;
        }
    }
    for (_, file) in spool.groups.values_mut() {
        file.flush()?;
    }
    // The shape, layout and target are fixed for this TSO. Retain each
    // prepared client through its two phases; the receiver still verifies
    // the Actor and fresh SQL-root witness on every RPC. The map is dropped
    // on completion or error, before another TSO or replay attempt starts.
    let mut clients = BTreeMap::<String, Arc<rpc::Client>>::new();
    for phase in [Phase::Delete, Phase::Insert] {
        let mut tasks = tokio::task::JoinSet::new();
        let mut local = Vec::new();
        for (id, (shape, _)) in &spool.groups {
            let path = spool.root.join(id);
            let remote = plan.tables.get(&shape.table).and_then(|l| {
                l.spans
                    .iter()
                    .find(|r| r.id == shape.replica && Some(&r.span) == shape.span.as_ref())
            });
            if let (Some(replica), Some(authority)) = (remote, authority) {
                let client = match clients.get(id) {
                    Some(client) => client.clone(),
                    None => {
                        let client = Arc::new(
                            rpc::Client::new(
                                authority,
                                meta,
                                replica,
                                shape.clone(),
                                revision,
                                downstream,
                            )
                            .await?,
                        );
                        clients.insert(id.clone(), client.clone());
                        client
                    }
                };
                let stop = stop.clone();
                let token = admission::token(down, &meta.id).await?;
                tasks.spawn(async move { client.apply(root, ts, phase, &path, stop, token).await });
            } else {
                local.push((shape, path));
            }
        }
        for (shape, path) in local {
            let mut batch =
                apply::Rows::new(downstream, options.bytes / 32, phase == Phase::Delete)?;
            let input = spool.input(&path, reader, ts, options.bytes)?;
            apply_input(
                down, meta, shape, root, ts, phase, input, authority, None, validated, &mut batch,
            )
            .await?;
        }
        let mut stopped = stop.clone();
        loop {
            tokio::select! {
                result=tasks.join_next()=>match result {Some(result)=>{result??;},None=>break},
                _=stopped.changed()=>return Err(crate::worker::Stopped.into()),
            }
        }
        reader.check()?;
    }
    Ok(true)
}

#[cfg(test)]
#[path = "ranges/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "ranges/identity_test.rs"]
mod identity_test;
