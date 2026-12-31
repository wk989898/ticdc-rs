//! Native redo SQL ranges. The root joins all deletes before inserts and
//! acknowledges the timestamp after all commits. Old receipts are read-only.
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
use crate::compat::collections::BTreeMap;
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
    collections::HashSet,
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
impl Progress {
    fn covers(&self, record: &Record, phase: Phase) -> Result<bool> {
        let ext = record.row_identity()?;
        let key = ext
            .as_ref()
            .map(|e| e.row_key(record))
            .transpose()?
            .flatten();
        let covers = match (&self.span, key) {
            (Some(span), Some(key)) => span.contains(key),
            (None, None) => true,
            _ => false,
        };
        Ok(covers
            && match phase {
                Phase::Delete => self.deleted.max(self.done),
                Phase::Insert => self.done,
            } >= record.ts()?)
    }
}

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
    ensure!(ts > root, "redo range is behind its acknowledged root");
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
    // Legacy receipts are immutable. Phase ordering is enforced by rows()
    // joining every delete before dispatching any insert.
    let acknowledged = earlier;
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
    if let Some(authority) = authority {
        authority.check().await?;
    }
    if let Some((token, url, probes)) = root_token {
        // Observe the probe generation after preparing this transaction.
        // Admission's earlier proof cannot authorize a later precommit check.
        probes.alive(&mut tx, token, url).await?;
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
mod tests {
    use super::*;
    use crate::{cdcpb::event::Row, codec::Table};

    pub(super) fn weak_row(handle: u64) -> Record {
        let schema = serde_json::from_str(include_str!(
            "../../../tests/fixtures/force-keyless-schema.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&schema, "test", "weak", true).unwrap();
        let mut key = table.prefix.clone();
        key.extend_from_slice(&(handle ^ (1 << 63)).to_be_bytes());
        Record::row(
            &table,
            &Row {
                key,
                value: vec![0],
                start_ts: 10,
                commit_ts: 20,
                op_type: 1,
                ..Default::default()
            },
            None,
        )
        .unwrap()
        .unwrap()
    }

    #[test]
    fn merge_preserves_distinct_delete_and_insert_receipts_for_identical_weak_rows() {
        let left = weak_row(10);
        let right = weak_row(20);
        assert_eq!(
            left.extension().unwrap().unwrap().values,
            right.extension().unwrap().unwrap().values
        );
        let whole = root_shape(&left).unwrap().span.unwrap();
        let boundary = crate::codec::comparable(
            right
                .extension()
                .unwrap()
                .unwrap()
                .source_key
                .as_ref()
                .unwrap(),
        );
        let deleted = Progress {
            span: Some(Span {
                end: boundary.clone(),
                ..whole.clone()
            }),
            done: 19,
            deleted: 20,
        };
        let inserted = Progress {
            span: Some(Span {
                start: boundary,
                ..whole
            }),
            done: 20,
            deleted: 20,
        };
        assert!(deleted.covers(&left, Phase::Delete).unwrap());
        assert!(!deleted.covers(&left, Phase::Insert).unwrap());
        assert!(!deleted.covers(&right, Phase::Delete).unwrap());
        assert!(inserted.covers(&right, Phase::Delete).unwrap());
        assert!(inserted.covers(&right, Phase::Insert).unwrap());
        assert!(!inserted.covers(&left, Phase::Insert).unwrap());
    }

    #[test]
    fn split_reuses_completed_geometry_but_does_not_cover_legacy_records() {
        let record = weak_row(10);
        let whole = root_shape(&record).unwrap();
        let receipt = Progress {
            span: whole.span.clone(),
            done: 20,
            deleted: 20,
        };
        assert!(receipt.covers(&record, Phase::Insert).unwrap());
        let ext = record.extension().unwrap().unwrap();
        let table =
            Table::from_value_mode(ext.schema.as_ref().unwrap(), "test", "weak", true).unwrap();
        let legacy = Record::from_values(
            &table,
            10,
            20,
            table.id,
            ext.values.as_deref(),
            None,
            None,
            None,
            None,
        )
        .unwrap();
        assert!(!receipt.covers(&legacy, Phase::Insert).unwrap());
        let legacy_receipt = Progress {
            span: None,
            done: 20,
            deleted: 20,
        };
        assert!(legacy_receipt.covers(&legacy, Phase::Insert).unwrap());
        assert!(!legacy_receipt.covers(&record, Phase::Insert).unwrap());
        assert!(whole.accepts(&record).unwrap());
        assert!(!whole.accepts(&legacy).unwrap());
    }

    fn old_covered(saved: &[Progress], record: &Record, phase: Phase) -> Result<bool> {
        for progress in saved {
            if progress.covers(record, phase)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn same_coverage(saved: &[Progress], record: &Record, phase: Phase) {
        let old = old_covered(saved, record, phase).map_err(|error| format!("{error:#}"));
        let new = covered(saved, record, phase).map_err(|error| format!("{error:#}"));
        assert_eq!(old, new);
    }

    #[test]
    fn receipt_scans_preserve_split_merge_legacy_and_phase_boundaries_in_every_order() {
        let left = weak_row(10);
        let right = weak_row(20);
        let whole = root_shape(&left).unwrap().span.unwrap();
        let extension = left.extension().unwrap().unwrap();
        let table =
            Table::from_value_mode(extension.schema.as_ref().unwrap(), "test", "weak", true)
                .unwrap();
        let legacy = Record::from_values(
            &table,
            10,
            20,
            table.id,
            extension.values.as_deref(),
            None,
            None,
            None,
            None,
        )
        .unwrap();
        let mut native = legacy.clone();
        if let super::super::msgpack::Value::Map(fields) = &mut native.value {
            fields.retain(|(key, _)| !matches!(key, super::super::msgpack::Value::String(name) if name == "_ticdc_rs"));
        }
        let boundary = crate::codec::comparable(
            right
                .extension()
                .unwrap()
                .unwrap()
                .source_key
                .as_ref()
                .unwrap(),
        );
        let geometries = [
            None,
            Some(whole.clone()),
            Some(Span {
                end: boundary.clone(),
                ..whole.clone()
            }),
            Some(Span {
                start: boundary,
                ..whole
            }),
        ];
        let receipts: Vec<_> = geometries
            .into_iter()
            .flat_map(|span| {
                [(0, 0), (19, 20), (20, 20), (21, 21)]
                    .into_iter()
                    .map(move |(done, deleted)| Progress {
                        span: span.clone(),
                        done,
                        deleted,
                    })
            })
            .collect();
        for record in [&left, &right, &legacy, &native] {
            for phase in [Phase::Delete, Phase::Insert] {
                same_coverage(&[], record, phase);
                for first in &receipts {
                    same_coverage(std::slice::from_ref(first), record, phase);
                    for second in &receipts {
                        same_coverage(&[first.clone(), second.clone()], record, phase);
                    }
                }
            }
        }
    }

    #[test]
    fn receipt_scans_still_validate_source_keys_even_when_receipts_are_older() {
        use super::super::msgpack::Value as M;
        let record = weak_row(10);
        let saved = [Progress {
            span: root_shape(&record).unwrap().span,
            done: 0,
            deleted: 0,
        }];
        let mut wrong = record.extension().unwrap().unwrap();
        let key = wrong.source_key.as_mut().unwrap();
        key[1..9].copy_from_slice(
            &((saved[0].span.as_ref().unwrap().table_id as u64 + 1) ^ (1 << 63)).to_be_bytes(),
        );
        let mut bad = record.clone();
        let M::Map(fields) = &mut bad.value else {
            panic!("expected map")
        };
        fields
            .iter_mut()
            .find(|(key, _)| matches!(key,M::String(name)if name=="_ticdc_rs"))
            .unwrap()
            .1 = M::String(serde_json::to_string(&wrong).unwrap());
        let malformed = Record {
            value: M::map([("_ticdc_rs", M::String("{".into()))]),
        };
        for bad in [&bad, &malformed] {
            for phase in [Phase::Delete, Phase::Insert] {
                same_coverage(&saved, bad, phase);
                assert!(covered(&saved, bad, phase).is_err());
                same_coverage(&[], bad, phase);
                assert!(!covered(&[], bad, phase).unwrap());
            }
        }
    }

    #[test]
    fn receipt_scans_keep_timestamp_errors_conditional_on_matching_geometry() {
        use super::super::msgpack::Value as M;
        let invalid = Record {
            value: M::map([
                ("type", M::UInt(1)),
                (
                    "row",
                    M::map([("row", M::map([("commit-ts", M::String("invalid".into()))]))]),
                ),
            ]),
        };
        let keyed = Progress {
            span: root_shape(&weak_row(10)).unwrap().span,
            done: 20,
            deleted: 20,
        };
        let legacy = Progress {
            span: None,
            done: 20,
            deleted: 20,
        };
        for phase in [Phase::Delete, Phase::Insert] {
            same_coverage(std::slice::from_ref(&keyed), &invalid, phase);
            assert!(!covered(std::slice::from_ref(&keyed), &invalid, phase).unwrap());
            same_coverage(std::slice::from_ref(&legacy), &invalid, phase);
            assert!(covered(std::slice::from_ref(&legacy), &invalid, phase).is_err());
        }
    }

    #[test]
    fn native_packets_reject_truncation_and_invalid_lengths() {
        let record = weak_row(10);
        let mut body = 1_i64.to_be_bytes().to_vec();
        body.extend(record.encode().unwrap());
        let mut bytes = Vec::new();
        packet(&mut bytes, &body).unwrap();
        let read = next_packet(&mut bytes.as_slice()).unwrap().unwrap();
        assert_eq!(
            decode(&read).unwrap().1.encode().unwrap(),
            record.encode().unwrap()
        );
        for length in [1, 3, bytes.len() - 1] {
            assert!(next_packet(&mut &bytes[..length]).is_err());
        }
        assert!(next_packet(&mut &[0, 0, 0, 0][..]).is_err());
        assert!(next_packet(&mut &((FRAME_LIMIT + 1) as u32).to_be_bytes()[..]).is_err());
        assert!(next_packet(&mut &[][..]).unwrap().is_none());
    }
}

#[cfg(test)]
mod identity_test {
    use super::*;
    use crate::redo::{codec, msgpack::Value as M};
    use std::time::Instant;

    pub(super) fn wide_record() -> Record {
        let mut schema: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/sql-batch-native.json"
        ))
        .unwrap();
        let schema = &mut schema["tables"]["pk"];
        let mut column = schema["cols"][1].clone();
        column["type"]["Tp"] = 252.into();
        column["type"]["Charset"] = "binary".into();
        column["type"]["Collate"] = "binary".into();
        column["type"]["Flen"] = (u32::MAX as u64).into();
        schema["cols"][1] = column;
        let table = crate::codec::Table::from_value(schema, "db", "items").unwrap();
        let values = vec![
            "1".into(),
            crate::codec::hex_literal(&vec![0xa5; 1 << 20]),
            "3".into(),
        ];
        let mut key = vec![b't'];
        key.extend(((table.id as u64) ^ (1 << 63)).to_be_bytes());
        key.extend(b"_r");
        key.extend((1u64 ^ (1 << 63)).to_be_bytes());
        let mut record = Record::from_values(
            &table,
            10,
            20,
            table.id,
            Some(&values),
            None,
            None,
            None,
            None,
        )
        .unwrap();
        let mut ext: serde_json::Value =
            serde_json::from_str(record.value.get("_ticdc_rs").text().unwrap()).unwrap();
        ext["source_key"] = serde_json::to_value(key).unwrap();
        let M::Map(fields) = &mut record.value else {
            panic!("record")
        };
        fields
            .iter_mut()
            .find(|(k, _)| matches!(k,M::String(s)if s=="_ticdc_rs"))
            .unwrap()
            .1 = M::String(ext.to_string());
        record
    }

    fn metadata_pass(record: &Record) {
        let shape = root_shape(record).unwrap();
        assert!(shape.accepts(record).unwrap());
        let saved = vec![Progress {
            span: shape.span.clone(),
            done: record.ts().unwrap(),
            deleted: record.ts().unwrap(),
        }];
        assert!(covered(&saved, record, Phase::Insert).unwrap());
        let members = [window::Member {
            ts: record.ts().unwrap(),
            rows: 1,
        }];
        let mut cursor = window::Cursor::new(record.ts().unwrap() - 1, &members).unwrap();
        assert!(!cursor.accept(1, record, &shape).unwrap());
        cursor.finish().unwrap();
    }

    #[test]
    fn row_identity_preserves_schema_and_key_without_rendering_sql_values() {
        let record = wide_record();
        let full = record.extension().unwrap().unwrap();
        Record::restored_literal_bytes();
        let identity = record.row_identity().unwrap().unwrap();
        assert_eq!(identity.schema, full.schema);
        assert_eq!(
            identity.row_key(&record).unwrap(),
            full.row_key(&record).unwrap()
        );
        assert_eq!(
            Record::restored_literal_bytes(),
            0,
            "identity lookup rendered SQL payload"
        );
    }

    #[test]
    fn range_routing_and_receipts_do_not_render_dml_literals() {
        let record = wide_record();
        Record::restored_literal_bytes();
        metadata_pass(&record);
        assert_eq!(
            Record::restored_literal_bytes(),
            0,
            "range metadata checks rendered SQL payload"
        );
    }

    #[test]
    fn archive_receiver_validates_changed_schemas_without_rendering_literals() {
        let record = wide_record();
        let shape = root_shape(&record).unwrap();
        let span = shape.span.as_ref().unwrap();
        let mut schema = None;
        record.extension().unwrap();
        assert_eq!(Record::restored_literal_bytes(), (2 << 20) + 3);
        for _ in 0..2 {
            crate::redo::distributed::validate_range_row(&record, shape.table, span, &mut schema)
                .unwrap();
        }
        assert!(crate::redo::distributed::validate_range_row(
            &record,
            shape.table + 1,
            span,
            &mut schema
        )
        .is_err());
        let mut different_table = record.clone();
        let M::Map(fields) = &mut different_table.value else {
            panic!("record")
        };
        let extension = &mut fields
            .iter_mut()
            .find(|(key, _)| matches!(key, M::String(name) if name == "_ticdc_rs"))
            .unwrap()
            .1;
        let mut changed: serde_json::Value =
            serde_json::from_str(extension.text().unwrap()).unwrap();
        changed["schema"]["id"] = (shape.table + 1).into();
        *extension = M::String(changed.to_string());
        let error = crate::redo::distributed::validate_range_row(
            &different_table,
            shape.table,
            span,
            &mut schema,
        )
        .unwrap_err();
        assert!(error.to_string().contains("belongs to another table"));
        assert_eq!(Record::restored_literal_bytes(), 0);
    }

    #[test]
    fn row_identity_still_rejects_invalid_compact_bindings() {
        let original = wide_record();
        for case in [
            "duplicate",
            "outside",
            "missing-schema",
            "literal-present",
            "wrong-type",
            "wrong-flag",
        ] {
            let mut record = original.clone();
            if case == "wrong-type" || case == "wrong-flag" {
                fn field<'a>(value: &'a mut M, key: &str) -> &'a mut M {
                    let M::Map(fields) = value else { panic!("map") };
                    &mut fields
                        .iter_mut()
                        .find(|(k, _)| matches!(k,M::String(s)if s==key))
                        .unwrap()
                        .1
                }
                let row = field(&mut record.value, "row");
                if case == "wrong-flag" {
                    let M::Array(columns) = field(row, "columns") else {
                        panic!("columns")
                    };
                    *field(&mut columns[1], "flag") = M::UInt(0);
                } else {
                    let M::Array(columns) = field(field(row, "row"), "columns") else {
                        panic!("columns")
                    };
                    *field(&mut columns[1], "type") = M::UInt(8);
                }
            } else {
                let mut ext: serde_json::Value =
                    serde_json::from_str(record.value.get("_ticdc_rs").text().unwrap()).unwrap();
                match case {
                    "duplicate" => ext["literal_refs_v1"] = serde_json::json!([1, 1]),
                    "outside" => ext["literal_refs_v1"] = serde_json::json!([usize::MAX]),
                    "missing-schema" => ext["schema"] = serde_json::Value::Null,
                    "literal-present" => ext["values"][1] = "X'00'".into(),
                    _ => unreachable!(),
                }
                let M::Map(fields) = &mut record.value else {
                    panic!("record")
                };
                fields
                    .iter_mut()
                    .find(|(k, _)| matches!(k,M::String(s)if s=="_ticdc_rs"))
                    .unwrap()
                    .1 = M::String(ext.to_string());
            }
            assert!(record.row_identity().is_err(), "{case}");
            assert!(record.extension().is_err(), "{case}");
        }
    }

    #[test]
    #[ignore = "requires a retained native wide-row frame; performance evidence only"]
    fn native_wide_row_metadata_profile() {
        let path = std::env::var("TICDC_REDO_IDENTITY_FRAME").unwrap();
        let mut file = File::open(path).unwrap();
        let start = Instant::now();
        let record = codec::read_frame(&mut file).unwrap().unwrap();
        let decode = start.elapsed();
        let start = Instant::now();
        Record::restored_literal_bytes();
        for _ in 0..3 {
            metadata_pass(&record);
        }
        let elapsed = start.elapsed();
        println!(
            "REDO_IDENTITY_PROFILE {}",
            serde_json::json!({"iterations":3,"decode_seconds":decode.as_secs_f64(),"metadata_seconds":elapsed.as_secs_f64(),"restored_literal_bytes":Record::restored_literal_bytes()})
        );
    }
}
