//! Ordered small source transactions share one atomic range commit. Every
//! table is confined to one unchanged shape, including within a source TSO.
use super::*;
use std::io::{Seek, SeekFrom};

pub(super) const MAX_TSOS: usize = 32;
const MAX_GROUPS: usize = 32;
pub(super) const MAX_BYTES: u64 = 64 << 20;

fn budget(options: apply::Options) -> u64 {
    // Accepted input is appended before its staging file is dropped. Reserve
    // room for both copies; an oversized source TSO retains the old path.
    (options.bytes as u64)
        .min(options.disk_bytes / 2)
        .min(MAX_BYTES)
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Member {
    pub ts: u64,
    pub rows: u64,
}
pub(super) fn validate(root: u64, members: &[Member]) -> Result<u64> {
    ensure!(
        !members.is_empty() && members.len() <= MAX_TSOS,
        "invalid redo window member count"
    );
    let mut previous = root;
    let mut rows = 0u64;
    for member in members {
        ensure!(
            member.ts > previous && member.rows > 0,
            "invalid redo window member order"
        );
        rows = rows
            .checked_add(member.rows)
            .context("redo window row count overflow")?;
        ensure!(
            rows <= MAX_BYTES / 12,
            "redo window row count exceeds byte budget"
        );
        previous = member.ts;
    }
    Ok(previous)
}

/// Shared by the transport and the local SQL preflight. In particular, a
/// valid terminator cannot hide a missing member, row, or schema transition.
pub(super) struct Cursor<'a> {
    members: &'a [Member],
    previous: (u64, i64),
    index: usize,
    rows: u64,
    schema: Option<serde_json::Value>,
}
impl<'a> Cursor<'a> {
    pub fn new(root: u64, members: &'a [Member]) -> Result<Self> {
        validate(root, members)?;
        Ok(Self {
            members,
            previous: (root, 0),
            index: 0,
            rows: 0,
            schema: None,
        })
    }
    pub fn accept(&mut self, seq: i64, record: &Record, shape: &Shape) -> Result<bool> {
        let ts = record.ts()?;
        ensure!(
            shape.span.is_some()
                && record.kind()? == 1
                && shape.accepts(record)?
                && (ts, seq) > self.previous,
            "invalid native row in redo window"
        );
        let mut changed = false;
        if ts != self.members[self.index].ts {
            ensure!(
                ts > self.members[self.index].ts && self.rows == self.members[self.index].rows,
                "incomplete redo window member"
            );
            self.index += 1;
            self.rows = 0;
            changed = true;
            ensure!(
                self.index < self.members.len(),
                "unexpected redo window timestamp"
            );
        }
        ensure!(
            ts == self.members[self.index].ts,
            "unexpected redo window timestamp"
        );
        self.rows += 1;
        ensure!(
            self.rows <= self.members[self.index].rows,
            "too many redo window member rows"
        );
        let schema = record
            .row_identity()?
            .and_then(|extension| extension.schema)
            .context("redo window row schema absent")?;
        if let Some(previous) = &self.schema {
            ensure!(previous == &schema, "redo window schema changed");
        } else {
            self.schema = Some(schema);
        }
        self.previous = (ts, seq);
        Ok(changed)
    }
    pub fn finish(&self) -> Result<()> {
        ensure!(
            self.index + 1 == self.members.len() && self.rows == self.members[self.index].rows,
            "incomplete redo window body"
        );
        Ok(())
    }
}

struct Group {
    shape: Shape,
    schema: serde_json::Value,
    members: Vec<Member>,
    rows: u64,
}

fn route(record: &Record, plan: &layout::Plan) -> Result<Option<(Shape, serde_json::Value)>> {
    let Some(extension) = record.row_identity()? else {
        return Ok(None);
    };
    let Some(key) = extension.row_key(record)? else {
        return Ok(None);
    };
    let mut shape = root_shape(record)?;
    if let Some(replica) = plan
        .tables
        .get(&shape.table)
        .and_then(|table| table.spans.iter().find(|range| range.span.contains(key)))
    {
        shape.replica.clone_from(&replica.id);
        shape.span = Some(replica.span.clone());
    }
    Ok(Some((
        shape,
        extension.schema.context("redo window row schema absent")?,
    )))
}

/// Prepare without publishing any SQL progress. An ineligible or oversized
/// TSO is left for the existing transaction path, including mixed DDL rows.
#[allow(clippy::too_many_arguments)]
pub(in crate::redo) async fn run(
    reader: &mut Reader,
    down: &mut MySqlConnection,
    meta: &Meta,
    root: u64,
    first: u64,
    until: u64,
    options: apply::Options,
    stop: &watch::Receiver<bool>,
    authority: Option<&Authority>,
    downstream: &str,
    validated: &mut HashSet<String>,
) -> Result<Option<u64>> {
    let spec = crate::sql_batch::Spec::parse(downstream)?;
    if !spec.enabled || spec.max_rows < 2 {
        return Ok(None);
    }
    let Some(owner) = meta.capture["owner"].as_str() else {
        return Ok(None);
    };
    let namespace = feed(owner, &meta.id);
    let (mut plan, mut revision) = if let Some(authority) = authority {
        layout::Plan::load(authority, &namespace).await?
    } else {
        (layout::Plan::default(), 0)
    };
    if revision == 0 && progress(down, &namespace).await?.is_empty() {
        return Ok(None);
    }
    let budget = budget(options);
    if budget == 0 {
        return Ok(None);
    }
    let mut spool = Spool::new(budget)?;
    let mut groups = BTreeMap::<i64, Group>::new();
    let (mut ts, mut count, mut row_count, mut last) = (first, 0, 0, root);
    loop {
        if *stop.borrow() {
            return Err(crate::worker::Stopped.into());
        }
        if reader.mixed_boundary(ts).await?.is_some() {
            break;
        }
        let mut staged = Spool::new(budget - spool.size)?;
        let mut inputs = BTreeMap::<i64, Group>::new();
        let (mut new_groups, mut rows, mut after, mut eligible) = (0, 0, 0, true);
        'records: loop {
            let batch = reader.batch(ts, after, options.bytes).await?;
            if batch.is_empty() {
                break;
            }
            after = batch.last().unwrap().0;
            for (seq, record) in batch {
                if record.kind()? != 1 {
                    eligible = false;
                    break 'records;
                }
                let Some((shape, schema)) = route(&record, &plan)? else {
                    eligible = false;
                    break 'records;
                };
                if inputs
                    .get(&shape.table)
                    .is_some_and(|group| group.shape != shape || group.schema != schema)
                    || groups
                        .get(&shape.table)
                        .is_some_and(|group| group.shape != shape || group.schema != schema)
                {
                    eligible = false;
                    break 'records;
                }
                let group_rows = groups.get(&shape.table).map_or(0, |group| group.rows);
                let input_rows = inputs.get(&shape.table).map_or(0, |group| group.rows);
                let mut bytes = seq.to_be_bytes().to_vec();
                bytes.extend(record.encode()?);
                if spool.size + staged.size + bytes.len() as u64 + 4 > budget
                    || group_rows + input_rows + 1 > spec.max_rows as u64
                {
                    eligible = false;
                    break 'records;
                }
                if let std::collections::btree_map::Entry::Vacant(entry) = inputs.entry(shape.table)
                {
                    if !groups.contains_key(&shape.table) {
                        if groups.len() + new_groups == MAX_GROUPS {
                            eligible = false;
                            break 'records;
                        }
                        new_groups += 1;
                    }
                    let id = shape.table.to_string();
                    staged.groups.insert(
                        id.clone(),
                        (
                            shape.clone(),
                            super::super::archive::secure_file(&staged.root.join(id))?,
                        ),
                    );
                    entry.insert(Group {
                        shape: shape.clone(),
                        schema,
                        members: Vec::new(),
                        rows: 0,
                    });
                }
                packet(
                    &mut staged.groups.get_mut(&shape.table.to_string()).unwrap().1,
                    &bytes,
                )?;
                inputs.get_mut(&shape.table).unwrap().rows += 1;
                staged.size += bytes.len() as u64 + 4;
                rows += 1;
            }
        }
        if !eligible || rows == 0 {
            break;
        }
        for (_, file) in staged.groups.values_mut() {
            file.flush()?;
        }
        let mut copied = 0;
        for (table, input) in inputs {
            let id = input.shape.id()?;
            if !spool.groups.contains_key(&id) {
                spool.groups.insert(
                    id.clone(),
                    (
                        input.shape.clone(),
                        super::super::archive::secure_file(&spool.root.join(&id))?,
                    ),
                );
            }
            copied += std::io::copy(
                &mut File::open(staged.root.join(table.to_string()))?,
                &mut spool.groups.get_mut(&id).unwrap().1,
            )?;
            let group = groups.entry(table).or_insert_with(|| Group {
                shape: input.shape,
                schema: input.schema,
                members: Vec::new(),
                rows: 0,
            });
            group.members.push(Member {
                ts,
                rows: input.rows,
            });
            group.rows += input.rows;
        }
        ensure!(copied == staged.size, "redo window spool changed");
        spool.size += copied;
        row_count += rows;
        count += 1;
        last = ts;
        if count == MAX_TSOS || spool.size == budget {
            break;
        }
        let Some(next) = reader.first(ts, until).await? else {
            break;
        };
        ts = next;
    }
    if count < 2 {
        return Ok(None);
    }
    // This is the same sink admission delay used by the single-TSO path.
    // Coalescing must not bypass an injected sink outage while capture runs.
    crate::failpoints::mysql_delay(
        "ticdc-rs/sql/MySQLSinkHangLongTime",
        stop,
    )
    .await?;
    for (_, file) in spool.groups.values_mut() {
        file.flush()?;
    }
    // Use precisely the existing range-admission markers before any actor can
    // commit. Standalone takeover must drain even an unacknowledged window.
    for marker in ["enabled", "admitted-v1"] {
        sqlx::query("INSERT IGNORE INTO tidb_cdc.redo_range_progress VALUES(?,?,0,X'',X'',?,?)")
            .bind(&namespace)
            .bind(marker)
            .bind(root)
            .bind(root)
            .execute(&mut *down)
            .await?;
    }
    if let Some(authority) = authority {
        let captures = authority.captures().await?;
        ensure!(!captures.is_empty(), "redo replay has no live capture");
        let mut changed = false;
        for replica in plan.tables.values_mut().flat_map(|table| &mut table.spans) {
            if !captures.iter().any(|(id, _)| id == &replica.capture) {
                let hash = Sha256::digest(replica.id.as_bytes());
                let index = u64::from_be_bytes(hash[..8].try_into()?) as usize % captures.len();
                replica.capture.clone_from(&captures[index].0);
                changed = true;
            }
        }
        if changed {
            revision = plan.commit(authority, &namespace, revision).await?;
        }
        authority.check().await?;
    }
    let mut tasks = tokio::task::JoinSet::new();
    let mut fallback = false;
    let http = authority
        .map(|authority| super::super::actors::client(&authority.tls))
        .transpose()?;
    for group in groups.values() {
        let path = spool.root.join(group.shape.id()?);
        let remote = plan.tables.get(&group.shape.table).and_then(|table| {
            table.spans.iter().find(|replica| {
                replica.id == group.shape.replica
                    && Some(&replica.span) == group.shape.span.as_ref()
            })
        });
        if let (Some(replica), Some(authority), Some(http)) = (remote, authority, http.as_ref()) {
            let token = admission::token(down, &meta.id).await?;
            let authority = authority.clone();
            let meta = meta.clone();
            let replica = replica.clone();
            let shape = group.shape.clone();
            let downstream = downstream.to_owned();
            let http = http.clone();
            let members = group.members.clone();
            let stop = stop.clone();
            // There are at most MAX_GROUPS admitted groups. Prepare independent
            // actors together; each still fences its own assignment and SQL
            // commit, and the root waits for every acknowledgement below.
            tasks.spawn(async move {
                let client = Arc::new(
                    rpc::Client::with_client(
                        &authority,
                        &meta,
                        &replica,
                        shape,
                        revision,
                        &downstream,
                        http,
                    )
                    .await?,
                );
                client.window(root, members, &path, stop, token).await
            });
        } else {
            apply_file(
                down,
                meta,
                &group.shape,
                root,
                &group.members,
                &path,
                authority,
                None,
                validated,
                downstream,
                options.bytes / 32,
            )
            .await?;
        }
    }
    let mut stopped = stop.clone();
    loop {
        tokio::select! {
            result=tasks.join_next()=>match result { Some(result)=>{ fallback |= result??.is_none(); }, None=>break },
            _=stopped.changed()=>return Err(crate::worker::Stopped.into()),
        }
    }
    reader.check()?;
    if let Some(authority) = authority {
        authority.check().await?;
    }
    // Committed group receipts make an old-protocol retry safe even when one
    // peer returned404 after another group atomically committed its window.
    if !fallback {
        log::info!("redo SQL window acknowledged: first={first} end={last} timestamps={count} groups={} rows={row_count}",groups.len());
    }
    Ok((!fallback).then_some(last))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn apply_file(
    down: &mut MySqlConnection,
    meta: &Meta,
    shape: &Shape,
    root: u64,
    members: &[Member],
    path: &Path,
    authority: Option<&Authority>,
    root_token: Option<(&str, &str, &admission::Probes)>,
    validated: &mut HashSet<String>,
    downstream: &str,
    budget: usize,
) -> Result<u64> {
    let last = validate(root, members)?;
    ensure!(
        shape.span.is_some(),
        "redo windows require source-key geometry"
    );
    let namespace = feed(
        meta.capture["owner"]
            .as_str()
            .context("redo replay owner absent")?,
        &meta.id,
    );
    let earlier = progress(down, &namespace).await?;
    let mut file = File::open(path)?;
    let mut offsets = Vec::new();
    let mut cursor = Cursor::new(root, members)?;
    let mut schema_checked = false;
    let mut insert_only = true;
    let mut begin = 0;
    while let Some(bytes) = next_packet(&mut file)? {
        let (seq, record) = decode(&bytes)?;
        if cursor.accept(seq, &record, shape)? {
            let end = file.stream_position()? - bytes.len() as u64 - 4;
            offsets.push((begin, end));
            begin = end;
        }
        if insert_only {
            // Restore compact literals before deciding whether a delete
            // phase is required. Mixed windows retain per-TSO phase order.
            insert_only = record.extension()?.is_some_and(|extension| {
                extension.old_keys.is_none() && extension.values.is_some()
            });
        }
        // Cursor still validates every row against the same exact schema.
        // Only the first uncovered row needs the table metadata preflight.
        if !schema_checked && !covered(&earlier, &record, Phase::Insert)? {
            let schema = cursor
                .schema
                .as_ref()
                .context("redo window row schema absent")?;
            let table = crate::codec::Table::from_value(schema, "", "")?;
            if validated.insert(table.fingerprint.clone()) {
                crate::worker::track_table(down, &apply::feed(&meta.id), &table.db, &table.name)
                    .await?;
                crate::ddl::validate(down, &table).await?;
            }
            schema_checked = true;
        }
    }
    cursor.finish()?;
    drop(cursor);
    offsets.push((begin, file.stream_position()?));
    let physical = shape.span.as_ref().map_or(0, |span| span.table_id);
    let start = shape
        .span
        .as_ref()
        .map_or(&[][..], |span| span.start.as_slice());
    let end = shape
        .span
        .as_ref()
        .map_or(&[][..], |span| span.end.as_slice());
    let mut tx = down.begin().await?;
    let actual: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=?")
        .bind(&meta.id)
        .fetch_one(&mut *tx)
        .await?;
    ensure!(actual >= root, "redo root checkpoint regressed");
    if actual >= last {
        tx.commit().await?;
        return Ok(0);
    }
    let id = shape.id()?;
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
    let saved:Receipt = sqlx::query_as("SELECT table_id,start_key,end_key,ts,deleted_ts FROM tidb_cdc.redo_range_progress WHERE feed=? AND span=? FOR UPDATE").bind(&namespace).bind(&id).fetch_one(&mut *tx).await?;
    ensure!(
        saved.0 == physical && saved.1 == start && saved.2 == end && saved.3 <= saved.4,
        "redo range geometry or progress changed"
    );
    let acknowledged = progress(&mut tx, &namespace).await?;
    let mut count = 0;
    let mut synced_ts = 0;
    if insert_only {
        // These members already share one atomic transaction and schema.
        // Keep source order while filling the existing bounded insert batch
        // across timestamps; its row, byte and packet limits still apply.
        let mut batch = apply::Rows::new(downstream, budget, false)?;
        for (member, (begin, end)) in members.iter().zip(offsets) {
            if member.ts <= actual {
                continue;
            }
            file.seek(SeekFrom::Start(begin))?;
            while file.stream_position()? < end {
                let bytes = next_packet(&mut file)?.context("truncated redo window spool")?;
                let (_, record) = decode(&bytes)?;
                ensure!(
                    record.ts()? == member.ts,
                    "redo window spool timestamp changed"
                );
                if !covered(&acknowledged, &record, Phase::Insert)? {
                    batch
                        .write(&mut tx, &record, validated, &apply::feed(&meta.id))
                        .await?;
                    count += 1;
                    synced_ts = synced_ts.max(record.ts()?);
                }
            }
        }
        batch.flush(&mut tx).await?;
    } else {
        for (member, (begin, end)) in members.iter().zip(offsets) {
            if member.ts <= actual {
                continue;
            }
            for phase in [Phase::Delete, Phase::Insert] {
                let mut batch = apply::Rows::new(downstream, budget, phase == Phase::Delete)?;
                file.seek(SeekFrom::Start(begin))?;
                while file.stream_position()? < end {
                    let bytes = next_packet(&mut file)?.context("truncated redo window spool")?;
                    let (_, record) = decode(&bytes)?;
                    ensure!(
                        record.ts()? == member.ts,
                        "redo window spool timestamp changed"
                    );
                    if !covered(&acknowledged, &record, phase)? {
                        batch
                            .write(&mut tx, &record, validated, &apply::feed(&meta.id))
                            .await?;
                        if phase == Phase::Insert {
                            count += 1;
                            synced_ts = synced_ts.max(record.ts()?);
                        }
                    }
                }
                batch.flush(&mut tx).await?;
            }
        }
    }
    sqlx::query(
        "UPDATE tidb_cdc.redo_range_progress SET ts=?,deleted_ts=? WHERE feed=? AND span=?",
    )
    .bind(saved.3.max(last))
    .bind(saved.4.max(last))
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
    crate::synced_status::record(
        &mut tx,
        &apply::feed(&meta.id),
        &format!("range/{id}"),
        synced_ts,
    )
    .await?;
    tx.commit().await?;
    Ok(count)
}

#[cfg(test)]
#[path = "window/window_test.rs"]
mod tests;
