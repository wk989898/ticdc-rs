//! Bounded, typed multiset proofs for rows recomputed by implicit-commit DDL.
use crate::{
    audit,
    codec::Table,
    ddl::Fatal,
    source::Pd,
    worker::{Control, Stopped},
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::MySqlConnection;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Row {
    pub keys: Option<Vec<String>>,
    pub values: audit::Values,
    pub count: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Chunk {
    pub rows: Vec<Row>,
    pub total: Option<u64>,
}
pub fn required(before: &Table, after: &Table) -> Result<bool> {
    Ok(after.present() && (before.has_generated()? || after.has_generated()?))
}
pub fn proof_table(table: &Table) -> Result<Table> {
    let schema: Value = serde_json::from_str(&table.fingerprint)?;
    let mut proof = Table::from_value_mode(&schema, &table.db, &table.name, table.force_replicate)?;
    proof.audit = audit::ddl_fields(table)?;
    Ok(proof)
}
pub struct Scan {
    pub table: Table,
    partitions: Vec<Option<String>>,
    part: usize,
    offset: u64,
    cursor: Option<String>,
    limit: usize,
    bytes: usize,
    total: u64,
}
impl Scan {
    pub fn new(table: &Table, bytes: usize) -> Result<Self> {
        let schema: Value = serde_json::from_str(&table.fingerprint)?;
        let partitions = if let Some(parts) = schema["partition"]["definitions"].as_array() {
            parts
                .iter()
                .map(|p| {
                    Ok(Some(
                        p["name"]["O"]
                            .as_str()
                            .context("missing proof partition")?
                            .into(),
                    ))
                })
                .collect::<Result<Vec<_>>>()?
        } else {
            vec![None]
        };
        Ok(Self {
            table: proof_table(table)?,
            partitions,
            part: 0,
            offset: 0,
            cursor: None,
            limit: 256,
            bytes,
            total: 0,
        })
    }
    pub async fn next(&mut self, up: &mut MySqlConnection) -> Result<Option<Chunk>> {
        if self.part >= self.partitions.len() {
            return Ok(None);
        }
        let batch = crate::snapshot::capture_batch(
            up,
            &self.table,
            self.partitions[self.part].as_deref(),
            if self.table.partition.is_some() {
                crate::snapshot::Position::Offset(self.offset)
            } else {
                crate::snapshot::Position::Key(self.cursor.as_deref())
            },
            self.limit,
            self.bytes,
        )
        .await?;
        ensure!(
            batch.rows.len() == batch.audits.len(),
            "missing DDL row proof"
        );
        if !batch.exhausted {
            self.limit = self.limit.min(batch.rows.len().max(1));
        }
        self.offset = self
            .offset
            .checked_add(batch.rows.len() as u64)
            .context("DDL proof offset overflow")?;
        let mut rows = Vec::new();
        for ((literals, _), values) in batch.rows.into_iter().zip(batch.audits) {
            // WITHOUT VALIDATION can leave a record outside its declared
            // partition bounds. A key equality lets the optimizer prune that
            // physical partition and incorrectly report a missing row. Typed
            // value predicates deliberately avoid that access path.
            let keys = if self.table.keyless() || self.table.partition.is_some() {
                None
            } else {
                Some(self.table.key_literals(&literals)?)
            };
            let count = if keys.is_some() {
                1
            } else {
                audit::source_occurrences(up, &self.table, &values).await?
            };
            ensure!(count > 0, "source DDL proof did not match its snapshot row");
            rows.push(Row {
                keys,
                values,
                count,
            });
            self.total = self
                .total
                .checked_add(1)
                .context("DDL proof row count overflow")?;
        }
        self.cursor = batch.next;
        if batch.exhausted {
            self.part += 1;
            self.offset = 0;
            self.cursor = None;
        }
        Ok(Some(Chunk {
            rows,
            total: (self.part >= self.partitions.len()).then_some(self.total),
        }))
    }
}
pub async fn verify(
    down: &mut MySqlConnection,
    table: &Table,
    chunk: &Chunk,
    seen: &mut u64,
) -> Result<()> {
    for row in &chunk.rows {
        ensure!(
            row.count > 0 && (row.keys.is_none() || row.count == 1),
            "invalid DDL row multiplicity"
        );
    }
    let batch = if table.primary && table.partition.is_none() {
        chunk
            .rows
            .iter()
            .map(|row| row.keys.as_deref().map(|keys| (&row.values, keys)))
            .collect::<Option<Vec<_>>>()
    } else {
        None
    };
    let matched = if let Some(batch) = batch {
        audit::primary_batch(down, table, &batch).await?
    } else {
        false
    };
    for row in &chunk.rows {
        ensure!(
            row.count > 0 && (row.keys.is_none() || row.count == 1),
            "invalid DDL row multiplicity"
        );
        let keys = if table.partition.is_some() {
            None
        } else {
            row.keys.as_deref()
        };
        let actual = if matched {
            row.count
        } else {
            audit::occurrences(down, table, &row.values, keys).await?
        };
        if actual != row.count {
            return Err(Fatal(format!("DDL derived-value or row multiplicity mismatch for {}; expected {} matching rows, found {actual}; SQL DDL may already be committed, checkpoint and intent are retained",table.qualified,row.count)).into());
        }
        *seen = seen
            .checked_add(1)
            .context("DDL proof row count overflow")?;
    }
    if let Some(total) = chunk.total {
        ensure!(*seen == total, "incomplete DDL row proof");
        let actual: u64 = sqlx::query_scalar(&format!(
            "SELECT CAST(COUNT(*) AS UNSIGNED) FROM {}",
            table.target_qualified()
        ))
        .fetch_one(down)
        .await?;
        if actual != total {
            return Err(Fatal(format!("DDL row count mismatch for {}; expected {total}, found {actual}; checkpoint and intent are retained",table.qualified)).into());
        }
    }
    Ok(())
}
pub async fn live(
    down: &mut MySqlConnection,
    before: &Table,
    after: &Table,
    ts: u64,
    feed: &str,
    control: &mut Control,
    pd: &mut Pd,
) -> Result<()> {
    if !required(before, after)? {
        return Ok(());
    }
    live_table(down, after, ts, ts - 1, feed, control, pd).await
}

/// An explicit rewind redelivers a completed EXCHANGE. Its physical swap is
/// still checked by exchange::execute, but an even number of deliveries puts
/// both sets of rows back in their original tables. Require a complete proof
/// of one snapshot for the pair, never a mixture of the two.
pub async fn live_exchange(
    down: &mut MySqlConnection,
    tables: &[(Table, &Table)],
    ts: u64,
    feed: &str,
    control: &mut Control,
    pd: &mut Pd,
) -> Result<()> {
    let checkpoint = ts - 1;
    for (_, after) in tables {
        if let Err(error) = live_table(down, after, ts, checkpoint, feed, control, pd).await {
            if !error.is::<Fatal>()
                || !control.checkpoint_override
                || tables.len() != 2
                || !crate::synced_status::delivered_ddl(down, feed, ts).await?
            {
                return Err(error);
            }
            for (before, _) in tables {
                live_table(down, before, checkpoint, checkpoint, feed, control, pd).await?;
            }
            log::info!(
                "Verified both tables before EXCHANGE after checkpoint rewind commitTs={ts}"
            );
            return Ok(());
        }
    }
    Ok(())
}

async fn live_table(
    down: &mut MySqlConnection,
    table: &Table,
    snapshot: u64,
    checkpoint: u64,
    feed: &str,
    control: &mut Control,
    pd: &mut Pd,
) -> Result<()> {
    let mut up = control.connect_upstream().await?;
    crate::configure_session(&mut up).await?;
    sqlx::query("SET SESSION tidb_snapshot=?")
        .bind(snapshot.to_string())
        .execute(&mut up)
        .await?;
    let mut scan = Scan::new(table, control.sorter.batch_bytes())?;
    let mut seen = 0;
    loop {
        if control.stopped() {
            return Err(Stopped.into());
        }
        control.maintain(pd, feed, checkpoint).await?;
        let Some(chunk) = scan.next(&mut up).await? else {
            break;
        };
        verify(down, &scan.table, &chunk, &mut seen).await?;
    }
    Ok(())
}
