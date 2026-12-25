//! Physical MVCC records keep their source keys throughout a full MQ snapshot.
use super::*;
use crate::mq::SnapshotRecord;
use hex::encode as encode_hex;
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Cursor {
    partition: usize,
    #[serde(default)]
    key: Option<String>,
    // A scalar/tuple SQL cursor orders the entire table. An object cursor
    // from a partition scan only constrains its current partition.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    table_wide: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    record_next: Option<String>,
}

impl Cursor {
    fn decode(text: Option<&str>) -> Result<Self> {
        let Some(text) = text else {
            return Ok(Self::default());
        };
        if text.trim_start().starts_with('{') {
            Ok(serde_json::from_str(text)?)
        } else {
            // A SQL-target snapshot may have a scalar/tuple cursor before a
            // sink update. Keep that SQL boundary while scanning raw records.
            Ok(Self {
                key: Some(text.into()),
                table_wide: true,
                ..Default::default()
            })
        }
    }

    fn advance_partition(&mut self, next_id: i64) {
        self.partition += 1;
        if !self.table_wide {
            self.key = None;
        }
        self.record_next = Some(encode_hex(range(next_id).0));
    }

    pub(super) fn is_record_cursor(text: Option<&str>) -> Result<bool> {
        Ok(Self::decode(text)?.record_next.is_some())
    }

    fn start(&self, prefix: &[u8], end: &[u8]) -> Result<Vec<u8>> {
        let start = self
            .record_next
            .as_deref()
            .map(hex::decode)
            .transpose()
            .context("invalid snapshot record cursor")?
            .unwrap_or_else(|| prefix.to_vec());
        ensure!(
            start.as_slice() >= prefix && start.as_slice() <= end,
            "snapshot record cursor is outside its physical table"
        );
        Ok(start)
    }
}

fn range(id: i64) -> (Vec<u8>, Vec<u8>) {
    let mut prefix = vec![b't'];
    prefix.extend_from_slice(&((id as u64) ^ (1 << 63)).to_be_bytes());
    prefix.extend_from_slice(b"_r");
    let mut end = prefix.clone();
    *end.last_mut().unwrap() += 1;
    (prefix, end)
}

fn source(table: &Table, key: &[u8], raw: &[u8], partition: &str) -> Result<String> {
    let predicate = if !table.common && !table.integer {
        let handle = key.get(11..).context("short snapshot record key")?;
        ensure!(handle.len() == 8, "invalid snapshot row handle");
        let handle = (u64::from_be_bytes(handle.try_into()?) ^ (1 << 63)) as i64;
        format!("_tidb_rowid={handle}")
    } else {
        table.predicate(&table.key_values(key, raw)?)?
    };
    Ok(format!("{}{partition} WHERE {predicate}", table.qualified))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run(
    pd: &mut Pd,
    control: &mut crate::worker::Control,
    down: &mut MySqlConnection,
    table: &Table,
    feed: &str,
    ts: u64,
    mut previous: Option<String>,
    mut copied: u64,
    batch_size: usize,
) -> Result<()> {
    let mq = control
        .mq
        .as_ref()
        .context("physical snapshots require an MQ sink")?
        .clone();
    let mut cursor = Cursor::decode(previous.as_deref())?;
    ensure!(batch_size > 0, "snapshot batch size must be positive");
    let boundary = cursor
        .key
        .as_deref()
        .map(|last| table.key_tuple(&table.cursor(last)?))
        .transpose()?;
    let filter_rows = !control.event_filter.spec.event_filters.is_empty();
    let schema: serde_json::Value = serde_json::from_str(&table.fingerprint)?;
    let partitions = schema["partition"]["definitions"]
        .as_array()
        .map(|definitions| {
            definitions
                .iter()
                .map(|part| {
                    Ok((
                        part["name"]["O"]
                            .as_str()
                            .context("missing snapshot partition name")?
                            .to_owned(),
                        part["id"]
                            .as_i64()
                            .context("missing snapshot partition ID")?,
                    ))
                })
                .collect::<Result<Vec<_>>>()
        })
        .transpose()?
        .unwrap_or_default();
    ensure!(
        cursor.partition < partitions.len().max(1),
        "snapshot partition cursor out of bounds"
    );
    let mut snapshot = crate::metadata::Snapshot::open(pd.clone(), ts).await?;
    let mut up = control.connect_upstream().await?;
    crate::configure_session(&mut up).await?;
    sqlx::query("SET SESSION tidb_snapshot=?")
        .bind(ts.to_string())
        .execute(&mut up)
        .await?;
    loop {
        if control.stopped() {
            return Ok(());
        }
        pd.protect(feed, ts).await?;
        let physical = partitions.get(cursor.partition).map_or(table.id, |p| p.1);
        let partition = partitions
            .get(cursor.partition)
            .map(|p| format!(" PARTITION({})", quote(&p.0)))
            .unwrap_or_default();
        let (prefix, end) = range(physical);
        let mut next = cursor.start(&prefix, &end)?;
        let mut records = Vec::new();
        let mut bytes = 0usize;
        let mut scanned = 0usize;
        let mut batch_full = false;
        while next < end && scanned < batch_size {
            let response = tokio::select! {
                _ = control.cancelled() => return Ok(()),
                response = tokio::time::timeout(Duration::from_secs(65), snapshot.record_page(&next,&end)) => response.context("physical snapshot page timed out")??,
            };
            let (pairs, limit) = response;
            if pairs.is_empty() {
                ensure!(
                    limit > next && limit <= end,
                    "snapshot record page made no progress"
                );
                next = limit;
                continue;
            }
            for pair in pairs {
                ensure!(
                    pair.key.starts_with(&prefix),
                    "snapshot returned a foreign physical table"
                );
                let cost = pair
                    .key
                    .len()
                    .saturating_mul(2)
                    .saturating_add(pair.value.len().saturating_mul(8));
                if scanned > 0 && bytes.saturating_add(cost) > control.sorter.batch_bytes() {
                    batch_full = true;
                    break;
                }
                bytes = bytes.saturating_add(cost);
                scanned += 1;
                let from = if filter_rows || cursor.key.is_some() {
                    source(table, &pair.key, &pair.value, &partition)?
                } else {
                    String::new()
                };
                let beyond_legacy = if let Some(tuple) = cursor.key.as_ref().and(boundary.as_ref())
                {
                    sqlx::query_scalar::<_, u64>(&format!(
                        "SELECT CAST(EXISTS(SELECT 1 FROM {from} AND ({})>({tuple})) AS UNSIGNED)",
                        table.key_names()
                    ))
                    .fetch_one(&mut up)
                    .await?
                        != 0
                } else {
                    true
                };
                if beyond_legacy
                    && (!filter_rows
                        || !control.event_filter.snapshot(&mut up, table, &from).await?)
                {
                    records.push(SnapshotRecord {
                        values: table.wire_values(&pair.key, &pair.value)?,
                        row_key: pair.key.clone(),
                    });
                }
                next = pair.key;
                next.push(0);
                if scanned == batch_size || bytes >= control.sorter.batch_bytes() {
                    break;
                }
            }
            if batch_full || scanned == batch_size || bytes >= control.sorter.batch_bytes() {
                break;
            }
        }
        control.stats.batch(scanned, bytes);
        let partition_done = next >= end;
        let done = partition_done && cursor.partition + 1 >= partitions.len().max(1);
        if partition_done && !done {
            cursor.advance_partition(partitions[cursor.partition + 1].1);
        } else {
            cursor.record_next = Some(encode_hex(&next));
        }
        let encoded = serde_json::to_string(&cursor)?;
        let mut tx = down.begin().await?;
        let actual: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=? FOR UPDATE")
                .bind(feed)
                .fetch_one(&mut *tx)
                .await?;
        ensure!(
            actual == ts,
            "another process advanced the feed during snapshot"
        );
        let state = sqlx::query("SELECT last_key,CAST(done AS UNSIGNED) AS done FROM tidb_cdc.snapshots WHERE feed=? FOR UPDATE").bind(feed).fetch_one(&mut *tx).await?;
        ensure!(
            state.try_get::<Option<String>, _>("last_key")? == previous
                && state.try_get::<u64, _>("done")? == 0,
            "another process advanced the snapshot cursor"
        );
        if previous.is_none() {
            ensure!(ts > 2, "invalid snapshot TSO");
            mq.ddl(
                &[(table.db.clone(), table.name.clone())],
                0,
                ts - 2,
                1,
                &format!("CREATE DATABASE IF NOT EXISTS {}", quote(&table.db)),
                &[table],
            )
            .await?;
            mq.ddl(
                &[(table.db.clone(), table.name.clone())],
                0,
                ts - 1,
                3,
                &table.create_sql(0)?,
                &[table],
            )
            .await?;
        }
        let partition = partitions
            .get(if partition_done && !done {
                cursor.partition - 1
            } else {
                cursor.partition
            })
            .map(|p| p.1);
        mq.snapshot_records(table, ts, partition, &records).await?;
        mq.flush_rows().await?;
        sqlx::query("UPDATE tidb_cdc.snapshots SET last_key=?,done=?,rows_copied=rows_copied+? WHERE feed=?").bind(&encoded).bind(done).bind(records.len() as u64).bind(feed).execute(&mut *tx).await?;
        tx.commit().await?;
        previous = Some(encoded);
        copied += records.len() as u64;
        log::info!(
            "physical snapshot batch rows={} copied={copied} scanned={scanned} table={} ts={ts}",
            records.len(),
            table.qualified
        );
        if done {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsigned_record_order_and_sql_resume_boundary_remain_independent() {
        let (prefix, end) = range(112);
        let mut keys = [0u64, i64::MAX as u64, 1 << 63, u64::MAX]
            .into_iter()
            .map(|value| {
                let mut key = prefix.clone();
                key.extend_from_slice(&(value ^ (1 << 63)).to_be_bytes());
                (value, key)
            })
            .collect::<Vec<_>>();
        keys.sort_by(|a, b| a.1.cmp(&b.1));
        assert_eq!(
            keys.iter().map(|(value, _)| *value).collect::<Vec<_>>(),
            [1 << 63, u64::MAX, 0, i64::MAX as u64]
        );
        let mut next = keys[1].1.clone();
        next.push(0);
        let cursor = Cursor {
            partition: 0,
            key: Some(u64::MAX.to_string()),
            table_wide: false,
            record_next: Some(encode_hex(&next)),
        };
        let encoded = serde_json::to_string(&cursor).unwrap();
        let resumed = Cursor::decode(Some(&encoded)).unwrap();
        assert_eq!(resumed.start(&prefix, &end).unwrap(), next);
        assert_eq!(resumed.key.as_deref(), Some("18446744073709551615"));
        assert!(Cursor::is_record_cursor(Some(&encoded)).unwrap());
        assert!(!Cursor::is_record_cursor(Some("18446744073709551615")).unwrap());
        let legacy = Cursor::decode(Some(r#"{"partition":2,"key":"[\"X'4D'\",\"12\"]"}"#)).unwrap();
        assert_eq!(legacy.partition, 2);
        assert_eq!(legacy.key.as_deref(), Some(r#"["X'4D'","12"]"#));
        assert!(legacy.record_next.is_none());
    }

    #[test]
    fn only_table_wide_sql_boundaries_survive_partition_changes_and_restarts() {
        for last in ["42", r#"["X'4D'","12"]"#] {
            let mut cursor = Cursor::decode(Some(last)).unwrap();
            for (partition, id) in [(1, 112), (2, 113)] {
                let saved = serde_json::to_string(&cursor).unwrap();
                cursor = Cursor::decode(Some(&saved)).unwrap();
                cursor.advance_partition(id);
                assert_eq!(cursor.partition, partition);
                assert_eq!(cursor.key.as_deref(), Some(last));
                let (prefix, end) = range(id);
                assert_eq!(cursor.start(&prefix, &end).unwrap(), prefix);
            }
        }
        let mut local = Cursor::decode(Some(r#"{"partition":1,"key":"42"}"#)).unwrap();
        local.advance_partition(113);
        assert_eq!(local.partition, 2);
        assert_eq!(local.key, None);
    }

    #[test]
    fn resume_rejects_foreign_physical_ranges_and_broken_opaque_keys() {
        let (prefix, end) = range(112);
        for next in [
            encode_hex(&range(111).0),
            encode_hex(&range(113).0),
            "0".into(),
            "zz".into(),
            format!("{}+0", encode_hex(&prefix)),
            "é".into(),
        ] {
            let cursor = Cursor {
                record_next: Some(next),
                ..Default::default()
            };
            assert!(cursor.start(&prefix, &end).is_err());
        }
        for next in [&prefix, &end] {
            let cursor = Cursor {
                record_next: Some(encode_hex(next)),
                ..Default::default()
            };
            assert_eq!(cursor.start(&prefix, &end).unwrap(), *next);
        }
    }

    #[test]
    fn nonclustered_unique_rows_filter_by_their_actual_hidden_handle() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/canal-encoder-options-native.json"
        ))
        .unwrap();
        let input = fixture["catalog"]["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["label"] == "delete-unique-None")
            .unwrap();
        let table = Table::from_value(&input["table_info"], "source", "items").unwrap();
        assert!(!table.integer && !table.common && !table.keyless());
        let mut key = range(table.id).0;
        key.extend_from_slice(&(((-1i64) as u64) ^ (1 << 63)).to_be_bytes());
        assert_eq!(
            source(&table, &key, &[], " PARTITION(`p'中`)").unwrap(),
            "`source`.`items` PARTITION(`p'中`) WHERE _tidb_rowid=-1"
        );
    }
}
