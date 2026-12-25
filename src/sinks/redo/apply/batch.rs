//! Bounded strong-key DML on the caller's existing transaction. A Rows value
//! belongs to one delete/insert phase, including ordered pure-insert windows;
//! it never commits or changes the caller's transaction boundary.
use super::*;
use crate::sql_batch::{self, Kind, Row, Spec};

pub(in crate::redo) struct Rows {
    spec: Spec,
    kind: Kind,
    budget: usize,
    bytes: usize,
    table: Option<std::sync::Arc<Table>>,
    rows: Vec<Row>,
    packet: Option<usize>,
}
impl Rows {
    pub fn new(uri: &str, budget: usize, delete: bool) -> Result<Self> {
        Ok(Self {
            spec: Spec::parse(uri)?,
            kind: if delete { Kind::Delete } else { Kind::Insert },
            budget: budget.min(64 << 10),
            bytes: 0,
            table: None,
            rows: Vec::new(),
            packet: None,
        })
    }
    pub async fn write(
        &mut self,
        down: &mut MySqlConnection,
        record: &Record,
        validated: &mut HashSet<String>,
        owner: &str,
    ) -> Result<()> {
        let delete = self.kind == Kind::Delete;
        if self.budget > 0 && self.spec.enabled && self.spec.max_rows > 1 {
            if let Some(ext) = record.extension()? {
                ext.row_key(record)?;
                if let Some(table) = table_from(&ext)? {
                    // Weak/generated keys require per-row affected counts;
                    // derived values require their original immediate audit.
                    if self.spec.eligible(&table, 2) && table.audit.is_empty() {
                        let values = if delete { ext.old_keys } else { ext.values };
                        if let Some(values) = values {
                            let row = if delete {
                                Row {
                                    keys: values,
                                    values: Vec::new(),
                                    audit: None,
                                }
                            } else {
                                Row {
                                    keys: Vec::new(),
                                    values,
                                    audit: None,
                                }
                            };
                            // Reserve headroom for vector capacity and schema
                            // metadata as well as the SQL rendering scratch.
                            let schema = table
                                .fingerprint
                                .len()
                                .saturating_mul(8)
                                .saturating_add(std::mem::size_of::<Table>())
                                .saturating_add(
                                    table.columns.len()
                                        * std::mem::size_of::<crate::codec::Column>(),
                                );
                            let bytes = row.bytes(&table, self.kind).saturating_mul(2);
                            if schema.saturating_add(bytes) <= self.budget {
                                let same = self
                                    .table
                                    .as_ref()
                                    .is_some_and(|t| t.fingerprint == table.fingerprint);
                                if !same
                                    || self.bytes.saturating_add(bytes) > self.budget
                                    || !validated.contains(&table.fingerprint)
                                {
                                    self.flush(down).await?;
                                }
                                if validated.insert(table.fingerprint.clone()) {
                                    worker::track_table(
                                        down,
                                        owner,
                                        table.target_db(),
                                        table.target_name(),
                                    )
                                    .await?;
                                    ddl::validate(down, &table).await?;
                                }
                                if self.table.is_none() {
                                    self.table = Some(table);
                                    self.bytes = schema;
                                }
                                self.bytes += bytes;
                                self.rows.push(row);
                                if self.rows.len() >= self.spec.max_rows {
                                    self.flush(down).await?;
                                }
                                return Ok(());
                            }
                        }
                    }
                }
            }
        }
        self.flush(down).await?;
        row(down, record, delete, validated, owner).await
    }
    pub async fn flush(&mut self, down: &mut MySqlConnection) -> Result<()> {
        let Some(table) = &self.table else {
            return Ok(());
        };
        // Single-row batches keep the original query count. Read this physical
        // connection's packet bound only when a group can actually be sent.
        if self.rows.len() > 1 && self.packet.is_none() {
            let packet: u64 = sqlx::query_scalar("SELECT CAST(@@max_allowed_packet AS UNSIGNED)")
                .fetch_one(&mut *down)
                .await?;
            self.packet = Some(usize::try_from(packet / 2).unwrap_or(usize::MAX).max(1));
        }
        let limit = self.packet.unwrap_or(usize::MAX).min(self.budget);
        let mut start = 0;
        while start < self.rows.len() {
            let (end, sql) = statement(
                table,
                &self.rows,
                start,
                self.kind,
                self.spec.where_v2,
                limit,
            )?;
            sqlx::query(&sql).execute(&mut *down).await?;
            start = end;
        }
        self.rows.clear();
        self.table = None;
        self.bytes = 0;
        Ok(())
    }
}

// Halving bounds rendering work and guarantees progress for a single large
// row. That row uses precisely the old SQL and the server's normal limit.
fn statement(
    table: &Table,
    rows: &[Row],
    start: usize,
    kind: Kind,
    v2: bool,
    limit: usize,
) -> Result<(usize, String)> {
    let mut end = rows.len();
    loop {
        let sql = if end == start + 1 {
            let row = &rows[start];
            if kind == Kind::Delete {
                table.delete_sql(&row.keys)?
            } else {
                format!(
                    "{} ({})",
                    table.replace_prefix(),
                    table.values_sql(&row.values)
                )
            }
        } else {
            sql_batch::statement(table, &rows[start..end], kind, true, v2)?
        };
        if sql.len() <= limit || end == start + 1 {
            return Ok((end, sql));
        }
        end = start + (end - start) / 2;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(db: &str, name: &str, mode: &str) -> Table {
        let mut fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-batch-native.json"
        ))
        .unwrap();
        // The SQL-rendering fixture omits numeric charset metadata. Real
        // MySQL/TiDB schema validation expects their binary collation.
        for column in fixture["tables"][mode]["cols"].as_array_mut().unwrap() {
            column["type"]["Charset"] = "binary".into();
            column["type"]["Collate"] = "binary".into();
        }
        Table::from_value_mode(&fixture["tables"][mode], db, name, mode == "weak").unwrap()
    }
    fn record(table: &Table, id: i64) -> Record {
        let values = vec![
            id.to_string(),
            (id * 10).to_string(),
            (id * 100).to_string(),
        ];
        Record::from_values(
            table,
            10,
            20,
            table.id,
            Some(&values),
            None,
            None,
            None,
            None,
        )
        .unwrap()
    }

    #[test]
    fn packet_partition_preserves_every_row_and_oversize_singletons_terminate() {
        let table = table("test", "items", "pk");
        let rows: Vec<Row> = (1..=17)
            .map(|i| Row {
                keys: vec![i.to_string()],
                values: vec![i.to_string(), "2".into(), "3".into()],
                audit: None,
            })
            .collect();
        for kind in [Kind::Delete, Kind::Insert] {
            for limit in [1, 64, 100, 200, 1 << 20] {
                let mut start = 0;
                while start < rows.len() {
                    let (end, sql) = statement(&table, &rows, start, kind, true, limit).unwrap();
                    assert!(end > start && end <= rows.len());
                    assert!(sql.len() <= limit || end == start + 1);
                    assert_eq!(
                        sql,
                        if end == start + 1 {
                            if kind == Kind::Delete {
                                table.delete_sql(&rows[start].keys).unwrap()
                            } else {
                                format!(
                                    "{} ({})",
                                    table.replace_prefix(),
                                    table.values_sql(&rows[start].values)
                                )
                            }
                        } else {
                            sql_batch::statement(&table, &rows[start..end], kind, true, true)
                                .unwrap()
                        }
                    );
                    start = end;
                }
            }
        }
    }

    #[tokio::test]
    #[ignore = "requires REDO_BATCH_TEST_TARGET real MySQL or TiDB"]
    async fn batched_redo_preserves_phase_order_weak_counts_and_transaction_rollback() {
        let uri = std::env::var("REDO_BATCH_TEST_TARGET").unwrap();
        let mut down = crate::sql_sink::connect(&uri).await.unwrap();
        crate::configure_session(&mut down).await.unwrap();
        worker::metadata(&mut down).await.unwrap();
        let db = format!("redo_batch_{}", uuid::Uuid::new_v4().simple());
        let owner = format!("redo:managed:{db}");
        let result: Result<()> = async {
            sqlx::query(&format!("CREATE DATABASE `{db}`")).execute(&mut down).await?;
            for name in ["items", "other", "weak"] {
                let primary = if name == "weak" { "" } else { " PRIMARY KEY" };
                sqlx::query(&format!("CREATE TABLE `{db}`.`{name}`(id BIGINT{primary},u BIGINT,v BIGINT) ENGINE=InnoDB"))
                    .execute(&mut down).await?;
            }
            sqlx::query(&format!("CREATE TABLE `{db}`.receipt(ts BIGINT NOT NULL) ENGINE=InnoDB")).execute(&mut down).await?;
            sqlx::query(&format!("INSERT INTO `{db}`.receipt VALUES(10)")).execute(&mut down).await?;
            let items = table(&db, "items", "pk");
            let other = table(&db, "other", "pk");
            let weak = table(&db, "weak", "weak");
            let mut validated = HashSet::new();
            sqlx::query(&format!("INSERT INTO {} VALUES(1,10,100),(2,20,200)", items.qualified)).execute(&mut down).await?;
            let mut tx = down.begin().await?;
            let mut deletes = Rows::new(&uri, 64 << 10, true)?;
            for id in [1, 2] {
                let before = vec![id.to_string(), (id * 10).to_string(), (id * 100).to_string()];
                let r = Record::from_values(&items, 10, 20, items.id, None, Some(&before), None, None, Some(vec![id.to_string()]))?;
                deletes.write(&mut tx, &r, &mut validated, &owner).await?;
            }
            ensure!(deletes.rows.len() == 2, "delete group was not buffered");
            deletes.flush(&mut tx).await?;
            let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {}", items.qualified)).fetch_one(&mut *tx).await?;
            ensure!(count == 0, "insert phase started before deletes finished");
            let mut inserts = Rows::new(&uri, 64 << 10, false)?;
            // Swapping strong keys requires the complete delete phase first.
            for (id, value) in [(2, 10), (1, 20)] {
                let values = vec![id.to_string(), value.to_string(), (value * 10).to_string()];
                let r = Record::from_values(&items, 10, 20, items.id, Some(&values), None, None, None, None)?;
                inserts.write(&mut tx, &r, &mut validated, &owner).await?;
            }
            ensure!(inserts.rows.len() == 2, "insert group was not buffered");
            // Force splitting below even one row's SQL size.
            inserts.packet = Some(1);
            inserts.flush(&mut tx).await?;
            sqlx::query(&format!("UPDATE `{db}`.receipt SET ts=20")).execute(&mut *tx).await?;
            tx.commit().await?;
            let actual: Vec<(i64,i64)> = sqlx::query_as(&format!("SELECT id,u FROM {} ORDER BY id",items.qualified)).fetch_all(&mut down).await?;
            ensure!(actual == vec![(1,20),(2,10)], "strong-key swap changed rows");

            // A table switch flushes the prior table. Weak duplicate writes
            // remain scalar and retain their exact per-row delete check.
            let mut tx = down.begin().await?;
            let mut mixed = Rows::new(&uri, 64 << 10, false)?;
            mixed.write(&mut tx, &record(&items, 3), &mut validated, &owner).await?;
            mixed.write(&mut tx, &record(&other, 4), &mut validated, &owner).await?;
            ensure!(mixed.rows.len() == 1 && mixed.table.as_ref().unwrap().name == "other", "table order changed");
            for _ in 0..2 { mixed.write(&mut tx, &record(&weak, 5), &mut validated, &owner).await?; }
            ensure!(mixed.rows.is_empty(), "weak row was batched");
            tx.commit().await?;
            let mut tx = down.begin().await?;
            let mut weak_deletes = Rows::new(&uri, 64 << 10, true)?;
            let before = vec!["5".into(),"50".into(),"500".into()];
            let r = Record::from_values(&weak, 10, 20, weak.id, None, Some(&before), None, None, Some(before.clone()))?;
            for _ in 0..2 { weak_deletes.write(&mut tx, &r, &mut validated, &owner).await?; }
            ensure!(weak_deletes.write(&mut tx, &r, &mut validated, &owner).await.is_err(), "missing weak preimage accepted");
            tx.rollback().await?;
            let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {}", weak.qualified)).fetch_one(&mut down).await?;
            ensure!(count == 2, "weak error did not roll back prior deletes");

            // Force a later SQL group to fail after an earlier group was
            // executed, then prove both data and its progress stay old.
            let mut tx = down.begin().await?;
            let mut batch = Rows::new(&uri, 64 << 10, false)?;
            batch.packet = Some(1);
            batch.write(&mut tx, &record(&items, 8), &mut validated, &owner).await?;
            let mut bad = record(&items, 9);
            if let M::Map(fields) = &mut bad.value {
                let field = fields.iter_mut().find(|(key,_)| matches!(key,M::String(s)if s=="_ticdc_rs")).unwrap();
                let mut ext: Extension = serde_json::from_str(field.1.text()?)?;
                ext.values.as_mut().unwrap()[0] = "NULL".into();
                field.1 = M::String(serde_json::to_string(&ext)?);
            }
            batch.write(&mut tx, &bad, &mut validated, &owner).await?;
            ensure!(batch.flush(&mut tx).await.is_err(), "invalid strong row committed");
            tx.rollback().await?;
            let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {} WHERE id IN(8,9)", items.qualified)).fetch_one(&mut down).await?;
            let cursor: i64 = sqlx::query_scalar(&format!("SELECT ts FROM `{db}`.receipt")).fetch_one(&mut down).await?;
            ensure!(count == 0 && cursor == 20, "partial group advanced data or progress");
            for (suffix, budget) in [("&batch-dml-enable=false",64 << 10),("&max-txn-row=1",64 << 10),("",0)] {
                let url = format!("{}{}{suffix}",uri,if uri.contains('?'){""}else{"?"});
                let mut tx = down.begin().await?;
                let mut scalar = Rows::new(&url, budget, false)?;
                scalar.write(&mut tx, &record(&items, 12), &mut validated, &owner).await?;
                ensure!(scalar.rows.is_empty(), "disabled batching buffered rows");
                let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {} WHERE id=12",items.qualified)).fetch_one(&mut *tx).await?;
                ensure!(count == 1, "scalar fallback did not execute immediately");
                tx.rollback().await?;
            }
            Ok(())
        }.await;
        let cleanup = sqlx::query(&format!("DROP DATABASE IF EXISTS `{db}`"))
            .execute(&mut down)
            .await;
        result.unwrap();
        cleanup.unwrap();
    }
}
