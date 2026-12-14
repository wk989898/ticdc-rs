//! EXCHANGE is one non-idempotent operation over two physical identities.
use crate::{
    codec::{quote, Table},
    ddl::{self, Fatal},
    worker,
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Executor, MySqlConnection};
include!("mysql_filename_codes.rs");

pub struct Exchange {
    normal: i64,
    partitioned: i64,
    partition: i64,
    pub names: [(String, String); 2],
    part_name: String,
    part_lower: String,
    validation: bool,
    after: Value,
}
impl Exchange {
    pub fn from_job(job: &Value) -> Result<Self> {
        ensure!(job["type"] == 42, "expected EXCHANGE job");
        let args = &job["raw_args"];
        let get = |name: &str, pos: usize| {
            if args.is_array() {
                &args[pos]
            } else {
                &args[name]
            }
        };
        let partition = get("partition_id", 0)
            .as_i64()
            .context("missing exchanged partition ID")?;
        let partitioned = get("pt_table_id", 2)
            .as_i64()
            .context("missing partitioned table ID")?;
        let normal = job["table_id"]
            .as_i64()
            .context("missing normal table ID")?;
        let arg_name = get("partition_name", 3)
            .as_str()
            .context("missing exchanged partition name")?
            .to_owned();
        let validation = get("with_validation", 4).as_bool().unwrap_or(false);
        let after = job["binlog"]["TableInfo"].clone();
        ensure!(
            normal > 0
                && partition > 0
                && partitioned > 0
                && normal != partition
                && normal != partitioned
                && partition != partitioned,
            "invalid EXCHANGE identities"
        );
        ensure!(
            after["id"].as_i64() == Some(partitioned),
            "EXCHANGE result is not the partitioned table"
        );
        let nt_db = job["schema_name"]
            .as_str()
            .context("missing normal database")?;
        let nt_name = job["table_name"].as_str().context("missing normal name")?;
        let pt_db = job["involving_schema_info"][0]["database"]
            .as_str()
            .or_else(|| (get("pt_schema_id", 1) == &job["schema_id"]).then_some(nt_db))
            .context("missing partitioned database")?;
        let pt_name = after["name"]["O"]
            .as_str()
            .context("missing partitioned name")?;
        let definitions = after["partition"]["definitions"]
            .as_array()
            .context("missing EXCHANGE partitions")?;
        ensure!(
            definitions
                .iter()
                .filter(|p| p["id"].as_i64() == Some(normal))
                .count()
                == 1,
            "EXCHANGE result must contain one old normal identity"
        );
        let part = definitions
            .iter()
            .find(|p| {
                p["id"].as_i64() == Some(normal)
                    && (p["name"]["L"].as_str() == Some(&arg_name)
                        || p["name"]["O"]
                            .as_str()
                            .is_some_and(|n| n.eq_ignore_ascii_case(&arg_name)))
            })
            .context("EXCHANGE result partition name differs from its argument")?;
        let part_name = part["name"]["O"]
            .as_str()
            .context("missing original partition name")?
            .to_owned();
        let part_lower = part["name"]["L"].as_str().unwrap_or(&arg_name).to_owned();
        Ok(Self {
            normal,
            partitioned,
            partition,
            names: [
                (pt_db.into(), pt_name.into()),
                (nt_db.into(), nt_name.into()),
            ],
            part_name,
            part_lower,
            validation,
            after,
        })
    }
    pub fn resolve(&mut self, table: &Table) -> Result<()> {
        // TiDB builds this job with SchemaName/TableName in lower case. Source
        // identities bind the operation to the tracked original names, which
        // a case-sensitive MySQL target must retain (including Unicode case).
        let i = if table.id == self.partitioned {
            0
        } else {
            ensure!(
                table.id == self.normal,
                "EXCHANGE does not affect this table"
            );
            1
        };
        self.names[i] = (table.db.clone(), table.name.clone());
        Ok(())
    }
    pub fn query(&self) -> String {
        format!(
            "ALTER TABLE {}.{} EXCHANGE PARTITION {} WITH TABLE {}.{}{}",
            quote(&self.names[0].0),
            quote(&self.names[0].1),
            quote(&self.part_name),
            quote(&self.names[1].0),
            quote(&self.names[1].1),
            if self.validation {
                ""
            } else {
                " WITHOUT VALIDATION"
            }
        )
    }
    pub fn after(&self, before: &Table) -> Result<Table> {
        let mut info: Value = serde_json::from_str(&before.fingerprint)?;
        if before.id == self.normal {
            ensure!(
                before.partition.is_none(),
                "EXCHANGE normal table is partitioned"
            );
            info["id"] = self.partition.into();
        } else {
            ensure!(
                before.id == self.partitioned,
                "EXCHANGE does not affect this table"
            );
            let parts = info["partition"]["definitions"]
                .as_array_mut()
                .context("EXCHANGE needs the old partitions")?;
            let part = parts
                .iter_mut()
                .find(|p| {
                    p["id"].as_i64() == Some(self.partition)
                        && p["name"]["O"].as_str() == Some(&self.part_name)
                })
                .context("EXCHANGE old partition identity differs")?;
            part["id"] = self.normal.into();
            ensure!(
                info["partition"]["definitions"] == self.after["partition"]["definitions"],
                "EXCHANGE changed additional partition definitions"
            );
            info = self.after.clone();
        }
        Table::from_value_mode(&info, &before.db, &before.name, before.force_replicate)
    }
    pub fn pair(&self, tables: &[Table]) -> Result<()> {
        ensure!(
            tables.len() == 2
                && tables.iter().any(|t| t.id == self.normal)
                && tables.iter().any(|t| t.id == self.partitioned),
            "EXCHANGE SQL delivery requires both participating tables in the same feed"
        );
        Ok(())
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Identities {
    tidb: bool,
    lower_case: u64,
    normal: u64,
    partition: u64,
}
fn filename(name: &str) -> Result<String> {
    let mut out = String::new();
    for c in name.chars() {
        let n = u32::from(c);
        ensure!(n <= 0xffff, "MySQL identifiers require BMP characters");
        if c.is_ascii_alphanumeric() || c == '_' {
            out.push(c);
            continue;
        }
        let mut offset = 0;
        let mut code = 0;
        for (a, b) in [
            (0xc0, 0x5ff),
            (0x1e00, 0x1fff),
            (0x2160, 0x217f),
            (0x24b0, 0x24ef),
            (0xff20, 0xff5f),
        ] {
            if (a..=b).contains(&n) {
                code = CODES[offset + (n - a) as usize];
                break;
            }
            offset += (b - a + 1) as usize;
        }
        if code != 0 {
            out.push('@');
            out.push(char::from((code / 80 + 48) as u8));
            out.push(char::from((code % 80 + 48) as u8));
        } else {
            out.push_str(&format!("@{n:04x}"));
        }
    }
    let lower = name.to_ascii_lowercase();
    let numbered = lower
        .strip_prefix("com")
        .or_else(|| lower.strip_prefix("lpt"))
        .is_some_and(|n| n.len() == 1 && matches!(n.as_bytes()[0], b'1'..=b'9'));
    if numbered || matches!(lower.as_str(), "con" | "prn" | "aux" | "nul") {
        out.push_str("@@@");
    }
    Ok(out)
}
async fn identities(down: &mut MySqlConnection, exchange: &Exchange) -> Result<Identities> {
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut *down)
        .await?;
    let tidb = version.contains("TiDB");
    let lower_case: u64 = sqlx::query_scalar("SELECT CAST(@@lower_case_table_names AS UNSIGNED)")
        .fetch_one(&mut *down)
        .await?;
    let normal;
    let partition;
    if tidb {
        normal=sqlx::query_scalar("SELECT CAST(TIDB_TABLE_ID AS UNSIGNED) FROM information_schema.tables WHERE table_schema=? AND table_name=?").bind(&exchange.names[1].0).bind(&exchange.names[1].1).fetch_one(&mut *down).await?;
        partition=sqlx::query_scalar("SELECT CAST(TIDB_PARTITION_ID AS UNSIGNED) FROM information_schema.partitions WHERE table_schema=? AND table_name=? AND partition_name=?").bind(&exchange.names[0].0).bind(&exchange.names[0].1).bind(&exchange.part_name).fetch_one(&mut *down).await?;
    } else {
        let name = |db: &str, table: &str| -> Result<String> {
            if lower_case == 0 {
                Ok(format!("{}/{}", filename(db)?, filename(table)?))
            } else {
                Ok(format!(
                    "{}/{}",
                    filename(&db.to_lowercase())?,
                    filename(&table.to_lowercase())?
                ))
            }
        };
        let nt = name(&exchange.names[1].0, &exchange.names[1].1)?;
        let pt = format!(
            "{}#p#{}",
            name(&exchange.names[0].0, &exchange.names[0].1)?,
            filename(&exchange.part_lower)?
        );
        normal = sqlx::query_scalar(
            "SELECT TABLE_ID FROM information_schema.innodb_tables WHERE BINARY NAME=?",
        )
        .bind(nt)
        .fetch_one(&mut *down)
        .await
        .context("EXCHANGE needs PROCESS access to InnoDB physical identities")?;
        partition = sqlx::query_scalar(
            "SELECT TABLE_ID FROM information_schema.innodb_tables WHERE BINARY NAME=?",
        )
        .bind(pt)
        .fetch_one(&mut *down)
        .await
        .context("EXCHANGE partition identity is unavailable")?;
    }
    ensure!(
        normal != partition && normal > 0 && partition > 0,
        "invalid target EXCHANGE identities"
    );
    Ok(Identities {
        tidb,
        lower_case,
        normal,
        partition,
    })
}
pub async fn execute(
    down: &mut MySqlConnection,
    owner: &str,
    ts: u64,
    job: &Value,
    before: &[Table],
    after: &[Table],
) -> Result<()> {
    let mut exchange = Exchange::from_job(job)?;
    exchange.pair(before)?;
    for table in before {
        exchange.resolve(table)?;
    }
    ensure!(after.len() == 2, "EXCHANGE needs both resulting schemas");
    for table in before {
        let expected = exchange.after(table)?;
        ensure!(
            after.iter().any(|t| t.source_table().is_ok_and(|source| {
                expected
                    .source_table()
                    .is_ok_and(|expected| source.fingerprint == expected.fingerprint)
            })),
            "EXCHANGE resulting schema differs from the source job"
        );
    }
    // Structural comparisons above bind the original source identities. The
    // physical witness below belongs to the sink's separately named objects.
    for table in before {
        let i = if table.id == exchange.partitioned {
            0
        } else {
            1
        };
        exchange.names[i] = (table.target_db().into(), table.target_name().into());
    }
    for t in after {
        ddl::validate(down, t).await?;
    }
    let current = identities(down, &exchange).await?;
    ensure!(
        current.tidb || job["binlog"]["TableInfo"]["partition"]["type"] != 4,
        "KEY partition EXCHANGE requires TiDB downstream: MySQL uses a different partition hash"
    );
    let saved: Option<(u64, String)> =
        sqlx::query_as("SELECT ts,identity_json FROM tidb_cdc.exchange_intents WHERE feed=?")
            .bind(owner)
            .fetch_optional(&mut *down)
            .await?;
    let saved = if let Some((saved_ts, json)) = saved {
        ensure!(
            saved_ts == ts,
            "another EXCHANGE identity intent is pending"
        );
        serde_json::from_str::<Identities>(&json)?
    } else {
        sqlx::query("INSERT INTO tidb_cdc.exchange_intents VALUES(?,?,?)")
            .bind(owner)
            .bind(ts)
            .bind(serde_json::to_string(&current)?)
            .execute(&mut *down)
            .await?;
        current
    };
    let current = identities(down, &exchange).await?;
    let swapped = Identities {
        tidb: saved.tidb,
        lower_case: saved.lower_case,
        normal: saved.partition,
        partition: saved.normal,
    };
    if current == saved {
        down.execute(worker::ddl_sql(owner, &exchange.query()).as_str())
            .await?;
        log::info!(
            "Execute DDL succeeded commitTs={ts} query={}",
            exchange.query()
        );
    } else if current != swapped {
        return Err(Fatal("EXCHANGE physical identities match neither the durable pre-state nor post-state; checkpoint and intent are retained".into()).into());
    }
    ensure!(
        identities(down, &exchange).await? == swapped,
        "EXCHANGE did not swap the expected physical identities"
    );
    for t in after {
        ddl::validate(down, t).await?;
    }
    Ok(())
}
pub async fn finish(down: &mut MySqlConnection, owner: &str, ts: u64) -> Result<()> {
    sqlx::query("DELETE FROM tidb_cdc.exchange_intents WHERE feed=? AND ts=?")
        .bind(owner)
        .bind(ts)
        .execute(down)
        .await?;
    Ok(())
}

#[cfg(test)]
#[path = "exchange/tests.rs"]
mod tests;
