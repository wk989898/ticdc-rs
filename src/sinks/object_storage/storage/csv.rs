//! TiCDC CSV: typed fields, quoted strings, unquoted NULL, optional old rows.
pub(crate) mod decoder;
mod header;
mod scalar;
use crate::codec::{Column, Table};
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub delimiter: String,
    pub quote: String,
    pub null: String,
    pub include_commit_ts: bool,
    pub output_old_value: bool,
    pub binary_encoding_method: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub output_field_header: bool,
}
fn is_false(value: &bool) -> bool {
    !*value
}
impl Default for Config {
    fn default() -> Self {
        Self {
            delimiter: ",".into(),
            quote: "\"".into(),
            null: "\\N".into(),
            include_commit_ts: false,
            output_old_value: false,
            binary_encoding_method: "base64".into(),
            output_field_header: false,
        }
    }
}
impl Config {
    #[cfg(test)]
    pub fn header(&self, table: &Table, terminator: &str) -> Result<Vec<u8>> {
        self.header_selected(table, terminator, None)
    }
    pub(super) fn header_selected(
        &self,
        table: &Table,
        terminator: &str,
        selector: Option<&crate::filter::ColumnFilter>,
    ) -> Result<Vec<u8>> {
        if !self.output_field_header {
            return Ok(Vec::new());
        }
        // Native setHeader uses the complete original TableInfo.GetColumns(),
        // including virtual/hidden names, rather than the row's value slots.
        let info: Value = serde_json::from_str(&table.fingerprint)?;
        let names = info["cols"]
            .as_array()
            .context("missing CSV header columns")?
            .iter()
            .map(|column| {
                column["name"]["O"]
                    .as_str()
                    .context("missing CSV header column name")
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(header::encode(
            true,
            self.include_commit_ts,
            self.output_old_value,
            &self.delimiter,
            terminator,
            names
                .into_iter()
                .filter(|name| selector.is_none_or(|s| s.matches(name))),
        ))
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.delimiter.is_empty()
                && !self.delimiter.contains(['\r', '\n', '\0', '\\'])
                && !self.delimiter.chars().any(|c| self.quote.contains(c)),
            "invalid CSV delimiter"
        );
        ensure!(
            self.quote.is_empty()
                || (self.quote.len() == 1 && !self.quote.contains(['\r', '\n', '\0'])),
            "invalid CSV quote"
        );
        ensure!(
            !self.null.contains(['\r', '\n', '\0'])
                && !self.null.contains(&self.delimiter)
                && (self.quote.is_empty() || !self.null.contains(&self.quote)),
            "ambiguous CSV null marker"
        );
        ensure!(
            !self.quote.is_empty() || !self.null.is_empty(),
            "unquoted CSV cannot distinguish empty string from an empty null marker"
        );
        ensure!(
            matches!(self.binary_encoding_method.as_str(), "base64" | "hex"),
            "CSV binary-encoding-method must be base64 or hex"
        );
        Ok(())
    }
    fn string(&self, text: &str) -> String {
        if !self.quote.is_empty() {
            return format!(
                "{}{}{}",
                self.quote,
                text.replace(&self.quote, &self.quote.repeat(2)),
                self.quote
            );
        }
        let mut out = String::new();
        for c in text.chars() {
            match c {
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\\' => out.push_str("\\\\"),
                c if self.delimiter.contains(c) => {
                    if matches!(c, 'n' | 'r' | 'x') {
                        use std::fmt::Write;
                        write!(out, "\\x{:02x}", c as u8).unwrap();
                    } else {
                        out.push('\\');
                        out.push(c);
                    }
                }
                _ => out.push(c),
            }
        }
        if out == self.null {
            use std::fmt::Write;
            out.clear();
            for byte in text.bytes() {
                write!(out, "\\x{byte:02x}").unwrap();
            }
        }
        out
    }

    fn number(&self, text: String) -> String {
        if self.quote.is_empty()
            || text == self.null
            || self.delimiter.chars().any(|c| text.contains(c))
            || self.quote.chars().any(|quote| text.contains(quote))
        {
            self.string(&text)
        } else {
            text
        }
    }
    fn field(&self, col: &Column, value: &Value, meta: &Value) -> Result<String> {
        use scalar::Scalar;
        Ok(match self.scalar(col, value, meta)? {
            Scalar::Null => self.null.clone(),
            Scalar::Signed(value) => self.number(value.to_string()),
            Scalar::Unsigned(value) => self.number(value.to_string()),
            Scalar::Float32(value) => self.number(value.to_string()),
            Scalar::Float64(value) => self.number(value.to_string()),
            Scalar::Text(value) => self.string(&value),
        })
    }
    #[cfg(test)]
    pub fn row(
        &self,
        table: &Table,
        ts: u64,
        after: Option<&[Value]>,
        before: Option<&[Value]>,
        terminator: &str,
    ) -> Result<Vec<u8>> {
        self.row_selected(table, ts, after, before, terminator, None)
    }

    pub(super) fn row_selected(
        &self,
        table: &Table,
        ts: u64,
        after: Option<&[Value]>,
        before: Option<&[Value]>,
        terminator: &str,
        selector: Option<&crate::filter::ColumnFilter>,
    ) -> Result<Vec<u8>> {
        let update = after.is_some() && before.is_some();
        let mut out = String::new();
        let records = match (after, before) {
            (Some(a), Some(b)) if self.output_old_value => vec![("D", b), ("I", a)],
            (Some(a), Some(_)) => vec![("U", a)],
            (Some(a), None) => vec![("I", a)],
            (None, Some(b)) => vec![("D", b)],
            _ => anyhow::bail!("CSV row has no data"),
        };
        for (op, values) in records {
            ensure!(
                values.len() == table.columns.len(),
                "CSV column count mismatch"
            );
            let mut fields = vec![
                self.string(op),
                self.string(table.target_name()),
                self.string(table.target_db()),
            ];
            if self.include_commit_ts {
                fields.push(self.number(ts.to_string()));
            }
            if self.output_old_value {
                fields.push(self.number(update.to_string()));
            }
            for (i, col) in table.columns.iter().enumerate().filter(|(_, c)| {
                !c.virtual_generated() && selector.is_none_or(|s| s.matches(&c.name))
            }) {
                fields.push(self.field(col, &values[i], col.metadata())?);
            }
            out.push_str(&fields.join(&self.delimiter));
            out.push_str(terminator);
        }
        Ok(out.into_bytes())
    }
}

#[cfg(test)]
#[path = "csv/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "csv/pinned_message_tests.rs"]
mod pinned_message_tests;

#[cfg(test)]
#[path = "csv/typed_native_kv_tests.rs"]
mod typed_native_kv_tests;

#[cfg(test)]
#[path = "csv/typed_scalar_tests.rs"]
mod typed_scalar_tests;
