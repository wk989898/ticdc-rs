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
mod tests {
    use super::*;
    #[test]
    fn native_target_route_csv_names_and_old_rows_match_go_bytes() {
        use crate::mq::routing_tests::{fixture, table, values, TS};
        let fixture = fixture();
        let table = table(&fixture);
        let mut checked = 0;
        for case in fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["protocol"] == "csv")
        {
            let cfg = Config {
                include_commit_ts: true,
                output_old_value: case["output_old_value"].as_bool().unwrap(),
                ..Default::default()
            };
            let (after, before) = values(case["kind"].as_str().unwrap());
            let actual = cfg
                .row(&table, TS, after.as_deref(), before.as_deref(), "\n")
                .unwrap();
            assert_eq!(
                actual,
                STANDARD.decode(case["value"].as_str().unwrap()).unwrap()
            );
            checked += 1;
        }
        assert_eq!(checked, 6);
    }
    #[test]
    fn enum_values_after_hidden_index_columns_use_their_own_metadata() {
        let raw: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/expression-index-table.json"
        ))
        .unwrap();
        let table = Table::from_value(&raw, "expr_probe", "t").unwrap();
        let values = vec![
            Value::from(1),
            Value::from(7),
            Value::from("AbC"),
            Value::from(2),
            Value::from("tail"),
        ];
        let row = Config::default()
            .row(&table, 1, Some(&values), None, "\n")
            .unwrap();
        assert!(String::from_utf8(row)
            .unwrap()
            .ends_with(",\"b\",\"tail\"\n"));
    }
    #[test]
    fn string_quoting_and_escape_mode_preserve_delimiters_and_null_literals() {
        let c = Config::default();
        assert_eq!(c.string("x,\"y\"\n\\N"), "\"x,\"\"y\"\"\n\\N\"");
        let mut c = Config {
            quote: String::new(),
            delimiter: "||".into(),
            ..Default::default()
        };
        c.validate().unwrap();
        assert_eq!(c.string("x||y\r\n\\N"), "x\\|\\|y\\r\\n\\\\N");
        c.null.clear();
        assert!(c.validate().is_err());
    }
}

#[cfg(test)]
mod pinned_message_tests {
    //! Literal assertion ports from v8.5.8 csv_message_test.go. These call the
    //! production string/typed-row encoder; there is no second CSV implementation.
    use super::*;
    use serde_json::json;

    #[test]
    fn original_format_with_quotes_preserves_all_three_literals() {
        let config = Config::default();
        for (input, expected) in [
            ("a,b,c", "\"a,b,c\""),
            ("\"a,b,c", "\"\"\"a,b,c\""),
            ("", "\"\""),
        ] {
            assert_eq!(config.string(input), expected);
        }
    }

    #[test]
    fn original_format_with_escape_preserves_all_six_literals() {
        for (delimiter, input, expected) in [
            (",", "abcdef", "abcdef"),
            (",", "abc\r\ndef", r"abc\r\ndef"),
            (",", r"abc\def", r"abc\\def"),
            (",", "abc,def", r"abc\,def"),
            ("***", "abc***def", r"abc\*\*\*def"),
            ("?", r"abc\def?ghi\r\n", r"abc\\def\?ghi\\r\\n"),
        ] {
            let config = Config {
                quote: String::new(),
                delimiter: delimiter.into(),
                ..Default::default()
            };
            assert_eq!(config.string(input), expected);
        }
    }

    // The Go message test starts after TiDB row conversion and assigns untyped
    // scalar columns directly. Supply equivalent public-column type metadata to
    // the Rust typed encoder. Forced keyless setup bypasses unrelated catalog
    // admission, just as constructing csvMessage does in the original test.
    fn table(name: &str, values: &[Value]) -> Table {
        let columns = values
            .iter()
            .enumerate()
            .map(|(index, value)| {
                let tp = if value.is_i64() || value.is_u64() {
                    8
                } else if value.is_f64() {
                    5
                } else {
                    253
                };
                json!({"id":index + 1,"name":{"O":format!("c{index}")},"state":5,
                "type":{"Tp":tp,"Flag":0}})
            })
            .collect::<Vec<_>>();
        Table::from_value(
            &json!({"id":20,"force_replicate":true,"cols":columns}),
            "test",
            name,
        )
        .unwrap()
    }

    #[test]
    fn original_csv_message_encode_preserves_all_nine_byte_sequences() {
        struct Case {
            table: &'static str,
            operation: &'static str,
            delimiter: &'static str,
            quote: &'static str,
            terminator: &'static str,
            commit_ts: bool,
            old_value: bool,
            values: Vec<Value>,
            expected: &'static [u8],
        }
        let cases = [
        Case {
            table: "table1", operation: "I", delimiter: ",", quote: "\"",
            terminator: "\n", commit_ts: true, old_value: false,
            values: vec![json!(123),json!("hello,world")],
            expected: b"\"I\",\"table1\",\"test\",435661838416609281,123,\"hello,world\"\n",
        },
        Case {
            table: "table2", operation: "U", delimiter: "!", quote: "",
            terminator: "\n", commit_ts: true, old_value: false,
            values: vec![json!("a!b!c"),json!("def")],
            expected: b"U!table2!test!435661838416609281!a\\!b\\!c!def\n",
        },
        Case {
            table: "table2", operation: "I", delimiter: "!", quote: "",
            terminator: "\n", commit_ts: true, old_value: true,
            values: vec![json!("a!b!c"),json!("def")],
            expected: b"I!table2!test!435661838416609281!false!a\\!b\\!c!def\n",
        },
        Case {
            table: "table3", operation: "U", delimiter: ",", quote: "\"",
            terminator: "\n", commit_ts: true, old_value: false,
            values: vec![json!("a,b,c"),json!("def"),json!("2022-08-31 17:07:00")],
            expected: b"\"U\",\"table3\",\"test\",435661838416609281,\"a,b,c\",\"def\",\"2022-08-31 17:07:00\"\n",
        },
        Case {
            table: "table4", operation: "D", delimiter: "[*]", quote: "",
            terminator: "\r\n", commit_ts: false, old_value: false,
            values: vec![json!("a[*]b[*]c"),json!("def")],
            expected: b"D[*]table4[*]test[*]a\\[\\*\\]b\\[\\*\\]c[*]def\r\n",
        },
        Case {
            table: "table5", operation: "I", delimiter: "[*]", quote: "'",
            terminator: "\n", commit_ts: false, old_value: false,
            values: vec![json!("a[*]b[*]c"),json!("def"),Value::Null,json!(12345.678)],
            expected: b"'I'[*]'table5'[*]'test'[*]'a[*]b[*]c'[*]'def'[*]\\N[*]12345.678\n",
        },
        Case {
            table: "table6", operation: "U", delimiter: ",", quote: "",
            terminator: "\n", commit_ts: true, old_value: false,
            values: vec![json!(r"a\b\c"),json!("def\n")],
            expected: b"U,table6,test,435661838416609281,a\\\\b\\\\c,def\\n\n",
        },
        Case {
            table: "table7", operation: "I", delimiter: ",", quote: "'",
            terminator: "\n", commit_ts: false, old_value: false,
            values: vec![json!("\\"),json!("\\\r"),json!("\\\\")],
            expected: b"'I','table7','test','\\','\\\r','\\\\'\n",
        },
        Case {
            table: "table8", operation: "D", delimiter: "\t", quote: "\"",
            terminator: "\n", commit_ts: true, old_value: false,
            values: vec![json!("a\tb"),json!(123.456),json!("你好，世界")],
            expected: "\"D\"\t\"table8\"\t\"test\"\t435661838416609281\t\"a\tb\"\t123.456\t\"你好，世界\"\n".as_bytes(),
        },
    ];
        for case in cases {
            let config = Config {
                delimiter: case.delimiter.into(),
                quote: case.quote.into(),
                include_commit_ts: case.commit_ts,
                output_old_value: case.old_value,
                ..Default::default()
            };
            config.validate().unwrap();
            let table = table(case.table, &case.values);
            // Go assigns operationUpdate directly without preColumns in the three
            // U cases. Rust selects U from two row images; old-value output is off
            // in every such original case, so the synthetic before image is unused.
            let (after, before) = match case.operation {
                "I" => (Some(case.values.as_slice()), None),
                "U" => {
                    assert!(!case.old_value);
                    (Some(case.values.as_slice()), Some(case.values.as_slice()))
                }
                "D" => (None, Some(case.values.as_slice())),
                other => panic!("unexpected original operation {other}"),
            };
            assert_eq!(
                config
                    .row(&table, 435661838416609281, after, before, case.terminator)
                    .unwrap(),
                case.expected,
                "{} {}",
                case.table,
                case.operation,
            );
        }
    }

    #[test]
    fn original_csv_row_conversion_uses_both_target_names() {
        let mut table = Table::from_value(
            &json!({"id":20,"force_replicate":true,"cols":[{
            "id":1,"name":{"O":"id"},"state":5,"type":{"Tp":3,"Flag":0}}]}),
            "source_db",
            "source_table",
        )
        .unwrap();
        table
            .set_target(crate::table_route::Name::new("target_db", "target_table"))
            .unwrap();
        let encoded = Config::default().row(&table, 0, Some(&[json!(1)]), None, "\n");
        assert!(encoded.is_ok());
        assert_eq!(table.target_db(), "target_db");
        assert_eq!(table.target_name(), "target_table");
        assert!(String::from_utf8(encoded.unwrap())
            .unwrap()
            .contains("\"target_table\",\"target_db\""));
        assert_eq!(
            (&table.db[..], &table.name[..], table.id),
            ("source_db", "source_table", 20)
        );
    }
}

#[cfg(test)]
mod typed_native_kv_tests {
    //! Original Go typed CSV cases start at their native rowcodec bytes. The
    //! fixture retains original partial metadata and a separate catalog bridge;
    //! synthetic table IDs and row keys are test setup, without SQL registration.
    use super::*;
    use serde_json::json;
    use sha2::{Digest, Sha256};

    fn fixture() -> Vec<Value> {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/original-csv-typed-kv-go.json"
        ))
        .unwrap()
    }

    fn decoded(group: &Value) -> (Table, Vec<Value>) {
        assert_eq!(group["kind"], "row");
        assert_eq!(group["catalog_bridge_only"], true);
        assert_eq!(group["original_column_info_unchanged"], true);
        let raw = STANDARD.decode(group["row_v2"].as_str().unwrap()).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(&raw)),
            group["row_v2_sha256"].as_str().unwrap()
        );
        let table = Table::from_value(
            &group["decode_table_info"],
            group["source_schema"].as_str().unwrap(),
            group["source_table"].as_str().unwrap(),
        )
        .unwrap();
        let mut key = table.prefix.clone();
        key.extend_from_slice(&[0x80, 0, 0, 0, 0, 0, 0, 1]);
        let values = table.wire_values(&key, &raw).unwrap();
        assert_eq!(
            values.len(),
            group["column_count"].as_u64().unwrap() as usize
        );
        (table, values)
    }

    #[test]
    fn original_typed_columns_decode_go_kv_before_csv_conversion() {
        let fixture = fixture();
        let groups = fixture.iter().filter(|row| row["kind"] == "row");
        let mut checked = 0;
        for group in groups {
            let (table, values) = decoded(group);
            let config = Config {
                delimiter: "\t".into(),
                binary_encoding_method: group["binary_encoding_method"].as_str().unwrap().into(),
                ..Default::default()
            };
            config.validate().unwrap();
            let go_record =
                String::from_utf8(STANDARD.decode(group["value"].as_str().unwrap()).unwrap())
                    .unwrap();
            let go_fields = go_record
                .strip_suffix('\n')
                .unwrap()
                .split('\t')
                .collect::<Vec<_>>();
            assert_eq!(go_fields.len(), 4 + values.len());
            for original in fixture
                .iter()
                .filter(|row| row["kind"] == "column" && row["group"] == group["group"])
            {
                let index = original["index"].as_u64().unwrap() as usize;
                let column = &table.columns[index];
                let actual = config
                    .field(column, &values[index], column.metadata())
                    .unwrap();
                // Every original fixture value lacks a literal tab/newline.
                // Use actual Go-produced scalar field bytes, including quoting,
                // rather than recomputing expected escaping with Rust code.
                if let Some(value) = original["expected"].as_str() {
                    assert!(!value.contains(['\t', '\r', '\n']));
                }
                let expected = go_fields[4 + index].to_owned();
                assert_eq!(
                    actual, expected,
                    "group {} column {} ({}) decoded from native Go KV",
                    group["group"], index, original["name"],
                );
                println!(
                    "CSV_TYPED_NATIVE_FIELD {}",
                    json!({"group":group["group"],"index":index,"name":original["name"],
                    "actual":actual,"expected":expected,"decoded_wire":values[index]})
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 44);
    }

    #[test]
    fn original_row_groups_decode_go_kv_and_match_complete_csv_bytes() {
        let fixture = fixture();
        let mut checked = 0;
        for group in fixture.iter().filter(|row| row["kind"] == "row") {
            let (table, values) = decoded(group);
            let config = Config {
                delimiter: "\t".into(),
                include_commit_ts: true,
                binary_encoding_method: group["binary_encoding_method"].as_str().unwrap().into(),
                ..Default::default()
            };
            config.validate().unwrap();
            // The original conversion root intentionally supplies identical row
            // images in its U groups. This checks the same post-filter encoder
            // boundary, rather than an upstream no-op filter or TiKV subscription.
            let (after, before) = match group["operation"].as_str().unwrap() {
                "D" => (None, Some(values.as_slice())),
                "I" => (Some(values.as_slice()), None),
                "U" => (Some(values.as_slice()), Some(values.as_slice())),
                other => panic!("unexpected original operation {other}"),
            };
            let actual = config
                .row(
                    &table,
                    group["commit_ts"].as_u64().unwrap(),
                    after,
                    before,
                    "\n",
                )
                .unwrap();
            assert_eq!(
                actual,
                STANDARD.decode(group["value"].as_str().unwrap()).unwrap(),
                "original typed row group {}",
                group["group"],
            );
            println!(
                "CSV_TYPED_NATIVE_ROW {}",
                json!({"group":group["group"],"operation":group["operation"],
                "column_count":values.len(),"value":STANDARD.encode(&actual)})
            );
            checked += 1;
        }
        assert_eq!(checked, 12);
    }

    #[test]
    fn original_mounter_json_object_text_survives_csv_field_encoding() {
        let original: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/original-mounter-rows.json"
        ))
        .unwrap();
        let case = &original["TestAllTypes"];
        let table = Table::from_value(
            &case["table_info"],
            case["schema"].as_str().unwrap(),
            case["table"].as_str().unwrap(),
        )
        .unwrap();
        let assertion = case["assertions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["reader"] == "GetJSON")
            .unwrap();
        assert_eq!(assertion["expected"], assertion["actual"]);
        let index = assertion["column_index"].as_u64().unwrap() as usize;
        let column = &table.columns[index];
        assert_eq!(column.tp, 245);
        let expected = assertion["expected"]["value"].as_str().unwrap();
        assert!(expected.starts_with('{') && !expected.contains(['\t', '\r', '\n', '\\']));
        let hex = case["value"].as_str().unwrap();
        assert_eq!(hex.len() % 2, 0);
        let raw = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect::<Vec<_>>();
        let cells = crate::codec::decode_row(&raw).unwrap();
        let wire = Value::String(crate::json::binary_text(cells[&column.id].unwrap()).unwrap());
        let config = Config {
            quote: String::new(),
            delimiter: "\t".into(),
            ..Default::default()
        };
        config.validate().unwrap();
        let actual = config.field(column, &wire, column.metadata()).unwrap();
        assert_eq!(actual, expected, "original Go JSON object text in CSV");
        println!(
            "CSV_TYPED_JSON_OBJECT {}",
            json!({"column_index":index,"expected":expected,"actual":actual,"decoded_wire":wire})
        );
    }
}

#[cfg(test)]
mod typed_scalar_tests {
    //! Match the original Go converter's values and dynamic scalar types.
    use super::scalar::Scalar;
    use super::*;
    use serde_json::json;
    use sha2::{Digest, Sha256};

    #[test]
    fn original_converter_preserves_all_44_scalar_values_and_native_types() {
        let fixture: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/original-csv-typed-kv-go.json"
        ))
        .unwrap();
        let mut checked = 0;
        for group in fixture.iter().filter(|row| row["kind"] == "row") {
            let raw = STANDARD.decode(group["row_v2"].as_str().unwrap()).unwrap();
            assert_eq!(
                format!("{:x}", Sha256::digest(&raw)),
                group["row_v2_sha256"].as_str().unwrap()
            );
            assert_eq!(group["catalog_bridge_only"], true);
            assert_eq!(group["original_column_info_unchanged"], true);
            let table = Table::from_value(
                &group["decode_table_info"],
                group["source_schema"].as_str().unwrap(),
                group["source_table"].as_str().unwrap(),
            )
            .unwrap();
            let mut key = table.prefix.clone();
            key.extend_from_slice(&[0x80, 0, 0, 0, 0, 0, 0, 1]);
            let values = table.wire_values(&key, &raw).unwrap();
            let config = Config {
                binary_encoding_method: group["binary_encoding_method"].as_str().unwrap().into(),
                ..Default::default()
            };
            for original in fixture
                .iter()
                .filter(|row| row["kind"] == "column" && row["group"] == group["group"])
            {
                let index = original["index"].as_u64().unwrap() as usize;
                let column = &table.columns[index];
                let actual = config
                    .scalar(column, &values[index], column.metadata())
                    .unwrap();
                assert_eq!(original["actual"], original["expected"]);
                assert_eq!(original["actual_go_type"], original["expected_go_type"]);
                let expected = &original["expected"];
                let (native_type, value, bits) = match &actual {
                    Scalar::Signed(value) => {
                        assert_eq!(*value, expected.as_i64().unwrap());
                        ("int64", json!(value), Value::Null)
                    }
                    Scalar::Unsigned(value) => {
                        assert_eq!(*value, expected.as_u64().unwrap());
                        ("uint64", json!(value), Value::Null)
                    }
                    Scalar::Float32(value) => {
                        let expected = expected.as_f64().unwrap() as f32;
                        assert_eq!(value.to_bits(), expected.to_bits());
                        ("float32", json!(value), json!(value.to_bits()))
                    }
                    Scalar::Float64(value) => {
                        let expected = expected.as_f64().unwrap();
                        assert_eq!(value.to_bits(), expected.to_bits());
                        ("float64", json!(value), json!(value.to_bits()))
                    }
                    Scalar::Text(value) => {
                        assert_eq!(value, expected.as_str().unwrap());
                        ("string", json!(value), Value::Null)
                    }
                    Scalar::Null => panic!("the original 44 converter inputs are non-null"),
                };
                assert_eq!(native_type, original["expected_go_type"].as_str().unwrap());
                println!(
                    "CSV_TYPED_SCALAR {}",
                    json!({"group":group["group"],"index":index,"name":original["name"],
                    "native_type":native_type,"value":value,"bits":bits})
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 44);
    }
}
