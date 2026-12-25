//! TiCDC CSV batch consumer with owned messages and lazy typed materialization.
use super::Config;
use crate::open::decoder::{RowKind, Scalar};
use anyhow::{bail, ensure, Context, Result};
#[cfg(test)]
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use serde::Serialize;
use serde_json::Value;
use std::{io::BufRead, sync::Arc};
mod command;
mod json;
mod parser;
pub(crate) mod value;
pub(crate) use command::command;

#[derive(Debug)]
pub(crate) struct DecodeFailed(pub String);
impl std::fmt::Display for DecodeFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CSV decode failed: {}", self.0)
    }
}
impl std::error::Error for DecodeFailed {}
fn failed(message: impl Into<String>) -> anyhow::Error {
    DecodeFailed(message.into()).into()
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct Record {
    pub operation: String,
    pub table: String,
    pub schema: String,
    pub commit_ts: u64,
    pub columns: Vec<Option<Vec<u8>>>,
}
impl Record {
    pub(crate) fn decode(config: &Config, fields: Vec<Option<Vec<u8>>>) -> Result<Self> {
        ensure!(fields.len() >= 4, DecodeFailed("the csv row should have at least four columns(operation-type, table-name, schema-name, commit-ts)".into()));
        let text = |index: usize| -> Result<String> {
            Ok(std::str::from_utf8(fields[index].as_deref().unwrap_or_default())?.to_owned())
        };
        let operation = text(0)?;
        ensure!(
            matches!(operation.as_str(), "I" | "D" | "U"),
            DecodeFailed(format!("invalid operation type {operation}"))
        );
        let table = text(1)?;
        let schema = text(2)?;
        let commit_ts = if config.include_commit_ts {
            let original = text(3)?;
            value::commit(&original).with_context(|| {
                DecodeFailed(format!(
                    "the 4th column({original}) of csv row should be a valid commit-ts"
                ))
            })?
        } else {
            0
        };
        let start =
            3 + usize::from(config.include_commit_ts) + usize::from(config.output_old_value);
        // The original consumer skips, but does not validate, is-updated.
        let columns = fields.into_iter().skip(start).collect();
        Ok(Self {
            operation,
            table,
            schema,
            commit_ts,
            columns,
        })
    }
}
#[derive(Debug)]
struct Schema {
    id: i64,
    source_schema: String,
    source_table: String,
    value: Value,
}
#[derive(Clone, Debug)]
pub(crate) struct Message {
    pub table_id: i64,
    pub record: Record,
    schema: Arc<Schema>,
    config: Arc<Config>,
}
#[derive(Debug, Serialize)]
pub(crate) struct Column {
    pub id: i64,
    pub name: String,
    pub mysql_type: u64,
    pub flags: u64,
    #[serde(serialize_with = "json::scalar")]
    pub value: Scalar,
}

#[derive(Debug, Serialize)]
pub(crate) struct Event {
    pub table_id: i64,
    pub physical_table_id: i64,
    pub start_ts: u64,
    pub commit_ts: u64,
    pub schema: String,
    pub table: String,
    pub kind: RowKind,
    pub columns: Vec<Column>,
    #[cfg(test)]
    #[serde(skip)]
    metadata: Arc<Schema>,
}

#[cfg(test)]
impl Event {
    pub(crate) fn table_info(&self) -> &Value {
        &self.metadata.value
    }
}
impl Message {
    pub(crate) fn materialize(&self) -> Result<Event> {
        let columns = self.schema.value["cols"]
            .as_array()
            .context("missing CSV table columns")?;
        ensure!(
            columns.len() == self.record.columns.len(),
            DecodeFailed(format!(
                "the column length of csv message {} doesn't equal to that of tableInfo {}",
                self.record.columns.len(),
                columns.len()
            ))
        );
        let mut values = Vec::with_capacity(columns.len());
        for (column, raw) in columns.iter().zip(&self.record.columns) {
            values.push(Column {
                id: column["id"].as_i64().context("missing CSV column ID")?,
                name: column["name"]["O"]
                    .as_str()
                    .context("missing CSV column name")?
                    .to_owned(),
                mysql_type: column["type"]["Tp"]
                    .as_u64()
                    .context("missing CSV column type")?,
                flags: column["type"]["Flag"].as_u64().unwrap_or(0),
                value: value::scalar(column, raw.as_deref(), &self.config.binary_encoding_method)
                    .with_context(|| {
                    DecodeFailed("convert CSV field to native MySQL value".into())
                })?,
            });
        }
        Ok(Event {
            table_id: self.table_id,
            physical_table_id: 0,
            start_ts: self.record.commit_ts,
            commit_ts: self.record.commit_ts,
            schema: self.schema.source_schema.clone(),
            table: self.schema.source_table.clone(),
            kind: if self.record.operation == "D" {
                RowKind::Delete
            } else {
                RowKind::Insert
            },
            columns: values,
            #[cfg(test)]
            metadata: self.schema.clone(),
        })
    }
}

pub(crate) struct Decoder<R> {
    parser: parser::Parser<R>,
    config: Arc<Config>,
    schema: Arc<Schema>,
    current: Record,
    closed: bool,
}
impl<R: BufRead> Decoder<R> {
    pub(crate) fn new(
        config: Config,
        table_info: Value,
        source_schema: &str,
        input: R,
        terminator: &str,
        limit: usize,
    ) -> Result<Self> {
        let id = table_info["id"].as_i64().context("missing CSV table ID")?;
        let source_table = table_info["name"]["O"]
            .as_str()
            .context("missing CSV table name")?
            .to_owned();
        let columns = table_info["cols"]
            .as_array()
            .context("missing CSV table columns")?;
        let mut parser =
            parser::Parser::new(input, &config.delimiter, &config.quote, terminator, limit)?;
        if config.output_field_header {
            let header = parser
                .record_fields(None)?
                .context("CSV header is missing")?;
            ensure!(
                header.len() >= columns.len(),
                DecodeFailed("CSV header has fewer names than table columns".into())
            );
            for (field, column) in header[header.len() - columns.len()..].iter().zip(columns) {
                let actual = crate::filter::simple_lowercase(std::str::from_utf8(
                    field.as_deref().context("null CSV header")?,
                )?);
                let original = column["name"]["O"]
                    .as_str()
                    .context("missing CSV column name")?;
                let expected = column["name"]["L"]
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| crate::filter::simple_lowercase(original).into_owned());
                ensure!(
                    actual == expected,
                    DecodeFailed("check column name order failed".into())
                );
            }
        }
        Ok(Self {
            parser,
            config: Arc::new(config),
            schema: Arc::new(Schema {
                id,
                source_schema: source_schema.to_owned(),
                source_table,
                value: table_info,
            }),
            current: Record {
                operation: "I".into(),
                ..Default::default()
            },
            closed: false,
        })
    }
    /// Like the original CSV HasNext, each call advances a record. It is not a
    /// cached peek. A previously returned owned message stays valid.
    pub(crate) fn has_next(&mut self) -> Result<bool> {
        if self.closed {
            return Ok(false);
        }
        let fields = match self.parser.record_fields(Some(self.config.null.as_bytes())) {
            Ok(fields) => fields,
            Err(error) => {
                self.closed = true;
                return Err(error);
            }
        };
        let Some(fields) = fields else {
            self.closed = true;
            return Ok(false);
        };
        self.current = match Record::decode(&self.config, fields) {
            Ok(row) => row,
            Err(error) => {
                self.closed = true;
                return Err(error);
            }
        };
        Ok(true)
    }
    pub(crate) fn next_message(&self) -> Result<Message> {
        ensure!(
            !self.closed,
            DecodeFailed("batch decoder is closed, cannot fetch the next DML event".into())
        );
        Ok(Message {
            table_id: self.schema.id,
            record: self.current.clone(),
            schema: self.schema.clone(),
            config: self.config.clone(),
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::codec::Table;
    use serde_json::json;
    use std::io::{BufReader, Cursor};

    pub(crate) fn observations(root: &str) -> Vec<Value> {
        include_str!("../../../../../tests/fixtures/original-csv-remaining.jsonl")
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|row| row["root"] == root)
            .collect()
    }
    pub(crate) fn bytes(value: &Value) -> Vec<u8> {
        STANDARD.decode(value.as_str().unwrap_or("")).unwrap()
    }
    pub(crate) fn config(raw: &Value) -> Config {
        Config {
            delimiter: raw["Delimiter"].as_str().unwrap().into(),
            quote: raw["Quote"].as_str().unwrap().into(),
            null: raw["NullString"].as_str().unwrap().into(),
            include_commit_ts: raw["IncludeCommitTs"].as_bool().unwrap(),
            output_old_value: raw["OutputOldValue"].as_bool().unwrap(),
            binary_encoding_method: raw["BinaryEncodingMethod"].as_str().unwrap().into(),
            output_field_header: raw["CSVOutputFieldHeader"].as_bool().unwrap(),
        }
    }
    fn count(root: &str) -> usize {
        observations(root)
            .iter()
            .filter(|r| r["kind"] == "assertion")
            .count()
    }
    fn report(root: &str, fields: usize, packets: usize, errors: usize) {
        println!(
            "CSV_CONTRACT_CASE {}",
            json!({"root":root,"original_dynamic_assertions":count(root),"native_fields_checked":fields,"original_packets_checked":packets,"original_decode_errors_checked":errors})
        );
    }
    pub(crate) fn source(raw: &Value) -> (Table, Vec<Value>) {
        let table = Table::from_value_mode(
            &raw["table_info"],
            raw["source_schema"].as_str().unwrap(),
            raw["source_table"].as_str().unwrap(),
            true,
        )
        .unwrap();
        let row = &raw["rows"][0]["after"];
        let mut key = table.prefix.clone();
        key.extend_from_slice(&(row["handle"].as_i64().unwrap() as u64 ^ (1 << 63)).to_be_bytes());
        let values = table.wire_values(&key, &bytes(&row["row_v2"])).unwrap();
        assert_eq!(values.len(), row["columns"].as_array().unwrap().len());
        for (value, column) in values.iter().zip(row["columns"].as_array().unwrap()) {
            assert_eq!(value, &column["value"]);
        }
        (table, values)
    }
    fn native(event: &Event, expected: &Value) -> usize {
        assert_eq!(
            event.physical_table_id,
            expected["table_id"].as_i64().unwrap()
        );
        assert_eq!(
            event.table_id,
            expected["table_info"]["id"].as_i64().unwrap()
        );
        assert_eq!(event.start_ts, expected["commit_ts"].as_u64().unwrap());
        assert_eq!(event.commit_ts, event.start_ts);
        assert_eq!(event.schema, expected["schema"].as_str().unwrap());
        assert_eq!(event.table, expected["table"].as_str().unwrap());
        assert_eq!(event.table_info(), &expected["table_info"]);
        let expected_row = &expected["rows"][0];
        let deleted = expected_row["row_type"] == 0;
        assert_eq!(
            event.kind,
            if deleted {
                RowKind::Delete
            } else {
                RowKind::Insert
            }
        );
        let row = &expected_row[if deleted { "before" } else { "after" }];
        let original = row["columns"].as_array().unwrap();
        assert_eq!(event.columns.len(), original.len());
        let bytes = bytes(&row["row_v2"]);
        let cells = crate::codec::decode_row(&bytes).unwrap();
        for (column, reference) in event.columns.iter().zip(original) {
            assert_eq!(column.id, reference["id"].as_i64().unwrap());
            assert_eq!(column.name, reference["name"].as_str().unwrap());
            assert_eq!(column.mysql_type, reference["type"].as_u64().unwrap());
            assert_eq!(column.flags, reference["flags"].as_u64().unwrap());
            match &column.value {
                Scalar::Null => assert!(reference["value"].is_null()),
                Scalar::Signed(value) => assert_eq!(Some(*value), reference["value"].as_i64()),
                Scalar::Unsigned(value) => assert_eq!(Some(*value), reference["value"].as_u64()),
                Scalar::Bytes(value) | Scalar::Json(value) => {
                    assert_eq!(Some(value.as_slice()), cells[&(column.id as u64)])
                }
                Scalar::DateTime(value) => {
                    assert_eq!(
                        format!("{:04}-{:02}-{:02}", value.year, value.month, value.day),
                        reference["source_text"].as_str().unwrap()
                    );
                    assert_eq!(
                        (value.hour, value.minute, value.second, value.micro),
                        (0, 0, 0, 0)
                    );
                }
                other => panic!("unhandled original CSV scalar {other:?}"),
            }
        }
        original.len()
    }

    #[test]
    fn original_csv_batch_decoder() {
        let root = "TestCSVBatchDecoder";
        let records = observations(root);
        let first = &records[0]["data"];
        assert_eq!(records[0]["kind"], "new_decoder");
        let raw = bytes(&first["value"]);
        // One-byte buffering forces every delimiter and native scalar through the
        // streaming path instead of relying on a complete input block.
        let mut decoder = Decoder::new(
            config(&first["config"]),
            first["table_info"].clone(),
            first["source_schema"].as_str().unwrap(),
            BufReader::with_capacity(1, Cursor::new(raw)),
            "\n",
            4096,
        )
        .unwrap();
        let mut last = None;
        let mut fields = 0;
        for record in &records {
            let data = &record["data"];
            match record["kind"].as_str().unwrap() {
                "has_next" => assert_eq!(
                    decoder.has_next().unwrap(),
                    data["exists"].as_bool().unwrap()
                ),
                "decoded_dml_message" => {
                    let actual = decoder.next_message().unwrap();
                    assert_eq!(actual.table_id, data["table_id"].as_i64().unwrap());
                    assert_eq!(actual.record.commit_ts, data["commit_ts"].as_u64().unwrap());
                    assert_eq!(actual.record.schema, data["schema"].as_str().unwrap());
                    assert_eq!(actual.record.table, data["table"].as_str().unwrap());
                    assert_eq!(
                        data["row_type"],
                        if actual.record.operation == "D" { 0 } else { 1 }
                    );
                    last = Some(actual);
                }
                "materialized_dml" => {
                    fields += native(&last.as_ref().unwrap().materialize().unwrap(), data)
                }
                "new_decoder" | "assertion" => (),
                other => panic!("unexpected original CSV call {other}"),
            }
        }
        assert!(!decoder.has_next().unwrap());
        assert!(decoder.next_message().unwrap_err().is::<DecodeFailed>());
        assert_eq!(fields, 25);
        report(root, fields, 0, 0);
    }
    #[test]
    fn original_csv_message_decode() {
        let root = "TestCSVMessageDecode";
        let mut last_error = None;
        let mut errors = 0;
        for record in observations(root) {
            let data = &record["data"];
            if record["kind"] == "decode_message" {
                let fields = data["input_datums"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| {
                        if v["datum_kind"] == 0 {
                            None
                        } else {
                            Some(v["value"]["value"].as_str().unwrap().as_bytes().to_vec())
                        }
                    })
                    .collect();
                let actual = Record::decode(&config(&data["config"]), fields);
                if data["error"].is_null() {
                    let actual = actual.unwrap();
                    assert_eq!(actual.commit_ts, data["commit_ts"].as_u64().unwrap());
                    assert_eq!(actual.operation, data["operation"].as_str().unwrap());
                    assert_eq!(actual.table, data["table"].as_str().unwrap());
                    assert_eq!(actual.schema, data["schema"].as_str().unwrap());
                    let expected = data["columns"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|v| v.as_str().map(|s| s.as_bytes().to_vec()))
                        .collect::<Vec<_>>();
                    assert_eq!(actual.columns, expected);
                    last_error = None;
                } else {
                    let error = actual.unwrap_err();
                    assert!(error.is::<DecodeFailed>());
                    last_error = Some(error.to_string());
                    errors += 1;
                }
            } else if data["helper"] == "Contains" {
                assert!(last_error
                    .as_ref()
                    .unwrap()
                    .contains(data["arguments"][1]["value"].as_str().unwrap()));
            }
        }
        assert_eq!(errors, 2);
        report(root, 0, 0, errors);
    }
    #[test]
    fn original_csv_batch_codec() {
        let root = "TestCSVBatchCodec";
        let mut cfg = None;
        let mut pending = Vec::new();
        let mut packets = 0;
        let mut fields = 0;
        for record in observations(root) {
            let data = &record["data"];
            match record["kind"].as_str().unwrap() {
                "new_encoder" => cfg = Some(config(&data["config"])),
                "append_txn" => {
                    let input = &data["input"];
                    let (table, values) = source(input);
                    fields += values.len();
                    pending.push(
                        cfg.as_ref()
                            .unwrap()
                            .row(
                                &table,
                                input["commit_ts"].as_u64().unwrap(),
                                Some(&values),
                                None,
                                "\n",
                            )
                            .unwrap(),
                    );
                }
                "build" => {
                    let original = data["messages"].as_array().unwrap();
                    assert_eq!(original.len(), pending.len());
                    for (value, reference) in pending.drain(..).zip(original) {
                        assert_eq!(value, bytes(&reference["value"]));
                        assert!(reference["key"].is_null());
                        assert_eq!(reference["rows"], 1);
                        assert_eq!(
                            value.len() + 36,
                            reference["length"].as_u64().unwrap() as usize
                        );
                        packets += 1;
                    }
                }
                "assertion" => (),
                other => panic!("unexpected CSV encoder call {other}"),
            }
        }
        assert!(pending.is_empty());
        assert_eq!((packets, fields), (2, 2));
        report(root, fields, packets, 0);
    }

    #[test]
    fn streaming_tokens_preserve_quoted_null_literal_backslashes_and_invalid_utf8() {
        let input = b" \n\n<<left||middle\nright<<<<tail<<||\\N||\xff@@next||\\n||\xfe@@";
        let mut parser = parser::Parser::new(
            BufReader::with_capacity(1, Cursor::new(input)),
            "||",
            "<<",
            "@@",
            256,
        )
        .unwrap();
        // Leading spaces/newlines belong to the first field when the terminator
        // is @@; use a separate default-newline lexer for blank-line behavior.
        assert!(parser.record().is_err());
        let mut parser = parser::Parser::new(
            BufReader::with_capacity(1, Cursor::new(&input[3..])),
            "||",
            "<<",
            "@@",
            256,
        )
        .unwrap();
        assert_eq!(
            parser.record().unwrap().unwrap(),
            vec![
                b"left||middle\nright<<tail".to_vec(),
                b"\\N".to_vec(),
                vec![255]
            ]
        );
        assert_eq!(
            parser.record().unwrap().unwrap(),
            vec![b"next".to_vec(), b"\\n".to_vec(), vec![254]]
        );
        assert!(parser.record().unwrap().is_none());
        let mut parser =
            parser::Parser::new(Cursor::new(b" \n\n\"\\N\",\\N,\"\"\n"), ",", "\"", "\n", 64)
                .unwrap();
        assert_eq!(
            parser.record().unwrap().unwrap(),
            vec![b"\\N".to_vec(), b"\\N".to_vec(), vec![]]
        );
        let records = observations("TestCSVBatchDecoder");
        let data = &records[0]["data"];
        let mut decoder = Decoder::new(
            config(&data["config"]),
            data["table_info"].clone(),
            "hr",
            Cursor::new(b"I,employee,hr,1,101,\"\\N\",\\N,2014-06-04,\\N\n"),
            "\n",
            128,
        )
        .unwrap();
        assert!(decoder.has_next().unwrap());
        let event = decoder.next_message().unwrap().materialize().unwrap();
        assert_eq!(event.columns[1].value, Scalar::Bytes(b"\\N".to_vec()));
        for index in [2, 4] {
            assert_eq!(event.columns[index].value, Scalar::Null);
        }
    }

    #[test]
    fn storage_csv_round_trips_null_markers_and_unquoted_escapes() {
        let mut raw = observations("TestCSVBatchDecoder")[0]["data"]["table_info"].clone();
        let column = &mut raw["cols"][0];
        column["type"]["Tp"] = json!(15);
        column["type"]["Charset"] = json!("utf8mb4");
        column["type"]["Collate"] = json!("utf8mb4_bin");
        column["type"]["Flag"] = json!(0);
        raw["cols"].as_array_mut().unwrap().truncate(1);
        raw["pk_is_handle"] = json!(false);
        raw["is_common_handle"] = json!(false);
        raw["index_info"] = json!([]);
        let table = Table::from_value_mode(&raw, "hr", "employee", true).unwrap();
        for (quote, delimiter, marker) in [
            ("\"", ",", "\\N"),
            ("\"", ",", ""),
            ("", "||", "\\N"),
            ("", ",", "NULL"),
            ("", ",", "\\n"),
            ("", "x", "NULL"),
        ] {
            let cfg = Config {
                quote: quote.into(),
                delimiter: delimiter.into(),
                null: marker.into(),
                ..Config::default()
            };
            cfg.validate().unwrap();
            for value in [
                None,
                Some(marker),
                Some(""),
                Some("x61|\\N,\n\r||"),
                Some("a|"),
            ] {
                let row = cfg
                    .row(&table, 20, Some(&[json!(value)]), None, "\r\n")
                    .unwrap();
                let mut decoder = Decoder::new(
                    cfg.clone(),
                    raw.clone(),
                    "hr",
                    BufReader::with_capacity(1, Cursor::new(row)),
                    "\r\n",
                    4096,
                )
                .unwrap();
                assert!(decoder.has_next().unwrap());
                let event = decoder.next_message().unwrap().materialize().unwrap();
                let expected =
                    value.map_or(Scalar::Null, |text| Scalar::Bytes(text.as_bytes().to_vec()));
                assert_eq!(
                    event.columns[0].value, expected,
                    "{quote:?} {delimiter:?} {marker:?}"
                );
                assert!(!decoder.has_next().unwrap());
            }
        }
    }
    #[test]
    fn header_and_lazy_owned_messages_preserve_advancement_and_record_limits() {
        let records = observations("TestCSVBatchDecoder");
        let data = &records[0]["data"];
        let mut cfg = config(&data["config"]);
        cfg.output_field_header = true;
        let mut raw =
            b"operation,table,schema,ts,ID,LASTNAME,FIRSTNAME,HIREDATE,OFFICELOCATION\n".to_vec();
        raw.extend(bytes(&data["value"]));
        let mut decoder = Decoder::new(
            cfg,
            data["table_info"].clone(),
            "hr",
            Cursor::new(raw),
            "\n",
            256,
        )
        .unwrap();
        assert!(decoder.has_next().unwrap());
        let first = decoder.next_message().unwrap();
        assert!(decoder.has_next().unwrap());
        let second = decoder.next_message().unwrap();
        assert_eq!(first.record.commit_ts, 433305438660591626);
        assert_eq!(second.record.commit_ts, 433305438660591627);
        assert_eq!(decoder.next_message().unwrap().record, second.record);
        assert_eq!(
            first.materialize().unwrap().commit_ts,
            first.record.commit_ts
        );
        assert!(decoder.has_next().unwrap());
        assert!(decoder.has_next().unwrap());
        assert_eq!(
            decoder.next_message().unwrap().record.commit_ts,
            433305438660591630
        );
        assert_eq!(decoder.next_message().unwrap().record.operation, "I");
        assert!(decoder.has_next().unwrap());
        assert_eq!(decoder.next_message().unwrap().record.operation, "U");
        assert!(!decoder.has_next().unwrap());
        let original = records
            .iter()
            .find(|r| r["kind"] == "materialized_dml")
            .unwrap();
        assert_eq!(native(&first.materialize().unwrap(), &original["data"]), 5);
        for bad in [
            b"\"unterminated".as_slice(),
            b"\"closed\"junk\n",
            b"plain\"quote\n",
            b"01234567890123456789\n",
        ] {
            let mut parser = parser::Parser::new(Cursor::new(bad), ",", "\"", "\n", 16).unwrap();
            assert!(parser.record().unwrap_err().is::<DecodeFailed>());
        }
        let mut parser =
            parser::Parser::new(Cursor::new(b"12345678\n12345678\n"), ",", "\"", "\n", 9).unwrap();
        assert!(parser.record().unwrap().is_some());
        assert!(parser.record().unwrap().is_some());
        assert!(parser.record().unwrap().is_none());
    }
    #[test]
    fn mysql_types_use_schema_flags_binary_encoding_and_native_scalar_values() {
        let column = |tp, flag, charset: &str| json!({"type":{"Tp":tp,"Flag":flag,"Charset":charset,"Collate":"utf8mb4_bin","Elems":["first","second","third"]}});
        assert_eq!(
            value::scalar(&column(8, 32, "binary"), Some(b"18446744073709551615"), "").unwrap(),
            Scalar::Unsigned(u64::MAX)
        );
        assert_eq!(
            value::scalar(&column(8, 0, "binary"), Some(b"-9223372036854775808"), "").unwrap(),
            Scalar::Signed(i64::MIN)
        );
        assert_eq!(
            value::scalar(&column(13, 32, "binary"), Some(b"2026"), "").unwrap(),
            Scalar::Signed(2026)
        );
        assert_eq!(
            value::scalar(&column(252, 128, "binary"), Some(b"AP8=\r\n"), "base64").unwrap(),
            Scalar::Bytes(vec![0, 255])
        );
        assert_eq!(
            value::scalar(&column(254, 128, "binary"), Some(b"00Ff"), "hex").unwrap(),
            Scalar::Bytes(vec![0, 255])
        );
        assert_eq!(
            value::scalar(&column(15, 0, "utf8mb4"), Some(&[255]), "").unwrap(),
            Scalar::Bytes(vec![255])
        );
        assert_eq!(
            value::scalar(&column(247, 0, "utf8mb4"), Some(b"second"), "").unwrap(),
            Scalar::Enum(2)
        );
        assert_eq!(
            value::scalar(&column(247, 0, "utf8mb4"), Some(b"0x2"), "").unwrap(),
            Scalar::Enum(2)
        );
        assert_eq!(
            value::scalar(&column(248, 0, "utf8mb4"), Some(b"third,first,first"), "").unwrap(),
            Scalar::Set(5)
        );
        assert_eq!(
            value::scalar(&column(248, 0, "utf8mb4"), Some(b"0b101"), "").unwrap(),
            Scalar::Set(5)
        );
        for invalid in ["+1", "-1", "1_0", "18446744073709551616"] {
            assert!(value::commit(invalid).is_err());
        }
        assert_eq!(value::commit("18446744073709551615").unwrap(), u64::MAX);
        assert!(value::scalar(&column(252, 128, "binary"), Some(b"AA=="), "").is_err());
        assert!(value::scalar(&column(248, 0, "utf8mb4"), Some(b"8"), "").is_err());
    }
    #[tokio::test]
    async fn command_streams_original_rows_and_merges_only_valid_csv_options() {
        let root = std::env::temp_dir().join(format!("csv-options-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let path = root.join("options.json");
        std::fs::write(&path, br#"{"include_commit_ts":true,"terminator":"\n"}"#).unwrap();
        let (cfg, term) = command::options(Some(path.to_str().unwrap())).unwrap();
        let records = observations("TestCSVBatchDecoder");
        let data = &records[0]["data"];
        let mut output = Vec::new();
        command::decode(
            Cursor::new(bytes(&data["value"])),
            &mut output,
            cfg,
            data["table_info"].clone(),
            "hr",
            &term,
            4096,
        )
        .unwrap();
        let rows = String::from_utf8(output)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 5);
        assert_eq!(rows[0]["table_id"], 114);
        assert_eq!(rows[0]["physical_table_id"], 0);
        assert_eq!(rows[2]["kind"], "delete");
        assert_eq!(
            rows[0]["columns"][1]["value"]["value"],
            json!([83, 109, 105, 116, 104])
        );
        std::fs::write(&path, br#"{"unknown_csv_option":true}"#).unwrap();
        assert!(command::options(Some(path.to_str().unwrap())).is_err());
        crate::server::command(&["decode-csv".into(), "--help".into()])
            .await
            .unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    // The source-window test uses the real file backend and production publisher.
    // A fixed cached schema version isolates it from SQL registry admission.
    pub(crate) async fn file_sink(
        root: &std::path::Path,
        table: &Table,
    ) -> Arc<crate::storage::Storage> {
        use crate::storage::{file, Backend, Spec, Storage};
        let mut spec = Spec::parse(&format!(
            "file://{}?protocol=csv&include-commit-ts=true",
            root.display()
        ))
        .unwrap();
        spec.terminator = "\n".into();
        spec.date_separator = "none".into();
        let store = Backend::File(file::Store::open(&spec.uri).await.unwrap());
        let pool = sqlx::mysql::MySqlPoolOptions::new()
            .connect_lazy("mysql://root@127.0.0.1:1/unused")
            .unwrap();
        let sink = Storage::new(spec, "CSV-original", pool, store, String::new()).unwrap();
        sink.session
            .lock()
            .await
            .versions
            .insert(crate::storage::schema_identity(table).unwrap(), 123);
        Arc::new(sink)
    }
    pub(crate) fn csv_files(root: &std::path::Path) -> Vec<(std::path::PathBuf, Vec<u8>)> {
        let mut result = Vec::new();
        if !root.exists() {
            return result;
        }
        for entry in std::fs::read_dir(root).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                result.extend(csv_files(&path));
            } else if path.extension().is_some_and(|v| v == "csv") {
                let raw = std::fs::read(&path).unwrap();
                result.push((path, raw));
            }
        }
        result.sort();
        result
    }
    pub(crate) async fn invalidate_metadata(sink: &crate::storage::Storage) {
        sink.put(
            "metadata",
            b"invalid".to_vec(),
            object_store::PutMode::Create,
        )
        .await
        .unwrap();
    }
}

#[cfg(test)]
mod json_tests {
    use super::*;
    use serde_json::json;
    use std::io::{BufReader, Cursor};

    #[test]
    fn command_json_preserves_all_native_float_bits_nonfinite_categories_and_errors() {
        let mut converted = 0;
        let mut rejected = 0;
        let mut nonfinite = [[0usize; 3]; 2];
        let mut negative_zero = [0usize; 2];
        for line in
            include_str!("../../../../../tests/fixtures/csv-float-native-matrix.jsonl").lines()
        {
            let reference: Value = serde_json::from_str(line).unwrap();
            if reference["kind"] != "scalar" {
                continue;
            }
            let input = reference["input"].as_str().unwrap();
            let tp = reference["field_type"]["Tp"].as_u64().unwrap();
            let metadata = json!({"id":114,"name":{"O":"matrix","L":"matrix"},"cols":[
                {"id":9,"name":{"O":"f","L":"f"},"type":reference["field_type"]}
            ]});
            let csv = format!(
                "\"I\",\"matrix\",\"float_json_ref\",{},\"{}\"\n",
                u64::MAX,
                input.replace('"', "\"\"")
            );
            let mut output = Vec::new();
            let result = command::decode(
                BufReader::with_capacity(1, Cursor::new(csv.into_bytes())),
                &mut output,
                Config {
                    include_commit_ts: true,
                    ..Default::default()
                },
                metadata,
                "float_json_ref",
                "\n",
                4096,
            );
            let error = result.as_ref().err().map(|e| format!("{e:#}"));
            if reference["conversion_completed"] == true {
                result.unwrap_or_else(|e| panic!("{} input={input:?}: {e:#}", reference["label"]));
                assert!(output.ends_with(b"\n"));
                let row: Value = serde_json::from_slice(&output).unwrap();
                assert_eq!(row["table_id"], 114);
                assert_eq!(row["physical_table_id"], 0);
                assert_eq!(row["schema"], "float_json_ref");
                assert_eq!(row["table"], "matrix");
                assert_eq!(row["kind"], "insert");
                assert_eq!(row["commit_ts"].as_u64(), Some(u64::MAX));
                assert_eq!(row["start_ts"], row["commit_ts"]);
                let column = &row["columns"][0];
                assert_eq!(row["columns"].as_array().unwrap().len(), 1);
                assert_eq!(column["id"], 9);
                assert_eq!(column["name"], "f");
                assert_eq!(column["mysql_type"], tp);
                assert_eq!(column["flags"], reference["field_type"]["Flag"]);
                let index = (tp - 4) as usize;
                let bits = reference["float_bits"].as_u64().unwrap();
                let number = if tp == 4 {
                    f64::from(f32::from_bits(bits as u32))
                } else {
                    f64::from_bits(bits)
                };
                let scalar = &column["value"];
                assert_eq!(scalar["kind"], if tp == 4 { "float32" } else { "float64" });
                if number.is_finite() {
                    let actual = scalar["value"].as_f64().unwrap();
                    let actual_bits = if tp == 4 {
                        u64::from((actual as f32).to_bits())
                    } else {
                        actual.to_bits()
                    };
                    assert_eq!(actual_bits, bits, "{}", reference["label"]);
                    if number == 0.0 && number.is_sign_negative() {
                        negative_zero[index] += 1;
                    }
                } else {
                    let category = if number.is_nan() {
                        0
                    } else if number.is_sign_negative() {
                        2
                    } else {
                        1
                    };
                    assert_eq!(
                        scalar["value"],
                        ["NaN", "+Inf", "-Inf"][category],
                        "{}",
                        reference["label"]
                    );
                    nonfinite[index][category] += 1;
                }
                converted += 1;
            } else {
                assert!(result.is_err(), "{}", reference["label"]);
                assert!(output.is_empty(), "{}", reference["label"]);
                assert!(error
                    .as_ref()
                    .unwrap()
                    .contains("convert CSV field to native MySQL value"));
                rejected += 1;
            }
            println!(
                "CSV_FLOAT_JSON_CASE {}",
                json!({"label":reference["label"],"type":tp,"output":String::from_utf8(output).unwrap(),"error":error})
            );
        }
        assert_eq!((converted, rejected), (1521, 481));
        assert!(nonfinite.iter().all(|v| v.iter().all(|&n| n > 0)));
        assert!(negative_zero.iter().all(|&n| n > 0));
        println!(
            "CSV_FLOAT_JSON_MATRIX {}",
            json!({"cases":2002,"converted":converted,"rejected":rejected,"nonfinite_nan_posinf_neginf":nonfinite,"negative_zero":negative_zero,"one_byte_streaming":true,"new_original_root_credit":0})
        );
    }

    #[test]
    fn csv_json_keeps_other_scalar_bytes_and_shared_open_serialization() {
        let values = [
            Scalar::Null,
            Scalar::Signed(i64::MIN),
            Scalar::Signed(i64::MAX),
            Scalar::Unsigned(u64::MAX),
            Scalar::Float32(0.0),
            Scalar::Float32(-0.0),
            Scalar::Float32(f32::from_bits(1)),
            Scalar::Float32(f32::MAX),
            Scalar::Float64(0.0),
            Scalar::Float64(-0.0),
            Scalar::Float64(f64::from_bits(1)),
            Scalar::Float64(f64::MAX),
            Scalar::Bytes(vec![0, 255, 128, 34, 92, 10]),
            Scalar::Bytes(b"NaN,+Inf,-Inf,null".to_vec()),
            Scalar::Decimal("12345678901234567890.123456789".into()),
            Scalar::DateTime(crate::open::decoder::DateTime {
                year: 2026,
                month: 11,
                day: 28,
                hour: 13,
                minute: 14,
                second: 15,
                micro: 123456,
            }),
            Scalar::DurationMicros(-3_020_399_000_000),
            Scalar::Bit(u64::MAX),
            Scalar::Enum(3),
            Scalar::Set(u64::MAX),
            Scalar::Json(br#"{"NaN":"+Inf"}"#.to_vec()),
            Scalar::Vector(vec![0, 0, 0, 0]),
        ];
        #[derive(serde::Deserialize)]
        struct RawColumn {
            value: Box<serde_json::value::RawValue>,
        }
        for (index, value) in values.into_iter().enumerate() {
            let original = serde_json::to_string(&value).unwrap();
            let column = Column {
                id: 9,
                name: "v\"\\".into(),
                mysql_type: 5,
                flags: u64::MAX,
                value,
            };
            let encoded = serde_json::to_vec(&column).unwrap();
            let actual: RawColumn = serde_json::from_slice(&encoded).unwrap();
            assert_eq!(actual.value.get(), original);
            let row: Value = serde_json::from_slice(&encoded).unwrap();
            assert_eq!(row.as_object().unwrap().len(), 5);
            assert_eq!(row["id"], 9);
            assert_eq!(row["name"], "v\"\\");
            assert_eq!(row["mysql_type"], 5);
            assert_eq!(row["flags"].as_u64(), Some(u64::MAX));
            println!(
                "CSV_JSON_UNCHANGED_CASE {}",
                json!({"index":index,"original_scalar":original,"csv_scalar":actual.value.get()})
            );
        }
        for (width, value) in [
            (32, Scalar::Float32(f32::INFINITY)),
            (64, Scalar::Float64(f64::NEG_INFINITY)),
        ] {
            let original = serde_json::to_value(value).unwrap();
            assert_eq!(
                original["kind"],
                if width == 32 { "float32" } else { "float64" }
            );
            assert!(original["value"].is_null());
        }
        println!("CSV_JSON_UNCHANGED_SCALARS 22;shared Open nonfinite serialization preserved");
    }
}

#[cfg(test)]
mod scalar_boundary_tests {
    use super::*;
    use serde_json::json;
    use std::io::{BufReader, Cursor};

    fn records() -> Vec<Value> {
        include_str!("../../../../../tests/fixtures/csv-native-scalar-boundaries.jsonl")
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
    fn decoded_hex(text: &str) -> Vec<u8> {
        text.as_bytes()
            .chunks_exact(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }
    fn native_scalar(actual: &Scalar, reference: &Value) {
        let raw = STANDARD
            .decode(reference["native_row_v2"].as_str().unwrap())
            .unwrap();
        let cells = crate::codec::decode_row(&raw).unwrap();
        let cell = cells[&1].unwrap();
        match actual {
            Scalar::Null => assert!(reference["null"].as_bool().unwrap()),
            Scalar::Signed(v) => assert_eq!(Some(*v), reference["signed"].as_i64()),
            Scalar::Unsigned(v) => assert_eq!(Some(*v), reference["unsigned"].as_u64()),
            Scalar::Float32(v) => {
                assert_eq!(
                    Some(u64::from(v.to_bits())),
                    reference["float_bits"].as_u64()
                )
            }
            Scalar::Float64(v) => assert_eq!(Some(v.to_bits()), reference["float_bits"].as_u64()),
            Scalar::Bytes(v) => {
                assert_eq!(v, &decoded_hex(reference["bytes_hex"].as_str().unwrap()));
                assert_eq!(v, cell);
            }
            Scalar::Json(v) | Scalar::Vector(v) => assert_eq!(v, cell),
            Scalar::Bit(v) => assert_eq!(
                *v,
                decoded_hex(reference["bytes_hex"].as_str().unwrap())
                    .into_iter()
                    .fold(0u64, |n, b| (n << 8) | u64::from(b))
            ),
            Scalar::Enum(v) | Scalar::Set(v) => assert_eq!(Some(*v), reference["ordinal"].as_u64()),
            Scalar::Decimal(v) => assert_eq!(v, reference["native_text"].as_str().unwrap()),
            Scalar::DurationMicros(v) => {
                assert_eq!(Some(*v), reference["duration_micros"].as_i64())
            }
            Scalar::DateTime(v) => assert_eq!(
                json!([v.year, v.month, v.day, v.hour, v.minute, v.second, v.micro]),
                reference["time_components"]
            ),
        }
    }

    #[test]
    fn original_forward_scalars_match_native_reverse_calls_with_explicit_catalog_metadata() {
        let mut successes = 0;
        let mut errors = 0;
        for reference in records().into_iter().filter(|r| {
            r["kind"] == "scalar" && r["label"].as_str().unwrap().starts_with("original-")
        }) {
            let column = json!({"type":reference["input_field_type"]});
            let actual = value::scalar(
                &column,
                reference["input"].as_str().map(str::as_bytes),
                reference["encoding"].as_str().unwrap(),
            );
            if reference["completed"] == true {
                let actual =
                    actual.unwrap_or_else(|error| panic!("{}: {error:#}", reference["label"]));
                native_scalar(&actual, &reference);
                successes += 1;
            } else {
                // The separate catalog bridge marks the four TEXT fields binary.
                // These calls fail in native TiCDC too; this is no claim that the
                // original producer test asserted a decoder round trip.
                assert!(reference["metadata"]["catalog_bridge_only"] == true);
                assert!(actual.is_err(), "{}", reference["label"]);
                errors += 1;
            }
        }
        assert_eq!((successes, errors), (40, 4));
        println!(
            "CSV_SCALAR_REVERSE {}",
            json!({"fields":44,"successful_native_values":successes,"native_errors":errors,"catalog_bridge_only":true,"new_original_root_credit":0})
        );
    }

    #[test]
    fn streaming_binary_columns_match_base64_tail_bits_hex_and_rejection_boundaries() {
        let mut cases = 0;
        let mut successes = 0;
        for reference in records().into_iter().filter(|r| {
            r["kind"] == "scalar"
                && r["label"].as_str().is_some_and(|label| {
                    label.starts_with("micro-base64-") || label.starts_with("micro-hex-")
                })
        }) {
            let config = Config {
                include_commit_ts: true,
                binary_encoding_method: reference["encoding"].as_str().unwrap().into(),
                ..Config::default()
            };
            let metadata = json!({"id":1,"name":{"O":"t","L":"t"},"cols":[
                {"id":1,"name":{"O":"b","L":"b"},"type":{"Tp":15,"Flag":128,"Charset":"binary"}}
            ]});
            let raw = format!(
                "\"I\",\"t\",\"s\",1,\"{}\"\n",
                reference["input"].as_str().unwrap()
            );
            let mut decoder = Decoder::new(
                config,
                metadata,
                "s",
                BufReader::with_capacity(1, Cursor::new(raw.into_bytes())),
                "\n",
                1024,
            )
            .unwrap();
            assert!(decoder.has_next().unwrap());
            let message = decoder.next_message().unwrap();
            assert_eq!(message.record.commit_ts, 1);
            let actual = message.materialize();
            if reference["completed"] == true {
                let event =
                    actual.unwrap_or_else(|error| panic!("{}: {error:#}", reference["label"]));
                assert_eq!(event.columns.len(), 1);
                native_scalar(&event.columns[0].value, &reference);
                successes += 1;
            } else {
                assert!(actual.is_err(), "{}", reference["label"]);
            }
            assert!(!decoder.has_next().unwrap());
            cases += 1;
        }
        assert_eq!((cases, successes), (14, 7));
        println!(
            "CSV_BINARY_BOUNDARIES {}",
            json!({"cases":cases,"successful_native_values":successes,"native_errors":cases-successes,"one_byte_streaming":true,"new_original_root_credit":0})
        );
    }
}

#[cfg(test)]
mod decimal_boundary_tests {
    use super::*;
    use serde_json::json;
    use std::io::{BufReader, Cursor};

    #[test]
    fn streaming_decimal_materialization_matches_native_values_capacity_and_rejections() {
        let mut converted = 0;
        let mut rejected = 0;
        let mut rowcodec_rejections = 0;
        for line in
            include_str!("../../../../../tests/fixtures/csv-decimal-native-matrix.jsonl").lines()
        {
            let reference: Value = serde_json::from_str(line).unwrap();
            if reference["kind"] != "scalar" {
                continue;
            }
            let input = reference["input"].as_str().unwrap();
            let metadata = json!({"id":1,"name":{"O":"matrix","L":"matrix"},"cols":[
                {"id":1,"name":{"O":"d","L":"d"},"type":reference["field_type"]}
            ]});
            let config = Config {
                include_commit_ts: true,
                ..Config::default()
            };
            let csv = format!(
                "\"I\",\"matrix\",\"decimal_ref\",1,\"{}\"\n",
                input.replace('"', "\"\"")
            );
            let mut decoder = Decoder::new(
                config,
                metadata.clone(),
                "decimal_ref",
                BufReader::with_capacity(1, Cursor::new(csv.into_bytes())),
                "\n",
                4096,
            )
            .unwrap();
            assert!(decoder.has_next().unwrap(), "{}", reference["label"]);
            let message = decoder.next_message().unwrap();
            assert_eq!(
                message.record.columns,
                [Some(input.as_bytes().to_vec())],
                "{}",
                reference["label"]
            );
            assert_eq!(message.record.commit_ts, 1);
            let result = message.materialize();
            if reference["conversion_completed"] == true {
                let event = result.unwrap_or_else(|error| {
                    panic!("{} input={input:?}: {error:#}", reference["label"])
                });
                assert_eq!(event.table_info(), &metadata);
                assert_eq!(
                    (event.schema.as_str(), event.table.as_str()),
                    ("decimal_ref", "matrix")
                );
                assert_eq!(event.commit_ts, 1);
                assert_eq!(event.columns.len(), 1);
                assert_eq!(event.columns[0].mysql_type, 246);
                assert_eq!(
                    event.columns[0].value,
                    Scalar::Decimal(reference["native_text"].as_str().unwrap().into()),
                    "{}",
                    reference["label"]
                );
                converted += 1;
                if reference["completed"] != true {
                    // TiCDC's conversion and native Chunk accept these values.
                    // A later rowcodec scale limit is a separate operation.
                    assert_eq!(reference["error_stage"], "rowcodec");
                    rowcodec_rejections += 1;
                }
            } else {
                assert!(result.is_err(), "{} input={input:?}", reference["label"]);
                assert_eq!(reference["error_stage"], "conversion");
                rejected += 1;
            }
            assert!(!decoder.has_next().unwrap());
        }
        assert_eq!((converted, rejected, rowcodec_rejections), (673, 687, 103));
        println!(
            "CSV_DECIMAL_NATIVE_MATRIX {}",
            json!({"cases":1360,"successful_native_values":converted,"native_conversion_failures":rejected,"separate_native_rowcodec_scale_failures":rowcodec_rejections,"one_byte_streaming":true,"new_original_root_credit":0})
        );
    }
}

#[cfg(test)]
mod float_boundary_tests {
    use super::*;
    use serde_json::json;
    use std::io::{BufReader, Cursor};

    #[test]
    fn streaming_float_materialization_matches_all_native_bits_syntax_and_range_errors() {
        let mut converted = 0;
        let mut rejected = 0;
        let mut per_type = [[0usize; 2]; 2];
        for line in
            include_str!("../../../../../tests/fixtures/csv-float-native-matrix.jsonl").lines()
        {
            let reference: Value = serde_json::from_str(line).unwrap();
            if reference["kind"] != "scalar" {
                continue;
            }
            let input = reference["input"].as_str().unwrap();
            let tp = reference["field_type"]["Tp"].as_u64().unwrap();
            let metadata = json!({"id":1,"name":{"O":"matrix","L":"matrix"},"cols":[
                {"id":1,"name":{"O":"f","L":"f"},"type":reference["field_type"]}
            ]});
            let csv = format!(
                "\"I\",\"matrix\",\"float_ref\",1,\"{}\"\n",
                input.replace('"', "\"\"")
            );
            let mut decoder = Decoder::new(
                Config {
                    include_commit_ts: true,
                    ..Config::default()
                },
                metadata.clone(),
                "float_ref",
                BufReader::with_capacity(1, Cursor::new(csv.into_bytes())),
                "\n",
                4096,
            )
            .unwrap();
            assert!(decoder.has_next().unwrap(), "{}", reference["label"]);
            let message = decoder.next_message().unwrap();
            assert_eq!(
                message.record.columns,
                [Some(input.as_bytes().to_vec())],
                "{}",
                reference["label"]
            );
            assert_eq!(message.record.commit_ts, 1);
            let result = message.materialize();
            if reference["conversion_completed"] == true {
                let event = result.unwrap_or_else(|error| {
                    panic!("{} input={input:?}: {error:#}", reference["label"])
                });
                assert_eq!(event.table_info(), &metadata);
                assert_eq!(
                    (event.schema.as_str(), event.table.as_str()),
                    ("float_ref", "matrix")
                );
                assert_eq!(event.commit_ts, 1);
                assert_eq!(event.columns.len(), 1);
                assert_eq!(event.columns[0].mysql_type, tp);
                let bits = match &event.columns[0].value {
                    Scalar::Float32(value) if tp == 4 => u64::from(value.to_bits()),
                    Scalar::Float64(value) if tp == 5 => value.to_bits(),
                    other => panic!("{}: invalid native float {other:?}", reference["label"]),
                };
                assert_eq!(
                    Some(bits),
                    reference["float_bits"].as_u64(),
                    "{}",
                    reference["label"]
                );
                converted += 1;
                per_type[(tp - 4) as usize][0] += 1;
            } else {
                assert!(result.is_err(), "{} input={input:?}", reference["label"]);
                assert_eq!(reference["error_stage"], "conversion");
                rejected += 1;
                per_type[(tp - 4) as usize][1] += 1;
            }
            assert!(!decoder.has_next().unwrap());
        }
        assert_eq!((converted, rejected), (1521, 481));
        assert_eq!(per_type, [[657, 344], [864, 137]]);
        println!(
            "CSV_FLOAT_NATIVE_MATRIX {}",
            json!({"cases":2002,"successful_native_bits":converted,"native_conversion_errors":rejected,"per_type_success_error_counts":per_type,"one_byte_streaming":true,"new_original_root_credit":0})
        );
    }
}

#[cfg(test)]
mod temporal_boundary_tests {
    use super::*;
    use serde_json::json;
    use std::io::{BufReader, Cursor};

    #[test]
    fn streaming_temporal_materialization_matches_native_components_micros_and_rejections() {
        let mut converted = 0;
        let mut rejected = 0;
        let mut per_type = [[0usize; 2]; 4];
        let mut dates_with_time = 0;
        // Rust lines splits physical LF/CRLF, preserving literal Unicode NEL in a
        // JSON string. The independent TiCDC reader verifies those records unchanged.
        for line in
            include_str!("../../../../../tests/fixtures/csv-temporal-native-matrices.jsonl").lines()
        {
            let reference: Value = serde_json::from_str(line).unwrap();
            if reference["kind"] != "scalar" {
                continue;
            }
            let input = reference["input"].as_str().unwrap();
            let tp = reference["field_type"]["Tp"].as_u64().unwrap();
            let index = match tp {
                7 => 0,
                10 => 1,
                12 => 2,
                11 => 3,
                _ => panic!("unexpected native type"),
            };
            let metadata = json!({"id":1,"name":{"O":"matrix","L":"matrix"},"cols":[
                {"id":1,"name":{"O":"t","L":"t"},"type":reference["field_type"]}
            ]});
            let csv = format!(
                "\"I\",\"matrix\",\"temporal_ref\",1,\"{}\"\n",
                input.replace('"', "\"\"")
            );
            let mut decoder = Decoder::new(
                Config {
                    include_commit_ts: true,
                    ..Config::default()
                },
                metadata.clone(),
                "temporal_ref",
                BufReader::with_capacity(1, Cursor::new(csv.into_bytes())),
                "\n",
                4096,
            )
            .unwrap();
            assert!(decoder.has_next().unwrap(), "{}", reference["label"]);
            let message = decoder.next_message().unwrap();
            assert_eq!(
                message.record.columns,
                [Some(input.as_bytes().to_vec())],
                "{}",
                reference["label"]
            );
            assert_eq!(message.record.commit_ts, 1);
            let result = message.materialize();
            if reference["conversion_completed"] == true {
                let event = result.unwrap_or_else(|error| {
                    panic!("{} input={input:?}: {error:#}", reference["label"])
                });
                assert_eq!(event.table_info(), &metadata);
                assert_eq!(
                    (event.schema.as_str(), event.table.as_str()),
                    ("temporal_ref", "matrix")
                );
                assert_eq!(event.commit_ts, 1);
                assert_eq!(event.columns.len(), 1);
                assert_eq!(event.columns[0].mysql_type, tp);
                match &event.columns[0].value {
                    Scalar::DateTime(v) if tp != 11 => {
                        assert_eq!(
                            json!([v.year, v.month, v.day, v.hour, v.minute, v.second, v.micro]),
                            reference["time_components"],
                            "{}",
                            reference["label"]
                        );
                        if tp == 10
                            && (v.hour != 0 || v.minute != 0 || v.second != 0 || v.micro != 0)
                        {
                            dates_with_time += 1;
                        }
                    }
                    Scalar::DurationMicros(value) if tp == 11 => assert_eq!(
                        Some(*value),
                        reference["duration_micros"].as_i64(),
                        "{}",
                        reference["label"]
                    ),
                    other => panic!(
                        "{}: unexpected native temporal value {other:?}",
                        reference["label"]
                    ),
                }
                converted += 1;
                per_type[index][0] += 1;
            } else {
                assert!(result.is_err(), "{} input={input:?}", reference["label"]);
                assert_eq!(reference["error_stage"], "conversion");
                rejected += 1;
                per_type[index][1] += 1;
            }
            assert!(!decoder.has_next().unwrap());
        }
        assert_eq!((converted, rejected), (3347, 6621));
        assert_eq!(
            per_type,
            [[659, 2323], [1146, 1836], [1146, 1836], [396, 626]]
        );
        assert!(dates_with_time > 356);
        println!(
            "CSV_TEMPORAL_NATIVE_MATRICES {}",
            json!({"cases":9968,"successful_native_values":converted,"native_conversion_errors":rejected,"per_type_success_error_counts":per_type,"native_DATE_values_retaining_time":dates_with_time,"one_byte_streaming":true,"new_original_root_credit":0})
        );
    }
}
