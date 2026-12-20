use super::*;
use crate::codec::Table;
use serde_json::json;
use std::io::{BufReader, Cursor};

pub(crate) fn observations(root: &str) -> Vec<Value> {
    include_str!("../../../../../../tests/fixtures/original-csv-remaining-Go.jsonl")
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
    for (column, go) in event.columns.iter().zip(original) {
        assert_eq!(column.id, go["id"].as_i64().unwrap());
        assert_eq!(column.name, go["name"].as_str().unwrap());
        assert_eq!(column.mysql_type, go["type"].as_u64().unwrap());
        assert_eq!(column.flags, go["flags"].as_u64().unwrap());
        match &column.value {
            Scalar::Null => assert!(go["value"].is_null()),
            Scalar::Signed(value) => assert_eq!(Some(*value), go["value"].as_i64()),
            Scalar::Unsigned(value) => assert_eq!(Some(*value), go["value"].as_u64()),
            Scalar::Bytes(value) | Scalar::Json(value) => {
                assert_eq!(Some(value.as_slice()), cells[&(column.id as u64)])
            }
            Scalar::DateTime(value) => {
                assert_eq!(
                    format!("{:04}-{:02}-{:02}", value.year, value.month, value.day),
                    go["source_text"].as_str().unwrap()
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
                for (value, go) in pending.drain(..).zip(original) {
                    assert_eq!(value, bytes(&go["value"]));
                    assert!(go["key"].is_null());
                    assert_eq!(go["rows"], 1);
                    assert_eq!(value.len() + 36, go["length"].as_u64().unwrap() as usize);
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
        parser::Parser::new(Cursor::new(b" \n\n\"\\N\",\\N,\"\"\n"), ",", "\"", "\n", 64).unwrap();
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
