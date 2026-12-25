//! Canal row batches contain separate owned records with independent flush hooks.
use super::Config;
use crate::{codec::Table, filter::ColumnFilter};
use anyhow::Result;
use serde_json::Value;
use std::sync::Arc;

pub type Callback = Arc<dyn Fn() + Send + Sync>;

pub struct Event<'a> {
    pub table: &'a Table,
    pub commit_ts: u64,
    pub after: Option<&'a [Value]>,
    pub before: Option<&'a [Value]>,
    pub row_key: Option<&'a [u8]>,
    pub selector: Option<&'a ColumnFilter>,
    pub callback: Option<Callback>,
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "batch tests check row counts and callbacks")
)]
pub struct Message {
    pub packet: crate::message::Message,
    pub rows: usize,
    callback: Option<Callback>,
}

#[cfg(test)]
impl Message {
    /// The consumer invokes this after durable delivery. Encoding, building,
    /// failing, or dropping a batch never acknowledges any of its rows.
    pub fn post_flush(&self) {
        if let Some(callback) = &self.callback {
            callback();
        }
    }
}

pub struct Encoder<'a> {
    config: &'a Config,
    max_message_bytes: usize,
    messages: Vec<Message>,
}

impl<'a> Encoder<'a> {
    pub fn new(config: &'a Config, max_message_bytes: usize) -> Self {
        Self {
            config,
            max_message_bytes,
            messages: Vec::new(),
        }
    }

    fn push(&mut self, packet: crate::message::Message, callback: Option<Callback>) {
        self.messages.push(Message {
            packet,
            rows: 1,
            callback,
        });
    }

    pub fn append(&mut self, event: Event<'_>) -> Result<()> {
        let packet = super::row_selected_with_key(
            event.table,
            event.commit_ts,
            event.after,
            event.before,
            self.config,
            self.max_message_bytes,
            event.selector,
            event.row_key,
        )?;
        self.push(packet, event.callback);
        Ok(())
    }

    pub fn append_record(
        &mut self,
        table: &Table,
        row: &crate::cdcpb::event::Row,
        selector: Option<&ColumnFilter>,
        callback: Option<Callback>,
    ) -> Result<()> {
        if let Some(packet) =
            super::event_selected(table, row, self.config, self.max_message_bytes, selector)?
        {
            self.push(packet, callback);
        }
        Ok(())
    }

    pub fn build(&mut self) -> Vec<Message> {
        std::mem::take(&mut self.messages)
    }
}

pub fn events(
    table: &Table,
    rows: &[crate::cdcpb::event::Row],
    config: &Config,
    max_message_bytes: usize,
    selector: Option<&ColumnFilter>,
) -> Result<Vec<crate::message::Message>> {
    let mut encoder = Encoder::new(config, max_message_bytes);
    for row in rows {
        encoder.append_record(table, row, selector, None)?;
    }
    Ok(encoder
        .build()
        .into_iter()
        .map(|message| message.packet)
        .collect())
}

pub fn snapshots(
    table: &Table,
    ts: u64,
    rows: &[crate::mq::SnapshotRow<'_>],
    config: &Config,
    max_message_bytes: usize,
    selector: Option<&ColumnFilter>,
) -> Result<Vec<crate::message::Message>> {
    let mut encoder = Encoder::new(config, max_message_bytes);
    for row in rows {
        encoder.append(Event {
            table,
            commit_ts: ts,
            after: Some(row.values),
            before: None,
            row_key: row.row_key,
            selector,
            callback: None,
        })?;
    }
    Ok(encoder
        .build()
        .into_iter()
        .map(|message| message.packet)
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::{json, Value};
    use std::{
        io::{BufRead, BufReader},
        sync::atomic::{AtomicUsize, Ordering},
    };

    fn native_records(root: &'static str) -> impl Iterator<Item = Value> {
        let compressed = include_bytes!("../../../tests/fixtures/canal-row-batch-native.jsonl.gz");
        let reader = BufReader::new(flate2::read::GzDecoder::new(compressed.as_slice()));
        let root_tag = format!("\"root\":\"{root}\"");
        reader
            .lines()
            .map(|line| line.unwrap())
            .filter(move |line| line.contains(&root_tag))
            .map(|line| serde_json::from_str::<Value>(&line).unwrap())
            .filter(move |record| record["root"] == root)
    }

    fn config(record: &Value) -> Config {
        assert_eq!(record["error"], Value::Null);
        assert_eq!(record["returned_non_nil"], true);
        assert_eq!(record["config"]["Protocol"], 5);
        assert_eq!(
            record["config"]["LargeMessageHandle"]["large-message-handle-option"],
            "none"
        );
        assert_eq!(
            record["config"]["LargeMessageHandle"]["large-message-handle-compression"],
            "none"
        );
        Config {
            enable_tidb_extension: record["config"]["EnableTiDBExtension"].as_bool().unwrap(),
            ..Default::default()
        }
    }

    fn table(input: &Value) -> Table {
        let mut table = Table::from_value_mode(
            &input["table_info"],
            input["source_schema"].as_str().unwrap(),
            input["source_table"].as_str().unwrap(),
            true,
        )
        .unwrap();
        table
            .set_target(crate::table_route::Name::new(
                input["target_schema"].as_str().unwrap(),
                input["target_table"].as_str().unwrap(),
            ))
            .unwrap();
        table
    }

    // These records were re-encoded from the original mockstore chunks. The
    // synthetic lookup key is not claimed as a physical TiKV subscription.
    fn key(table: &Table, native: &Value) -> Vec<u8> {
        let mut key = vec![b't'];
        key.extend_from_slice(&((table.id as u64) ^ (1 << 63)).to_be_bytes());
        key.extend_from_slice(b"_r");
        key.extend_from_slice(
            &((native["handle"].as_i64().unwrap() as u64) ^ (1 << 63)).to_be_bytes(),
        );
        key
    }

    fn values(table: &Table, native: &Value) -> Option<Vec<Value>> {
        if native.is_null() {
            return None;
        }
        assert_eq!(native["native_reencoded_same_chunk"], true);
        Some(
            table
                .wire_values(
                    &key(table, native),
                    &STANDARD.decode(native["row_v2"].as_str().unwrap()).unwrap(),
                )
                .unwrap(),
        )
    }

    fn append_input(
        encoder: &mut Encoder<'_>,
        input: &Value,
        callback: Option<Callback>,
    ) -> anyhow::Result<()> {
        let table = table(input);
        let after = values(&table, &input["after"]);
        let before = values(&table, &input["before"]);
        let row_key = input["row_key"]
            .as_str()
            .map(|value| STANDARD.decode(value).unwrap());
        encoder.append(Event {
            table: &table,
            commit_ts: input["commit_ts"].as_u64().unwrap(),
            after: after.as_deref(),
            before: before.as_deref(),
            row_key: row_key.as_deref(),
            selector: None,
            callback,
        })
    }

    fn document(bytes: &[u8]) -> Value {
        let mut value: Value = serde_json::from_slice(bytes).unwrap();
        assert!(value["ts"].as_u64().unwrap() > 0);
        value.as_object_mut().unwrap().remove("ts");
        value
    }

    fn compare(message: &Message, native: &Value) {
        assert_eq!(message.rows, 1);
        assert_eq!(native["rows"], 1);
        assert_eq!(
            message.callback.is_some(),
            native["callback_non_nil"].as_bool().unwrap()
        );
        assert!(message.packet.key.is_empty());
        assert!(native["key"].is_null());
        assert_eq!(
            document(&message.packet.value),
            document(&STANDARD.decode(native["value"].as_str().unwrap()).unwrap())
        );
    }

    #[test]
    fn original_batching() {
        let root = "TestBatching";
        let constructor = native_records(root)
            .find(|record| record["kind"] == "new_row_encoder")
            .unwrap();
        let config = config(&constructor["data"]);
        let mut encoder = Encoder::new(
            &config,
            constructor["data"]["config"]["MaxMessageBytes"]
                .as_u64()
                .unwrap() as usize,
        );
        let (mut appended, mut batches, mut messages) = (0, 0, 0);
        for record in native_records(root) {
            let data = &record["data"];
            match record["kind"].as_str().unwrap() {
                "append_row" => {
                    appended += 1;
                    assert_eq!(data["input"]["commit_ts"], appended);
                    assert!(data["error"].is_null());
                    append_input(&mut encoder, &data["input"], None).unwrap();
                }
                "build" => {
                    let current = encoder.build();
                    assert_eq!(appended % 100, 0);
                    assert_eq!(data["returned_nil"], false);
                    assert_eq!(current.len(), 100);
                    assert_eq!(data["messages"].as_array().unwrap().len(), 100);
                    for (message, original) in
                        current.iter().zip(data["messages"].as_array().unwrap())
                    {
                        compare(message, original);
                        assert_eq!(document(&message.packet.value)["type"], "UPDATE");
                        messages += 1;
                    }
                    assert!(encoder.messages.is_empty());
                    batches += 1;
                }
                _ => {}
            }
        }
        assert_eq!((appended, batches, messages), (1000, 10, 1000));
        assert!(encoder.messages.is_empty());
        assert!(encoder.build().is_empty());
        println!("CANAL_ORIGINAL_ROW_BATCHING 1000 appends;10 builds;1000 complete packets;one row each;cleared pending state");
    }

    #[test]
    fn original_append_row_changed_event_with_callback() {
        let root = "TestCanalJSONAppendRowChangedEventWithCallback";
        let constructor = native_records(root)
            .find(|record| record["kind"] == "new_row_encoder")
            .unwrap();
        let config = config(&constructor["data"]);
        let mut encoder = Encoder::new(
            &config,
            constructor["data"]["config"]["MaxMessageBytes"]
                .as_u64()
                .unwrap() as usize,
        );
        let count = Arc::new(AtomicUsize::new(0));
        let mut appended = 0;
        let mut messages = Vec::new();
        let (mut callbacks, mut builds) = (0, 0);
        for record in native_records(root) {
            let data = &record["data"];
            match record["kind"].as_str().unwrap() {
                "append_row" => {
                    appended += 1;
                    let weight = appended;
                    let count = Arc::clone(&count);
                    assert!(data["error"].is_null());
                    append_input(
                        &mut encoder,
                        &data["input"],
                        Some(Arc::new(move || {
                            count.fetch_add(weight, Ordering::SeqCst);
                        })),
                    )
                    .unwrap();
                }
                "build" => {
                    assert_eq!(count.load(Ordering::SeqCst), 0);
                    messages = encoder.build();
                    let original = data["messages"].as_array().unwrap();
                    assert_eq!(messages.len(), original.len());
                    assert_eq!(messages.len(), if builds == 0 { 0 } else { 5 });
                    for (message, original) in messages.iter().zip(original) {
                        compare(message, original);
                    }
                    builds += 1;
                }
                "callback" => {
                    assert_eq!(data["original_callback_invoked_once"], true);
                    compare(&messages[callbacks], &data["message"]);
                    messages[callbacks].post_flush();
                    assert_eq!(count.load(Ordering::SeqCst), [1, 3, 6, 10, 15][callbacks]);
                    callbacks += 1;
                }
                _ => {}
            }
        }
        assert_eq!((appended, builds, callbacks), (5, 2, 5));
        assert!(encoder.messages.is_empty());
        println!(
            "CANAL_ORIGINAL_ROW_CALLBACKS five independent callbacks;deferred;counts1,3,6,10,15"
        );
    }

    #[test]
    fn original_max_message_bytes() {
        let root = "TestMaxMessageBytes";
        let config = Config::default();
        let mut encoder = Encoder::new(&config, 0);
        let (mut constructors, mut appends) = (0, 0);
        for record in native_records(root) {
            let data = &record["data"];
            match record["kind"].as_str().unwrap() {
                "new_row_encoder" => {
                    assert_eq!(self::config(data), config);
                    let max = data["config"]["MaxMessageBytes"].as_u64().unwrap() as usize;
                    assert_eq!(max, [300, 100][constructors]);
                    encoder = Encoder::new(&config, max);
                    constructors += 1;
                }
                "append_row" => {
                    let result = append_input(&mut encoder, &data["input"], None);
                    assert_eq!(result.is_ok(), data["error"].is_null());
                    if let Err(error) = result {
                        let error = error
                            .downcast_ref::<crate::large_message::TooLarge>()
                            .unwrap();
                        assert_eq!((error.0, error.1), (245, 100));
                        assert!(encoder.messages.is_empty());
                    } else {
                        assert_eq!(encoder.messages.len(), 1);
                    }
                    appends += 1;
                }
                _ => {}
            }
        }
        assert_eq!((constructors, appends), (2, 2));
    }

    fn small_input() -> Value {
        native_records("TestMaxMessageBytes")
            .find(|record| record["kind"] == "append_row")
            .unwrap()["data"]["input"]
            .clone()
    }

    #[test]
    fn failed_append_keeps_prior_rows_without_running_either_callback() {
        let input = small_input();
        let table = table(&input);
        let large = [json!("x".repeat(1024))];
        let config = Config::default();
        let mut encoder = Encoder::new(&config, 300);
        let count = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&count);
        append_input(
            &mut encoder,
            &input,
            Some(Arc::new(move || {
                observed.fetch_add(1, Ordering::SeqCst);
            })),
        )
        .unwrap();
        let observed = Arc::clone(&count);
        assert!(encoder
            .append(Event {
                table: &table,
                commit_ts: 10,
                after: Some(&large),
                before: None,
                row_key: None,
                selector: None,
                callback: Some(Arc::new(move || {
                    observed.fetch_add(100, Ordering::SeqCst);
                }))
            })
            .is_err());
        assert_eq!(encoder.messages.len(), 1);
        assert_eq!(count.load(Ordering::SeqCst), 0);
        let messages = encoder.build();
        assert_eq!(count.load(Ordering::SeqCst), 0);
        messages[0].post_flush();
        assert_eq!(count.load(Ordering::SeqCst), 1);
        messages[0].post_flush();
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn build_detaches_batches_and_dropping_a_message_does_not_acknowledge_it() {
        let input = small_input();
        let config = Config::default();
        let mut encoder = Encoder::new(&config, 300);
        let count = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&count);
        append_input(
            &mut encoder,
            &input,
            Some(Arc::new(move || {
                observed.fetch_add(1, Ordering::SeqCst);
            })),
        )
        .unwrap();
        let first = encoder.build();
        let original = first[0].packet.value.clone();
        let observed = Arc::clone(&count);
        append_input(
            &mut encoder,
            &input,
            Some(Arc::new(move || {
                observed.fetch_add(100, Ordering::SeqCst);
            })),
        )
        .unwrap();
        drop(encoder.build());
        assert_eq!(first[0].packet.value, original);
        assert_eq!(count.load(Ordering::SeqCst), 0);
        first[0].post_flush();
        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert!(encoder.build().is_empty());
    }

    #[test]
    fn production_event_and_snapshot_batches_preserve_keys_projection_and_noop_filtering() {
        let input = native_records("TestBatching")
            .find(|record| record["kind"] == "append_row")
            .unwrap()["data"]["input"]
            .clone();
        let table = table(&input);
        let values = values(&table, &input["after"]).unwrap();
        let key = key(&table, &input["after"]);
        let config = Config {
            enable_tidb_extension: true,
            output_row_key: true,
            ..Default::default()
        };
        let columns = table
            .columns
            .iter()
            .filter(|column| !column.virtual_generated())
            .take(2)
            .map(|column| column.name.clone())
            .collect::<Vec<_>>();
        assert_eq!(columns.len(), 2);
        let selector = ColumnFilter::compile(&columns).unwrap();
        let row = crate::cdcpb::event::Row {
            key: key.clone(),
            value: STANDARD
                .decode(input["after"]["row_v2"].as_str().unwrap())
                .unwrap(),
            commit_ts: 10,
            op_type: 1,
            ..Default::default()
        };
        let mut noop = row.clone();
        noop.old_value = noop.value.clone();
        let empty_delete = crate::cdcpb::event::Row {
            op_type: 2,
            ..Default::default()
        };
        let packets = events(
            &table,
            &[row, noop, empty_delete],
            &config,
            10 << 20,
            Some(&selector),
        )
        .unwrap();
        assert_eq!(packets.len(), 1);
        let value = document(&packets[0].value);
        assert_eq!(value["data"][0].as_object().unwrap().len(), 2);
        assert_eq!(value["_tidb"]["rowkey"], STANDARD.encode(&key));
        let rows = [
            crate::mq::SnapshotRow {
                values: &values,
                row_key: Some(&key),
            },
            crate::mq::SnapshotRow {
                values: &values,
                row_key: None,
            },
        ];
        let packets = snapshots(&table, 10, &rows, &config, 10 << 20, Some(&selector)).unwrap();
        assert_eq!(packets.len(), 2);
        assert_eq!(document(&packets[0].value), value);
        let missing_key = document(&packets[1].value);
        assert!(missing_key["_tidb"]["rowkey"].is_null());
        assert_eq!(missing_key["data"], value["data"]);
    }

    #[test]
    fn json_columns_use_the_native_tidb_string_representation() {
        let native: Value = serde_json::from_slice(include_bytes!(
            "../../../tests/fixtures/canal-JSON-string-native.json"
        ))
        .unwrap();
        assert_eq!(native["actual_TiDB_BinaryJSON_String"], true);
        let cases = native["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 10);
        let input = small_input();
        let original_table = table(&input);
        let mut schema = input["table_info"].clone();
        schema["cols"].as_array_mut().unwrap().push(json!({
            "id":2, "offset":1, "name":{"O":"j","L":"j"}, "state":5,
            "type":{"Tp":245,"Flag":0,"Flen":-1,"Decimal":-1,"Charset":"binary","Collate":"binary"}
        }));
        let table = Table::from_value_mode(&schema, "test", "t", true).unwrap();
        let first = values(&original_table, &input["after"]).unwrap();
        let config = Config::default();
        let mut encoder = Encoder::new(&config, 1 << 20);
        for case in cases {
            let binary = STANDARD
                .decode(case["binary_json"].as_str().unwrap())
                .unwrap();
            let text = crate::json::binary_text(&binary).unwrap();
            let mut row = first.clone();
            row.push(Value::String(text));
            encoder
                .append(Event {
                    table: &table,
                    commit_ts: 10,
                    after: Some(&row),
                    before: Some(&row),
                    row_key: None,
                    selector: None,
                    callback: None,
                })
                .unwrap();
        }
        let messages = encoder.build();
        assert_eq!(messages.len(), cases.len());
        for (message, case) in messages.iter().zip(cases) {
            let value = document(&message.packet.value);
            assert_eq!(
                value["data"][0]["j"], case["native_text"],
                "{}",
                case["input"]
            );
            assert_eq!(
                value["old"][0]["j"], case["native_text"],
                "{}",
                case["input"]
            );
            assert_eq!(value["sqlType"]["j"], 12);
        }
        let malformed = [first[0].clone(), json!("{")];
        assert!(encoder
            .append(Event {
                table: &table,
                commit_ts: 10,
                after: Some(&malformed),
                before: None,
                row_key: None,
                selector: None,
                callback: None
            })
            .is_err());
        assert!(encoder.build().is_empty());
        println!("CANAL_NATIVE_JSON_STRINGS 10 cases;native binary JSON;data and old strings exact;invalid JSON rejected");
    }
}
