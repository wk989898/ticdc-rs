//! Canal storage transactions: per-row limits, one owned value and deferred flush.
use super::Config;
use crate::codec::Table;
use anyhow::Result;
use serde_json::Value;
use std::sync::Arc;

pub type Callback = Arc<dyn Fn() + Send + Sync>;
const SHRINK_THRESHOLD: usize = 1024 * 1024;

#[derive(Clone, Copy)]
pub struct Row<'a> {
    pub after: Option<&'a [Value]>,
    pub before: Option<&'a [Value]>,
    pub row_key: Option<&'a [u8]>,
}

#[cfg(test)]
pub struct Event<'a> {
    pub table: &'a Table,
    pub commit_ts: u64,
    pub rows: &'a [Row<'a>],
    pub post_flush: Option<Callback>,
    offset: usize,
}

#[cfg(test)]
impl<'a> Event<'a> {
    pub fn new(table: &'a Table, commit_ts: u64, rows: &'a [Row<'a>]) -> Self {
        Self {
            table,
            commit_ts,
            rows,
            post_flush: None,
            offset: 0,
        }
    }
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "batch tests check row counts and callbacks")
)]
pub struct Message {
    pub value: Vec<u8>,
    pub rows: usize,
    callback: Option<Callback>,
}

#[cfg(test)]
impl Message {
    /// Encoding, building, or dropping a message never acknowledges its data.
    /// A consumer calls this only after its durable write succeeds.
    pub fn post_flush(&self) {
        if let Some(callback) = &self.callback {
            callback();
        }
    }
}

pub struct Encoder {
    config: Config,
    terminator: Vec<u8>,
    max_message_bytes: usize,
    value: Vec<u8>,
    rows: usize,
    callback: Option<Callback>,
}

impl Encoder {
    pub fn new(config: &Config, terminator: &str, max_message_bytes: usize) -> Self {
        let mut config = config.clone();
        // Native transaction encoding uses raw JSON, without the broker-only
        // compression, claim-check, or handle-key-only size fallback.
        config.large_message = None;
        Self {
            config,
            terminator: terminator.as_bytes().to_vec(),
            max_message_bytes,
            value: Vec::new(),
            rows: 0,
            callback: None,
        }
    }

    #[cfg(test)]
    pub fn append_row(&mut self, table: &Table, ts: u64, row: Row<'_>) -> Result<()> {
        self.append_selected_row(table, ts, row, None)
    }

    pub(crate) fn append_selected_row(
        &mut self,
        table: &Table,
        ts: u64,
        row: Row<'_>,
        selector: Option<&crate::filter::ColumnFilter>,
    ) -> Result<()> {
        let message = super::row_selected_with_key(
            table,
            ts,
            row.after,
            row.before,
            &self.config,
            self.max_message_bytes,
            selector,
            row.row_key,
        )?;
        // The native limit applies to each JSON row plus record overhead;
        // neither the terminator nor the aggregate transaction is included.
        self.value.extend(message.value);
        self.value.extend_from_slice(&self.terminator);
        self.rows += 1;
        Ok(())
    }

    #[cfg(test)]
    pub fn append(&mut self, event: &mut Event<'_>) -> Result<()> {
        while let Some(row) = event.rows.get(event.offset).copied() {
            event.offset += 1;
            self.append_row(event.table, event.commit_ts, row)?;
        }
        // Failure leaves the consumed position and prior rows intact, just as
        // GetNextRow/AppendTxnEvent do; only a completed event is rewound.
        event.offset = 0;
        self.callback = event.post_flush.clone();
        Ok(())
    }

    pub fn build(&mut self) -> Option<Message> {
        if self.rows == 0 {
            return None;
        }
        let value = if self.value.capacity() > SHRINK_THRESHOLD {
            std::mem::take(&mut self.value)
        } else {
            let value = self.value.clone();
            self.value.clear();
            value
        };
        Some(Message {
            value,
            rows: std::mem::take(&mut self.rows),
            callback: self.callback.take(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::{json, Value};
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/canal-transaction-native.json"
        ))
        .unwrap()
    }

    fn records(root: &str, kind: &str) -> Vec<Value> {
        fixture()["observations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["root"] == root && r["kind"] == kind)
            .map(|r| r["data"].clone())
            .collect()
    }

    fn table(input: &Value) -> Table {
        let mut table = Table::from_value_mode(
            &input["table_info"],
            input["source_schema"].as_str().unwrap(),
            input["source_table"].as_str().unwrap(),
            true, // The original codec accepts its raw TableInfo without feed admission.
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

    fn values(table: &Table, native: &Value) -> Option<Vec<Value>> {
        if native.is_null() {
            return None;
        }
        assert_eq!(native["native_reencoded_same_chunk"], true);
        let mut key = vec![b't'];
        key.extend_from_slice(&((table.id as u64) ^ (1 << 63)).to_be_bytes());
        key.extend_from_slice(b"_r");
        key.extend_from_slice(
            &((native["handle"].as_i64().unwrap() as u64) ^ (1 << 63)).to_be_bytes(),
        );
        Some(
            table
                .wire_values(
                    &key,
                    &STANDARD.decode(native["row_v2"].as_str().unwrap()).unwrap(),
                )
                .unwrap(),
        )
    }

    fn documents(bytes: &[u8]) -> Vec<Value> {
        serde_json::Deserializer::from_slice(bytes)
            .into_iter::<Value>()
            .map(|v| {
                let mut value = v.unwrap();
                assert!(value["ts"].as_u64().unwrap() > 0);
                value.as_object_mut().unwrap().remove("ts");
                value
            })
            .collect()
    }

    #[test]
    fn original_build_canal_json_txn_event_encoder() {
        let root = "TestBuildCanalJSONTxnEventEncoder";
        let configs = records(root, "new_txn_encoder");
        assert_eq!(configs.len(), 1);
        assert_eq!(configs[0]["returned_non_nil"], true);
        let mut encoder = Encoder::new(
            &Config::default(),
            configs[0]["config"]["Terminator"].as_str().unwrap(),
            configs[0]["config"]["MaxMessageBytes"].as_u64().unwrap() as usize,
        );
        // A Rust constructor returns the non-null encoder value itself.
        assert!(encoder.build().is_none());
    }

    #[test]
    fn original_canal_json_txn_event_encoder_max_message_bytes() {
        let root = "TestCanalJSONTxnEventEncoderMaxMessageBytes";
        let configs = records(root, "new_txn_encoder");
        let appends = records(root, "append_txn");
        assert_eq!(configs.len(), 2);
        assert_eq!(appends.len(), 2);
        for (config, append) in configs.iter().zip(&appends) {
            let input = &append["input"];
            let table = table(input);
            let value = values(&table, &input["rows"][0]["after"]).unwrap();
            let rows = [Row {
                after: Some(&value),
                before: None,
                row_key: None,
            }];
            let mut event = Event::new(&table, input["commit_ts"].as_u64().unwrap(), &rows);
            let max = config["config"]["MaxMessageBytes"].as_u64().unwrap() as usize;
            let mut encoder = Encoder::new(&Config::default(), "", max);
            let result = encoder.append(&mut event);
            assert_eq!(result.is_ok(), append["error"].is_null(), "limit {max}");
            if let Err(error) = result {
                let error = error
                    .downcast_ref::<crate::large_message::TooLarge>()
                    .unwrap();
                assert_eq!((error.0, error.1), (245, 100));
                assert_eq!(event.offset, 1);
            } else {
                assert_eq!(event.offset, 0);
            }
        }
    }

    #[test]
    fn original_canal_json_txn_event_encoder_uses_target_names() {
        let root = "TestCanalJSONTxnEventEncoderUsesTargetNames";
        let append = &records(root, "append_txn")[0];
        let input = &append["input"];
        let table = table(input);
        let value = values(&table, &input["rows"][0]["after"]).unwrap();
        let rows = [Row {
            after: Some(&value),
            before: None,
            row_key: None,
        }];
        let mut event = Event::new(&table, input["commit_ts"].as_u64().unwrap(), &rows);
        let mut encoder = Encoder::new(&Config::default(), "", 10 << 20);
        encoder.append(&mut event).unwrap();
        let built = encoder.build().into_iter().collect::<Vec<_>>();
        assert_eq!(built.len(), 1);
        let text = std::str::from_utf8(&built[0].value).unwrap();
        assert!(text.contains("\"database\":\"target_db\""));
        assert!(text.contains("\"table\":\"target_table\""));
        assert_eq!(built[0].rows, 1);
        let reference = STANDARD
            .decode(
                records(root, "build")[0]["messages"][0]["value"]
                    .as_str()
                    .unwrap(),
            )
            .unwrap();
        assert_eq!(documents(&built[0].value), documents(&reference));
    }

    #[test]
    fn original_canal_json_append_txn_event_encoder_with_callback() {
        let root = "TestCanalJSONAppendTxnEventEncoderWithCallback";
        let input = &records(root, "append_txn")[0]["input"];
        let table = table(input);
        let values = input["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| values(&table, &r["after"]).unwrap())
            .collect::<Vec<_>>();
        let rows = values
            .iter()
            .map(|v| Row {
                after: Some(v),
                before: None,
                row_key: None,
            })
            .collect::<Vec<_>>();
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let mut event = Event::new(&table, input["commit_ts"].as_u64().unwrap(), &rows);
        event.post_flush = Some(Arc::new(move || {
            observed.fetch_add(1, Ordering::SeqCst);
        }));
        let mut encoder = Encoder::new(&Config::default(), "", 10 << 20);
        assert_eq!(encoder.build().into_iter().count(), 0);
        encoder.append(&mut event).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let messages = encoder.build().into_iter().collect::<Vec<_>>();
        assert_eq!(messages.len(), 1);
        messages[0].post_flush();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(encoder.callback.is_none());
        assert_eq!(encoder.rows, 0);
        assert_eq!(encoder.value.len(), 0);
        assert_eq!(messages[0].rows, 2);
        let expected = STANDARD
            .decode(
                records(root, "build")[1]["messages"][0]["value"]
                    .as_str()
                    .unwrap(),
            )
            .unwrap();
        assert_eq!(documents(&messages[0].value), documents(&expected));
        assert!(encoder.build().is_none());
    }

    fn simple_table() -> Table {
        Table::from_value_mode(&json!({"id":7,"name":{"O":"t"},"cols":[
        {"id":1,"name":{"O":"a"},"state":5,"type":{"Tp":15,"Flag":3,"Flen":16777215,"Charset":"utf8mb4","Collate":"utf8mb4_bin"}}
    ]}), "db", "t", true).unwrap()
    }

    #[test]
    fn row_limit_excludes_terminator_and_aggregate_transaction() {
        let table = simple_table();
        let values = [json!("a")];
        let row = Row {
            after: Some(&values),
            before: None,
            row_key: None,
        };
        let raw =
            super::super::row(&table, 10, row.after, None, &Config::default(), usize::MAX).unwrap();
        let limit = raw.value.len() + crate::large_message::RECORD_OVERHEAD;
        let terminator = "a terminator longer than the record overhead";
        let mut encoder = Encoder::new(&Config::default(), terminator, limit);
        encoder.append_row(&table, 10, row).unwrap();
        encoder.append_row(&table, 10, row).unwrap();
        let message = encoder.build().unwrap();
        assert_eq!(message.rows, 2);
        assert!(message.value.len() > limit);
        assert_eq!(
            message
                .value
                .windows(terminator.len())
                .filter(|s| *s == terminator.as_bytes())
                .count(),
            2
        );
        let mut encoder = Encoder::new(&Config::default(), "", limit - 1);
        assert!(encoder.append_row(&table, 10, row).is_err());
    }

    #[test]
    fn append_failure_keeps_consumed_position_and_previous_rows_without_acknowledging() {
        let table = simple_table();
        let small = [json!("a")];
        let large = [json!("b".repeat(1024))];
        let rows = [
            Row {
                after: Some(&small),
                before: None,
                row_key: None,
            },
            Row {
                after: Some(&large),
                before: None,
                row_key: None,
            },
        ];
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let mut event = Event::new(&table, 10, &rows);
        event.post_flush = Some(Arc::new(move || {
            observed.fetch_add(1, Ordering::SeqCst);
        }));
        let mut encoder = Encoder::new(&Config::default(), "\n", 512);
        assert!(encoder.append(&mut event).is_err());
        assert_eq!(event.offset, 2);
        assert_eq!(encoder.rows, 1);
        assert!(encoder.callback.is_none());
        drop(encoder.build());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn build_owns_bytes_releases_large_buffer_and_does_not_invoke_callbacks() {
        let table = simple_table();
        let values = [json!("a".repeat(SHRINK_THRESHOLD + 1))];
        let rows = [Row {
            after: Some(&values),
            before: None,
            row_key: None,
        }];
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let mut event = Event::new(&table, 10, &rows);
        event.post_flush = Some(Arc::new(move || {
            observed.fetch_add(1, Ordering::SeqCst);
        }));
        let mut encoder = Encoder::new(&Config::default(), "\r\n", 4 << 20);
        encoder.append(&mut event).unwrap();
        let message = encoder.build().unwrap();
        assert_eq!(encoder.value.capacity(), 0);
        let original = message.value.clone();
        drop(event);
        let small = [json!("next")];
        encoder
            .append_row(
                &table,
                11,
                Row {
                    after: Some(&small),
                    before: None,
                    row_key: None,
                },
            )
            .unwrap();
        assert_eq!(message.value, original);
        drop(encoder.build());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        message.post_flush();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn transaction_encoding_ignores_broker_large_message_policy() {
        let table = simple_table();
        let values = [json!("a".repeat(1024))];
        let row = Row {
            after: Some(&values),
            before: None,
            row_key: None,
        };
        let config = Config {
            large_message: Some(crate::large_message::Spec {
                compression: crate::large_message::Compression::Snappy,
                handle_key_only: true,
                claim_check: None,
            }),
            enable_tidb_extension: true,
            ..Default::default()
        };
        let mut encoder = Encoder::new(&config, "\n", 512);
        assert!(encoder.append_row(&table, 10, row).is_err());
        let mut encoder = Encoder::new(&config, "\n", 4096);
        encoder.append_row(&table, 10, row).unwrap();
        assert_eq!(documents(&encoder.build().unwrap().value).len(), 1);
    }
}
