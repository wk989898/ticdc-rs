//! Encoded MQ record, shared by the wire protocols and transports.
pub(crate) mod buffer;
pub(crate) mod json;
mod log_info;
#[cfg(test)]
use log_info::{attach_message_log_info, build_message_log_info};
pub use log_info::{
    set_checkpoint_message_log_info, set_ddl_message_log_info, CheckpointLogInfo, DdlLogInfo,
    MessageLogInfo, RowLogInfo,
};

#[derive(Default)]
pub struct Message {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub claim: Option<crate::claim_check::Claim>,
    /// Kafka tombstones have a null value, distinct from an empty byte value.
    pub tombstone: bool,
    pub rows_count: i64,
    pub log_info: Option<MessageLogInfo>,
    pub callback: Option<Box<Callback>>,
}

/// A delivery callback can be reached by several acknowledgement paths but
/// belongs to exactly one message and runs at most once.
pub struct Callback(std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>);

impl Message {
    #[cfg(test)]
    pub fn with_callback(mut self, callback: impl FnOnce() + Send + 'static) -> Self {
        self.callback = Some(Box::new(Callback(std::sync::Mutex::new(Some(Box::new(
            callback,
        ))))));
        self
    }

    pub fn acknowledge(&self) {
        if let Some(callback) = &self.callback {
            let action = callback
                .0
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .take();
            if let Some(action) = action {
                action();
            }
        }
    }

    pub fn with_row(mut self, row: RowLogInfo) -> Self {
        self.rows_count = 1;
        self.log_info = Some(MessageLogInfo {
            rows: Some(vec![row]),
            ..Default::default()
        });
        self
    }

    pub fn with_start_ts(mut self, ts: u64) -> Self {
        if let Some(rows) = self.log_info.as_mut().and_then(|info| info.rows.as_mut()) {
            for row in rows {
                row.start_ts = ts;
            }
        }
        if let Some(ddl) = self.log_info.as_mut().and_then(|info| info.ddl.as_mut()) {
            ddl.start_ts = ts;
        }
        self
    }

    pub fn with_ddl(mut self, query: &str, start_ts: u64, commit_ts: u64) -> Self {
        set_ddl_message_log_info(
            Some(&mut self),
            Some(&DdlLogInfo {
                query: query.into(),
                start_ts,
                commit_ts,
            }),
        );
        self
    }

    pub fn with_checkpoint(mut self, commit_ts: u64) -> Self {
        set_checkpoint_message_log_info(Some(&mut self), commit_ts);
        self
    }

    pub fn log_delivery_error(&self, transport: &str, topic: &str, error: &anyhow::Error) {
        log::error!(
            "{transport} message delivery failed topic={topic} error={error:#} message_info={}",
            serde_json::to_string(&self.log_info).unwrap_or_default()
        );
    }
}

#[cfg(test)]
mod original_tests {
    use super::log_info::LogValue;
    use super::*;
    use crate::codec::Table;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::{json, Value};

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/common-codec-diagnostics-native.json"
        ))
        .unwrap()
    }
    fn records(root: &str) -> Vec<Value> {
        let f = fixture();
        let records: Vec<_> = f["original"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["root"] == root)
            .cloned()
            .collect();
        let count = match root {
            "TestGetDDLActionType" => 35,
            "TestBuildMessageLogInfo" => 11,
            "TestAttachMessageLogInfo" => 8,
            "TestSetDDLMessageLogInfo" | "TestSetCheckpointMessageLogInfo" => 6,
            _ => panic!("unknown root"),
        };
        assert_eq!(
            records.iter().filter(|r| r["kind"] == "assertion").count(),
            count
        );
        for record in records.iter().filter(|r| r["kind"] == "assertion") {
            assert_eq!(record["data"]["original_assertion_passed"], true);
            assert_eq!(
                f["static_sites"][record["site"].as_str().unwrap()]["function"],
                root
            );
        }
        records
    }
    fn operation<'a>(records: &'a [Value], kind: &str) -> &'a Value {
        &records.iter().find(|r| r["kind"] == kind).unwrap()["data"]
    }
    fn bytes(value: &Value) -> Vec<u8> {
        value
            .as_str()
            .map(|s| STANDARD.decode(s).unwrap())
            .unwrap_or_default()
    }
    fn images(event: &Value) -> (Table, Option<Vec<Value>>, Option<Vec<Value>>) {
        let table = Table::from_value_mode(
            &event["table_info"],
            event["schema"].as_str().unwrap(),
            event["table"].as_str().unwrap(),
            true,
        )
        .unwrap();
        let image = |name: &str| {
            (!event[name].is_null()).then(|| {
                table
                    .wire_values(
                        &bytes(&event[format!("{name}_key")]),
                        &bytes(&event[name]["row_v2"]),
                    )
                    .unwrap()
            })
        };
        let before = image("before");
        let after = image("after");
        (table, after, before)
    }
    fn events(raw: &Value) -> Vec<Option<RowLogInfo>> {
        raw.as_array()
            .map(|rows| {
                rows.iter()
                    .map(|event| {
                        if event.is_null() || event["table_info"].is_null() {
                            return None;
                        }
                        let (table, after, before) = images(event);
                        Some(
                            RowLogInfo::from_values(
                                &table,
                                event["start_ts"].as_u64().unwrap(),
                                event["commit_ts"].as_u64().unwrap(),
                                after.as_deref(),
                                before.as_deref(),
                            )
                            .unwrap(),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default()
    }
    fn typed(value: &LogValue) -> Value {
        match value {
            LogValue::Null => Value::Null,
            LogValue::Int(v) => json!({"go_type":"int64","value":v}),
            LogValue::Uint(v) => json!({"go_type":"uint64","value":v}),
            LogValue::Float32(v) => json!({"go_type":"float32","value":v,"float_bits":v.to_bits()}),
            LogValue::Float64(v) => json!({"go_type":"float64","value":v,"float_bits":v.to_bits()}),
            LogValue::Text(v) => {
                json!({"go_type":"string","value":v,"bytes_hex":v.as_bytes().iter().map(|b| format!("{b:02x}")).collect::<String>()})
            }
            LogValue::Bytes(v) => {
                json!({"go_type":"[]uint8","value":STANDARD.encode(v),"bytes_hex":v.iter().map(|b| format!("{b:02x}")).collect::<String>()})
            }
        }
    }
    fn check(info: &Option<MessageLogInfo>, expected: &Value) {
        assert_eq!(serde_json::to_value(info).unwrap(), expected["value"]);
        if let Some(rows) = info.as_ref().and_then(|i| i.rows.as_ref()) {
            let keys: Vec<Vec<Value>> = rows
                .iter()
                .map(|row| {
                    row.primary_keys
                        .iter()
                        .flatten()
                        .map(|key| json!({"name":key.name,"value":typed(&key.value)}))
                        .collect()
                })
                .collect();
            assert_eq!(json!(keys), expected["typed_primary_keys"]);
        }
    }
    fn ddl(raw: &Value) -> Option<DdlLogInfo> {
        (!raw.is_null()).then(|| DdlLogInfo {
            query: raw["query"].as_str().unwrap().into(),
            start_ts: raw["start_ts"].as_u64().unwrap(),
            commit_ts: raw["commit_ts"].as_u64().unwrap(),
        })
    }

    #[test]
    fn original_get_ddl_action_type() {
        let records = records("TestGetDDLActionType");
        let mut count = 0;
        for record in records.iter().filter(|r| r["kind"] == "ddl_action") {
            let data = &record["data"];
            let action =
                crate::canal::decoder::action::parse_query(data["query"].as_str().unwrap())
                    .unwrap()
                    .0;
            assert_eq!(json!(action), data["action"], "{}", record["site"]);
            count += 1;
        }
        assert_eq!(count, 35);
        println!(
        "COMMON_ORIGINAL TestGetDDLActionType;35 original assertions;35 native DDL classifications"
    );
    }

    #[test]
    fn original_build_message_log_info() {
        let records = records("TestBuildMessageLogInfo");
        let data = operation(&records, "build_log");
        let events = events(&data["events"]);
        assert!(events[0].is_some()); // require.True(ok)
        let info = build_message_log_info(&events);
        assert!(info.is_some());
        let rows = info.as_ref().unwrap().rows.as_ref().unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.kind, "insert");
        assert_eq!(row.database, "test");
        assert_eq!(row.table, "t");
        assert_eq!(
            row.start_ts,
            data["events"][0]["start_ts"].as_u64().unwrap()
        );
        assert_eq!(
            row.commit_ts,
            data["events"][0]["commit_ts"].as_u64().unwrap()
        );
        let keys = row.primary_keys.as_ref().unwrap();
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].name, "id");
        assert_eq!(keys[0].value, LogValue::Int(1));
        check(&info, &data["result"]);
        println!("COMMON_ORIGINAL TestBuildMessageLogInfo;11 original assertions;native rows and typed primary keys");
    }

    #[test]
    fn original_attach_message_log_info() {
        let records = records("TestAttachMessageLogInfo");
        let data = operation(&records, "attach_log");
        let events = events(&data["events"]);
        assert!(events[0].is_some());
        let mut messages = [Message::default()];
        assert!(
            messages[0].key.is_empty()
                && messages[0].value.is_empty()
                && messages[0].log_info.is_none()
        );
        messages[0].rows_count = operation(&records, "set_rows")["after"].as_i64().unwrap();
        let error = attach_message_log_info(&mut messages, &events);
        assert!(error.is_none());
        let info = messages[0].log_info.as_ref();
        assert!(info.is_some());
        let rows = info.unwrap().rows.as_ref().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].kind, "insert");
        assert_eq!(
            rows[0].start_ts,
            data["events"][0]["start_ts"].as_u64().unwrap()
        );
        let keys = rows[0].primary_keys.as_ref().unwrap();
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].value, LogValue::Int(1));
        check(
            &messages[0].log_info,
            &data["messages_after"][0]["log_info"],
        );
        println!(
        "COMMON_ORIGINAL TestAttachMessageLogInfo;8 original assertions;actual message mutation"
    );
    }

    #[test]
    fn original_set_ddl_message_log_info() {
        let records = records("TestSetDDLMessageLogInfo");
        let data = operation(&records, "ddl_log");
        let event = ddl(&data["event"]).unwrap();
        let mut message = Message::default();
        set_ddl_message_log_info(Some(&mut message), Some(&event));
        assert!(message.log_info.is_some());
        let info = message.log_info.as_ref().unwrap();
        assert!(info.ddl.is_some());
        assert_eq!(info.ddl.as_ref().unwrap().query, event.query);
        assert_eq!(info.ddl.as_ref().unwrap().commit_ts, event.commit_ts);
        assert!(info.rows.is_none());
        assert!(info.checkpoint.is_none());
        assert_eq!(info.ddl.as_ref().unwrap().start_ts, event.start_ts);
        check(&message.log_info, &data["after"][0]["log_info"]);
        println!(
            "COMMON_ORIGINAL TestSetDDLMessageLogInfo;6 original assertions;native DDL timestamps"
        );
    }

    #[test]
    fn original_set_checkpoint_message_log_info() {
        let records = records("TestSetCheckpointMessageLogInfo");
        let mut message = Message::default();
        let checkpoints: Vec<_> = records
            .iter()
            .filter(|r| r["kind"] == "checkpoint_log")
            .collect();
        assert_eq!(checkpoints.len(), 2);
        set_checkpoint_message_log_info(Some(&mut message), 789);
        assert!(message.log_info.is_some());
        let info = message.log_info.as_ref().unwrap();
        assert!(info.checkpoint.is_some());
        assert_eq!(info.checkpoint.as_ref().unwrap().commit_ts, 789);
        assert!(info.rows.is_none());
        assert!(info.ddl.is_none());
        check(
            &message.log_info,
            &checkpoints[0]["data"]["after"][0]["log_info"],
        );
        set_checkpoint_message_log_info(Some(&mut message), 900);
        assert_eq!(
            message
                .log_info
                .as_ref()
                .unwrap()
                .checkpoint
                .as_ref()
                .unwrap()
                .commit_ts,
            900
        );
        check(
            &message.log_info,
            &checkpoints[1]["data"]["after"][0]["log_info"],
        );
        println!("COMMON_ORIGINAL TestSetCheckpointMessageLogInfo;6 original assertions;replacement on same message");
    }

    #[test]
    fn native_binding_boundaries_and_setter_preservation() {
        let f = fixture();
        let mut bindings = 0;
        let mut setters = 0;
        let mut shared = Message::default();
        for record in f["supplement"].as_array().unwrap() {
            let data = &record["data"];
            match record["kind"].as_str().unwrap() {
                "supplement_attach" => {
                    bindings += 1;
                    if data["label"] == "nil-message" {
                        // Rust's owned message slice cannot contain a null pointer.
                        assert!(data["panic"].is_string() && data["messages_before"][0].is_null());
                        continue;
                    }
                    let mut messages: Vec<_> = data["messages_before"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|before| {
                            Message::default().with_checkpoint(
                                before["log_info"]["value"]["Checkpoint"]["CommitTs"]
                                    .as_u64()
                                    .unwrap(),
                            )
                        })
                        .collect();
                    for (message, before) in messages
                        .iter_mut()
                        .zip(data["messages_before"].as_array().unwrap())
                    {
                        message.rows_count = before["rows"].as_i64().unwrap();
                    }
                    let error = attach_message_log_info(&mut messages, &events(&data["events"]));
                    let expected = if data["error"].is_null() {
                        Value::Null
                    } else {
                        data["error"]["text"].clone()
                    };
                    assert_eq!(json!(error), expected, "{}", record["site"]);
                    for (message, after) in messages
                        .iter()
                        .zip(data["messages_after"].as_array().unwrap())
                    {
                        assert_eq!(message.rows_count, after["rows"].as_i64().unwrap());
                        check(&message.log_info, &after["log_info"]);
                    }
                }
                "ddl_log" | "checkpoint_log" => {
                    // The first setter receives the three rows from the native input.
                    if shared.log_info.is_none() {
                        let build = f["supplement"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .find(|r| {
                                r["kind"] == "build_log"
                                    && r["data"]["events"].as_array().is_some_and(|e| {
                                        e.len() == 3 && e[0]["table_info"].is_object()
                                    })
                            })
                            .unwrap();
                        shared.log_info = build_message_log_info(&events(&build["data"]["events"]));
                    }
                    let message = (!data["before"][0].is_null()).then_some(&mut shared);
                    if record["kind"] == "ddl_log" {
                        set_ddl_message_log_info(message, ddl(&data["event"]).as_ref());
                    } else {
                        set_checkpoint_message_log_info(message, data["ts"].as_u64().unwrap());
                    }
                    if !data["after"][0].is_null() {
                        check(&shared.log_info, &data["after"][0]["log_info"]);
                    }
                    setters += 1;
                }
                _ => {}
            }
        }
        assert_eq!((bindings, setters), (29, 5));
        println!("COMMON_NATIVE_BOUNDARIES 28 owned-message bindings;1 nil-pointer adaptation;5 preserving setters");
    }

    #[test]
    fn native_build_and_primary_key_types() {
        let f = fixture();
        let mut count = 0;
        for record in f["supplement"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["kind"] == "build_log")
        {
            let data = &record["data"];
            check(
                &build_message_log_info(&events(&data["events"])),
                &data["result"],
            );
            count += 1;
        }
        assert_eq!(count, 14);
        println!("COMMON_NATIVE_BUILD 14 native builds;9 primary-key layouts;physical column order and declared primary flag");
    }

    #[test]
    fn real_encoder_paths_retain_diagnostics_and_open_batch_row_counts() {
        let f = fixture();
        let record = f["supplement"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| {
                r["kind"] == "build_log"
                    && r["data"]["events"]
                        .as_array()
                        .is_some_and(|e| e.len() == 3 && e[0]["table_info"].is_object())
            })
            .unwrap();
        let mut frames = Vec::new();
        for event in record["data"]["events"].as_array().unwrap() {
            let (table, after, before) = images(event);
            let ts = event["commit_ts"].as_u64().unwrap();
            let raw = crate::cdcpb::event::Row {
                key: bytes(
                    &event[if after.is_some() {
                        "after_key"
                    } else {
                        "before_key"
                    }],
                ),
                value: bytes(&event["after"]["row_v2"]),
                old_value: bytes(&event["before"]["row_v2"]),
                op_type: if after.is_some() { 1 } else { 2 },
                start_ts: event["start_ts"].as_u64().unwrap(),
                commit_ts: ts,
                ..Default::default()
            };
            let expected = Some(
                RowLogInfo::from_values(
                    &table,
                    raw.start_ts,
                    ts,
                    after.as_deref(),
                    before.as_deref(),
                )
                .unwrap(),
            );
            let canal = crate::canal::event(&table, &raw, &Default::default(), 65536)
                .unwrap()
                .unwrap();
            let debezium = crate::debezium::row(&table, &raw, &Default::default(), None)
                .unwrap()
                .unwrap();
            let simple = crate::simple::row(&table, &raw, &Default::default(), 65536, None)
                .unwrap()
                .unwrap();
            for message in [canal, debezium, simple] {
                assert_eq!(message.rows_count, 1);
                assert_eq!(
                    message.log_info.unwrap().rows.unwrap(),
                    [expected.clone().unwrap()]
                );
            }
            frames.push(crate::open::row(&table, &raw, None).unwrap().unwrap());
        }
        let messages = crate::open::packets(frames, 65536, 2).unwrap();
        assert_eq!(
            messages.iter().map(|m| m.rows_count).collect::<Vec<_>>(),
            [2, 1]
        );
        let rows: Vec<_> = messages
            .into_iter()
            .flat_map(|m| m.log_info.unwrap().rows.unwrap())
            .map(Some)
            .collect();
        assert_eq!(rows, events(&record["data"]["events"]));
        for message in [
            crate::open::control(
                crate::open::Frame::ddl("test", "t", 99, 3, "create table t(id int)").unwrap(),
                crate::large_message::Compression::None,
            )
            .unwrap(),
            crate::canal::ddl(
                "test",
                "t",
                99,
                3,
                "create table t(id int)",
                &Default::default(),
                65536,
            )
            .unwrap(),
        ] {
            assert_eq!(
                message
                    .with_start_ts(88)
                    .log_info
                    .unwrap()
                    .ddl
                    .unwrap()
                    .start_ts,
                88
            );
        }
        println!("COMMON_PRODUCTION_DIAGNOSTICS 3 native images;Canal Debezium Simple Open;batch counts 2+1;DDL transaction timestamp");
    }
}
