use super::*;
use serde_json::json;
use std::collections::BTreeMap;

pub(super) fn event(event: &DmlEvent) -> Value {
    let columns = |columns: &Option<Vec<Column>>| {
        columns.as_ref().map(|columns|columns.iter().zip(&event.metadata.fields).map(|(column,field)|json!({"name":column.name,"tp":column.mysql_type,"flags":column.flags,"value":super::stream_tests::scalar(&column.value,field.length)})).collect::<Vec<_>>())
    };
    json!({"table_id":event.table_id,"commit_ts":event.commit_ts,"schema":event.schema,"table":event.table,"table_info":event.table_info(),"rows":[{"row_type":wire::tests::row_type(event.kind),"after":columns(&event.columns),"before":columns(&event.before)}]})
}

#[tokio::test]
async fn actual_consumer_matches_all_native_JSON_stages_and_captured_events() {
    let fixture = wire::tests::fixture();
    let (mut stages, mut failures, mut materialized, mut fields) = (0, 0, 0, 0);
    for case in fixture["cases"].as_array().unwrap() {
        let label = case["input"]["label"].as_str().unwrap();
        let extension = case["input"]["extension"].as_bool().unwrap();
        let (mut pool, mut peer, mut trace) = (None, None, None);
        let upstream = if case["input"]["upstream"] == true {
            let snapshot = json!({"columns":[{"name":"id","type":3,"flags":0,"charset":63,"length":11},{"name":"v","type":15,"flags":0,"charset":45,"length":20}],"rows":[["31","7265736f6c766564"]]});
            let input = json!({"snapshots":vec![snapshot;32]});
            let (p, task, commands) = snapshot::tests::setup(&input).await;
            let source = Arc::new(SnapshotSource::new(p.clone(), 1 << 20).unwrap());
            pool = Some(p);
            peer = Some(task);
            trace = Some(commands);
            Some(source)
        } else {
            None
        };
        let mut decoder = Decoder::with_sources(
            extension,
            Compression::None,
            1 << 20,
            SharedTables::default(),
            None,
            upstream,
        )
        .unwrap();
        let mut captures = BTreeMap::new();
        let mut inputs = case["input"]["actions"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|a| a["op"] == "add");
        for expected in case["native"]["trace"].as_array().unwrap() {
            let op = expected["op"].as_str().unwrap();
            let handle = expected["handle"].as_str().unwrap();
            let result:Result<Value>=match op {
                "add"=>{let action=inputs.next().unwrap();let bytes=wire::tests::bytes(action["hex"].as_str().unwrap());decoder.add_key_value(&[],&bytes).map(|_|json!({"bytes":bytes.len()}))}
                "has"=>decoder.has_next().map(|kind|json!({"type":match kind{None=>0,Some(MessageType::Row)=>1,Some(MessageType::Ddl)=>2,Some(MessageType::Resolved)=>3},"exists":kind.is_some()})),
                "dml"=>decoder.next_dml_message().map(|message|{
                    let result=json!({"table_id":message.table_id,"schema":message.schema,"table":message.table,"commit_ts":message.commit_ts,"row_type":wire::tests::row_type(message.kind)});captures.insert(handle.to_owned(),message);result
                }),
                "materialize"=>{
                    let message=captures.get(handle).expect("native fixture has a valid captured handle");message.materialize_async().await.map(|e|event(&e))
                }
                "resolved"=>decoder.next_resolved_event().map(|ts|json!({"ts":ts})),
                "ddl"=>decoder.next_ddl_event().and_then(|e|Ok(serde_json::to_value(e)?)),
                _=>panic!("unsupported native action {op}"),
            };
            assert_eq!(
                result.is_ok(),
                expected["ok"].as_bool().unwrap(),
                "{label} {op}: {:?}",
                result.as_ref().err()
            );
            match result {
                Ok(value) => {
                    assert_eq!(value, expected["data"], "{label} {op}");
                    if op == "materialize" {
                        materialized += 1;
                        for side in ["after", "before"] {
                            fields += value["rows"][0][side].as_array().map_or(0, Vec::len);
                        }
                    }
                }
                Err(_) => failures += 1,
            }
            stages += 1;
        }
        if let Some(pool) = pool {
            assert_eq!(
                json!(*trace.unwrap().lock().unwrap()),
                case["native"]["commands"],
                "{label}"
            );
            snapshot::tests::finish(
                pool,
                peer.unwrap(),
                !case["native"]["commands"].as_array().unwrap().is_empty(),
            )
            .await;
        }
    }
    assert_eq!(
        (stages, failures, materialized, fields),
        (1592, 227, 234, 464)
    );
    println!("CANAL_NATIVE_JSON_CONSUMER 403 cases;1592 stages;227 native rejections;234 events;464 fields");
}
