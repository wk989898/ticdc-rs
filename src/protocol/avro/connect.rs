//! Confluent encoding of the Debezium Connect schema and payload.
use super::{wire::Writer, Registry};
use crate::message::Message;
use anyhow::{bail, ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::hash::{DefaultHasher, Hash, Hasher};

fn name(raw: &str) -> String {
    crate::debezium::sanitize(raw, false)
}

fn schema(node: &Value, fallback: &str, defined: &mut HashSet<String>) -> Result<Value> {
    let kind = node["type"].as_str().context("missing Connect type")?;
    let mut out = match kind {
        "struct" => {
            let full = node["name"]
                .as_str()
                .unwrap_or(fallback)
                .split('.')
                .map(name)
                .collect::<Vec<_>>()
                .join(".");
            if !defined.insert(full.clone()) {
                return Ok(json!(full));
            }
            let mut fields = Vec::new();
            for child in node["fields"]
                .as_array()
                .context("missing Connect fields")?
            {
                let key = child["field"]
                    .as_str()
                    .context("missing Connect field name")?;
                let tag = name(key);
                let ty = schema(child, &tag, defined)?;
                let mut field = json!({"name":tag,"connect.field":key});
                if child["optional"] == true {
                    field["type"] = json!(["null", ty]);
                    field["default"] = Value::Null;
                } else {
                    field["type"] = ty;
                }
                if let Some(mysql) = child.get("tidb_type") {
                    field["tidb_type"] = mysql.clone();
                }
                fields.push(field);
            }
            let mut record = json!({"type":"record","name":full,"fields":fields});
            if let Some((ns, short)) = full.rsplit_once('.') {
                record["name"] = json!(short);
                record["namespace"] = json!(ns);
            }
            record
        }
        "array" => {
            json!({"type":"array","items":schema(&node["items"],&format!("{fallback}Item"),defined)?})
        }
        "bytes" if node["name"] == "org.apache.kafka.connect.data.Decimal" => {
            let param = |key: &str| -> Result<u32> {
                Ok(node["parameters"][key]
                    .as_str()
                    .context("missing decimal parameter")?
                    .parse()?)
            };
            json!({"type":"bytes","logicalType":"decimal","precision":param("precision")?,"scale":param("scale")?})
        }
        "int8" | "int16" => json!({"type":"int","connect.type":kind}),
        "int32" => json!({"type":"int"}),
        "int64" => json!({"type":"long"}),
        "boolean" | "string" | "bytes" | "float" | "double" => json!({"type":kind}),
        _ => bail!("unsupported Connect schema type {kind}"),
    };
    for key in ["name", "version", "parameters"] {
        if let Some(value) = node.get(key) {
            out[format!("connect.{key}")] = value.clone();
        }
    }
    Ok(if out.as_object().unwrap().len() == 1 {
        out["type"].take()
    } else {
        out
    })
}

fn write(w: &mut Writer, node: &Value, data: &Value) -> Result<()> {
    let kind = node["type"].as_str().context("missing Connect type")?;
    match kind {
        "struct" => {
            for child in node["fields"]
                .as_array()
                .context("missing Connect fields")?
            {
                let key = child["field"]
                    .as_str()
                    .context("missing Connect field name")?;
                let v = &data[key];
                if child["optional"] == true {
                    w.long(i64::from(!v.is_null()));
                    if v.is_null() {
                        continue;
                    }
                }
                write(w, child, v).with_context(|| format!("encode Debezium field {key}"))?;
            }
        }
        "array" => {
            let items = data.as_array().context("expected array")?;
            if !items.is_empty() {
                w.long(items.len().try_into()?);
                for item in items {
                    write(w, &node["items"], item)?;
                }
            }
            w.long(0);
        }
        "bytes" if node["name"] == "org.apache.kafka.connect.data.Decimal" => {
            let scale = node["parameters"]["scale"]
                .as_str()
                .context("missing decimal scale")?
                .parse()?;
            w.bytes(&super::wire::decimal(
                data.as_str().context("expected decimal")?,
                scale,
            )?);
        }
        "bytes" => w.bytes(&STANDARD.decode(data.as_str().context("expected base64")?)?),
        "string" => w.string(data.as_str().context("expected string")?),
        "boolean" => {
            w.0.push(u8::from(data.as_bool().context("expected boolean")?))
        }
        "int8" | "int16" | "int32" => {
            w.long(i32::try_from(data.as_i64().context("expected integer")?)?.into())
        }
        "int64" => w.long(data.as_i64().context("expected long")?),
        "float" => {
            w.0.extend((data.as_f64().context("expected float")? as f32).to_le_bytes())
        }
        "double" => {
            w.0.extend(data.as_f64().context("expected double")?.to_le_bytes())
        }
        _ => bail!("unsupported Connect type {kind}"),
    }
    Ok(())
}

async fn frame(registry: &Registry, subject: &str, raw: &[u8]) -> Result<Vec<u8>> {
    let mut message: Value = serde_json::from_slice(raw)?;
    let db = message["payload"]["source"]["db"]
        .as_str()
        .unwrap_or_default();
    let cluster = message["payload"]["source"]["cluster_id"]
        .as_str()
        .unwrap_or_default();
    let source_name = format!(
        "{}.{}.Source",
        name(cluster),
        if db.is_empty() { "_".into() } else { name(db) }
    );
    let source = &mut message["schema"];
    // Debezium Avro always has a table string (empty for database DDL),
    // and omits the JSON connector's sequence and snapshot enum metadata.
    if let Some(fields) = source["fields"].as_array_mut() {
        if let Some(src) = fields.iter_mut().find(|v| v["field"] == "source") {
            src["name"] = json!(source_name);
            let fields = src["fields"]
                .as_array_mut()
                .context("missing source schema")?;
            fields.retain(|field| field["field"] != "sequence");
            for field in fields.iter_mut() {
                if field["field"] == "table" {
                    field["optional"] = json!(false);
                } else if field["field"] == "snapshot" {
                    *field = json!({"field":"snapshot","type":"string","optional":true});
                }
            }
            fields.push(json!({"field":"commit_ts","type":"int64","optional":false}));
            fields.push(json!({"field":"cluster_id","type":"string","optional":false}));
        }
    }
    let mut version = DefaultHasher::new();
    source.hash(&mut version);
    let (_, id) = registry
        .cached_or_register(subject, version.finish(), || {
            Ok(schema(source, "ConnectDefault", &mut HashSet::new())?.to_string())
        })
        .await?;
    let mut w = Writer(Vec::new());
    write(&mut w, &message["schema"], &message["payload"])?;
    Ok(id.envelope(&w.0))
}

pub(crate) async fn encode(
    registry: &Registry,
    topic: &str,
    packet: &Message,
    max: usize,
) -> Result<Message> {
    let key = frame(registry, &format!("{topic}-key"), &packet.key).await?;
    let value = frame(registry, &format!("{topic}-value"), &packet.value).await?;
    let size = key.len() + value.len() + crate::large_message::RECORD_OVERHEAD;
    ensure!(size <= max, crate::large_message::TooLarge(size, max));
    Ok(Message {
        key,
        value,
        rows_count: packet.rows_count,
        log_info: packet.log_info.clone(),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::avro::{Codec, Datum};

    #[test]
    fn nullable_images_share_a_named_record_and_preserve_decimal_bytes() {
        let mut image = json!({
            "name":"db.Record","type":"struct","optional":true,"field":"before",
            "fields":[{"field":"amount","type":"bytes","name":"org.apache.kafka.connect.data.Decimal",
                       "parameters":{"precision":"20","scale":"2"}}]
        });
        let before = image.clone();
        image["field"] = json!("after");
        let envelope = json!({"name":"db.Change","type":"struct","fields":[before,image]});
        let converted = schema(&envelope, "Change", &mut HashSet::new()).unwrap();
        assert_eq!(converted["fields"][1]["type"][1], "db.Record");
        let codec = Codec::parse(&converted.to_string()).unwrap();
        let mut w = Writer(Vec::new());
        write(
            &mut w,
            &envelope,
            &json!({"before":null,"after":{"amount":"-1.29"}}),
        )
        .unwrap();
        let (record, used) = codec.decode(&w.0).unwrap();
        assert_eq!(used, w.0.len());
        let Datum::Record(fields) = record else {
            panic!("expected envelope")
        };
        assert_eq!(fields["before"], Datum::Null);
        let Datum::Record(after) = &fields["after"] else {
            panic!("expected row")
        };
        assert_eq!(after["amount"], Datum::Bytes(vec![0xff, 0x7f]));
    }
}
