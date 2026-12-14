use super::*;

#[test]
fn native_view_metadata_and_nil_events_match_go_simple_avro_bytes() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/mq-view-metadata-native.json"
    ))
    .unwrap();
    let previous = &fixture["cases"][0]["table_info"];
    let config = Config {
        encoding_format: "avro".into(),
        ..Default::default()
    };
    let mut checked = 0;
    for case in fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["protocol"] == "simple-avro")
    {
        assert!(case["encode_error"].is_null() && case["encode_panic"].is_null());
        assert_eq!(case["omitted"], false);
        let target = (
            case["target_schema"].as_str().unwrap().to_owned(),
            case["target_table"].as_str().unwrap().to_owned(),
        );
        let metadata = crate::mq::DdlMetadata {
            info: &case["table_info"],
            previous_info: Some(previous),
            header: None,
            previous: None,
            target_header: Some(&target),
            target_previous: None,
        };
        let table = crate::kafka::simple_view_metadata(
            case["source_schema"].as_str().unwrap(),
            case["source_table"].as_str().unwrap(),
            metadata,
        )
        .unwrap();
        let native = STANDARD.decode(case["value"].as_str().unwrap()).unwrap();
        let expected = read(&native);
        let build = payload(&expected)["buildTs"].as_i64().unwrap();
        let actual = ddl(
            case["ddl_type"].as_u64().unwrap(),
            case["query"].as_str().unwrap(),
            case["commit_ts"].as_u64().unwrap(),
            table.as_ref(),
            None,
            &config,
            1_000_000,
            build,
        )
        .unwrap();
        assert_eq!(read(&actual.value), expected);
        assert_eq!(actual.value, native);
        checked += 1;
    }
    assert_eq!(checked, 12);
}

#[test]
fn native_target_route_simple_avro_rows_bootstrap_and_ddl_are_byte_exact() {
    use crate::mq::routing_tests::{fixture, table, values, TS};
    let fixture = fixture();
    let table = table(&fixture);
    let cfg = Config {
        encoding_format: "avro".into(),
        ..Default::default()
    };
    let mut checked = 0;
    for (records, dml) in [(&fixture["cases"], true), (&fixture["ddls"], false)] {
        for case in records
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["protocol"] == "simple-avro")
        {
            let native = STANDARD.decode(case["value"].as_str().unwrap()).unwrap();
            let expected = read(&native);
            let build = payload(&expected)["buildTs"].as_i64().unwrap();
            let kind = case["kind"].as_str().unwrap();
            let actual = if dml {
                let (after, before) = values(kind);
                row_values(
                    &table,
                    42,
                    TS,
                    after.as_deref(),
                    before.as_deref(),
                    None,
                    &cfg,
                    1_000_000,
                    None,
                    build,
                )
                .unwrap()
            } else if kind == "bootstrap" {
                bootstrap(&table, &cfg, 1_000_000, build).unwrap()
            } else {
                let action = case["ddl_type"].as_u64().unwrap();
                ddl(
                    action,
                    case["query"].as_str().unwrap(),
                    TS,
                    (action != 2).then_some(&table),
                    None,
                    &cfg,
                    1_000_000,
                    build,
                )
                .unwrap()
            };
            assert_eq!(read(&actual.value), expected, "{kind}");
            assert_eq!(actual.value, native, "{kind}");
            checked += 1;
        }
    }
    assert_eq!(checked, 7);
}

/// Independent, schema-driven reader used only to compare Go and Rust bytes.
/// It deliberately does not share the production writer's branch constants.
pub(super) fn read(bytes: &[u8]) -> Value {
    struct Reader<'a> {
        bytes: &'a [u8],
        definitions: BTreeMap<String, Value>,
    }
    impl Reader<'_> {
        fn take(&mut self, n: usize) -> Vec<u8> {
            let v = self.bytes[..n].to_vec();
            self.bytes = &self.bytes[n..];
            v
        }
        fn long(&mut self) -> i64 {
            let mut out = 0u64;
            for shift in (0..70).step_by(7) {
                let b = self.take(1)[0];
                out |= u64::from(b & 127) << shift;
                if b & 128 == 0 {
                    return ((out >> 1) as i64) ^ -((out & 1) as i64);
                }
            }
            panic!("Avro varint overflow")
        }
        fn blob(&mut self) -> Vec<u8> {
            let n = usize::try_from(self.long()).unwrap();
            self.take(n)
        }
        fn name(schema: &Value) -> String {
            if let Some(name) = schema.as_str() {
                return name.into();
            }
            let Some(name) = schema["name"].as_str() else {
                return schema["type"].as_str().unwrap().into();
            };
            match schema["namespace"].as_str() {
                Some(namespace) => format!("{namespace}.{name}"),
                None => name.into(),
            }
        }
        fn value(&mut self, schema: &Value) -> Value {
            if let Some(types) = schema.as_array() {
                let index = usize::try_from(self.long()).unwrap();
                let branch = &types[index];
                if branch == "null" {
                    return Value::Null;
                }
                let name = Self::name(branch);
                let v = self.value(branch);
                return json!({name:v});
            }
            if let Some(name) = schema.as_str() {
                return match name {
                    "null" => Value::Null,
                    "boolean" => {
                        let v = self.take(1)[0];
                        assert!(v <= 1);
                        json!(v == 1)
                    }
                    "long" | "int" => json!(self.long()),
                    "float" => {
                        json!({"float32_bits":u32::from_le_bytes(self.take(4).try_into().unwrap())})
                    }
                    "double" => {
                        json!({"float64_bits":u64::from_le_bytes(self.take(8).try_into().unwrap())})
                    }
                    "string" => {
                        let bytes = self.blob();
                        match String::from_utf8(bytes) {
                            Ok(s) => json!(s),
                            Err(error) => {
                                json!({"invalid_utf8":STANDARD.encode(error.into_bytes())})
                            }
                        }
                    }
                    "bytes" => json!(STANDARD.encode(self.blob())),
                    _ => {
                        let definition = self.definitions[name].clone();
                        self.value(&definition)
                    }
                };
            }
            match schema["type"].as_str().unwrap() {
                "record" => {
                    let mut out = serde_json::Map::new();
                    for field in schema["fields"].as_array().unwrap() {
                        out.insert(
                            field["name"].as_str().unwrap().into(),
                            self.value(&field["type"]),
                        );
                    }
                    Value::Object(out)
                }
                "enum" => {
                    let index = usize::try_from(self.long()).unwrap();
                    schema["symbols"][index].clone()
                }
                "array" | "map" => {
                    let mut array = Vec::new();
                    let mut map = serde_json::Map::new();
                    loop {
                        let mut count = self.long();
                        if count == 0 {
                            break;
                        }
                        let end = if count < 0 {
                            count = -count;
                            let size = usize::try_from(self.long()).unwrap();
                            Some(self.bytes.len() - size)
                        } else {
                            None
                        };
                        assert!(count <= 1_000_000);
                        for _ in 0..count {
                            if schema["type"] == "map" {
                                let key = String::from_utf8(self.blob()).unwrap();
                                assert!(map.insert(key, self.value(&schema["values"])).is_none());
                            } else {
                                array.push(self.value(&schema["items"]));
                            }
                        }
                        if let Some(end) = end {
                            assert_eq!(end, self.bytes.len())
                        }
                    }
                    if schema["type"] == "map" {
                        Value::Object(map)
                    } else {
                        Value::Array(array)
                    }
                }
                other => panic!("unsupported test reader schema {other}"),
            }
        }
    }
    let schema: Value = serde_json::from_str(include_str!("message.avsc")).unwrap();
    let definitions = schema
        .as_array()
        .unwrap()
        .iter()
        .map(|v| (Reader::name(v), v.clone()))
        .collect();
    let mut reader = Reader { bytes, definitions };
    let result = reader.value(&schema);
    assert!(reader.bytes.is_empty());
    result
}
pub(super) fn payload(v: &Value) -> &Value {
    v["com.pingcap.simple.avro.Message"]["payload"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap()
}
pub(super) fn normalized(mut value: Value) -> Value {
    fn visit(v: &mut Value) {
        match v {
            Value::Array(values) => {
                for v in values {
                    visit(v)
                }
            }
            Value::Object(fields) => {
                for (key, v) in fields {
                    if key == "buildTs" {
                        *v = json!(0)
                    } else if key == "claimCheckLocation" && !v.is_null() {
                        *v = json!({"string":"$CLAIM"})
                    } else {
                        visit(v)
                    }
                }
            }
            _ => {}
        }
    }
    visit(&mut value);
    value
}
#[test]
fn native_avro_all_types_schema_unions_controls_and_rows() {
    if super::tests::utc_oracle(
        "simple::avro_tests::native_avro_all_types_schema_unions_controls_and_rows",
    ) {
        return;
    }
    let fixture: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/simple-avro-native.json")).unwrap();
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 42);
    let cfg = Config {
        encoding_format: "avro".into(),
        ..Default::default()
    };
    cfg.validate().unwrap();
    let mut checked = 0;
    let mut exact = 0;
    for case in fixture["cases"].as_array().unwrap() {
        let table = Table::from_value(&case["table_info"], "simple", "items").unwrap();
        let hex = case["raw"].as_str().unwrap();
        let raw = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect::<Vec<_>>();
        let mut key = table.prefix.clone();
        key.extend((1u64 ^ (1 << 63)).to_be_bytes());
        let values = table.wire_values(&key, &raw).unwrap();
        for record in case["messages"].as_array().unwrap() {
            let native = STANDARD.decode(record["value"].as_str().unwrap()).unwrap();
            let expected = read(&native);
            let build = payload(&expected)["buildTs"].as_i64().unwrap();
            let kind = record["kind"].as_str().unwrap();
            let actual = match kind {
                "watermark" => watermark(470232271403876354, &cfg, build).unwrap(),
                "bootstrap" => bootstrap(&table, &cfg, 100_000_000, build).unwrap(),
                "INSERT" | "UPDATE" | "DELETE" => row_values(
                    &table,
                    42,
                    470232271403876354,
                    if kind != "DELETE" {
                        Some(&values)
                    } else {
                        None
                    },
                    if kind != "INSERT" {
                        Some(&values)
                    } else {
                        None
                    },
                    Some(Checksum {
                        version: 1,
                        corrupted: false,
                        current: 123,
                        previous: 456,
                    }),
                    &cfg,
                    100_000_000,
                    None,
                    build,
                )
                .unwrap(),
                _ => ddl(
                    kind.parse().unwrap(),
                    "ALTER TABLE simple.items ADD COLUMN n INT",
                    470232271403876354,
                    Some(&table),
                    None,
                    &cfg,
                    100_000_000,
                    build,
                )
                .unwrap(),
            };
            assert!(actual.key.is_empty());
            assert_eq!(
                read(&actual.value),
                expected,
                "case {} kind {kind}",
                case["name"]
            );
            if !matches!(kind, "INSERT" | "UPDATE" | "DELETE") {
                assert_eq!(actual.value, native, "bytes {} {kind}", case["name"]);
                exact += 1;
            }
            checked += 1;
        }
    }
    assert_eq!(checked, 546);
    assert_eq!(exact, 420);
    assert_eq!(fixture["ddl_types"].as_object().unwrap().len(), 256);
    for (kind, expected) in fixture["ddl_types"].as_object().unwrap() {
        assert_eq!(ddl_kind(kind.parse().unwrap()), expected.as_str().unwrap());
    }
}

#[test]
fn native_avro_previous_schema_and_create_omission() {
    let fixture: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/simple-avro-native.json")).unwrap();
    let cfg = Config {
        encoding_format: "avro".into(),
        ..Default::default()
    };
    assert_eq!(fixture["pre_ddl"].as_array().unwrap().len(), 4);
    for case in fixture["pre_ddl"].as_array().unwrap() {
        let table = Table::from_value(&case["table_info"], "simple", "items").unwrap();
        let previous = Table::from_value(&case["previous_info"], "previous", "items").unwrap();
        let native = STANDARD.decode(case["value"].as_str().unwrap()).unwrap();
        let expected = read(&native);
        let build = payload(&expected)["buildTs"].as_i64().unwrap();
        let message = ddl(
            case["kind"].as_u64().unwrap(),
            "DDL with previous schema",
            470232271403876354,
            Some(&table),
            Some(&previous),
            &cfg,
            1000000,
            build,
        )
        .unwrap();
        assert_eq!(
            message.value, native,
            "DDL previous schema {}",
            case["kind"]
        );
    }
}

#[test]
fn native_defaults_preserve_bit_bytes_and_both_wire_formats() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/simple-default-native.json"
    ))
    .unwrap();
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 13);
    for case in fixture["cases"].as_array().unwrap() {
        let table = Table::from_value(&case["table_info"], "defaults", "items").unwrap();
        for format in ["json", "avro"] {
            let native = STANDARD
                .decode(case["messages"][format]["value"].as_str().unwrap())
                .unwrap();
            let build = if format == "json" {
                serde_json::from_slice::<Value>(&native).unwrap()["buildTs"]
                    .as_i64()
                    .unwrap()
            } else {
                payload(&read(&native))["buildTs"].as_i64().unwrap()
            };
            let cfg = Config {
                encoding_format: format.into(),
                ..Default::default()
            };
            let message = bootstrap(&table, &cfg, 1000000, build).unwrap();
            assert_eq!(message.value, native, "{} {format}", case["name"]);
        }
    }
}
