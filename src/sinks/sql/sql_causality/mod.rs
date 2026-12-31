//! Conflict keys from the pinned native MySQL sink, including both row images.
use crate::compat::collections::BTreeSet;
use crate::{cdcpb::event::Row, codec::Table};
use anyhow::{Context, Result};

struct Part {
    offset: usize,
    byte_prefix: Option<usize>,
}

pub(crate) struct Keys {
    // Retain an unusable index's ordinal: it is part of the native key suffix.
    indexes: Vec<Option<Vec<Part>>>,
    dispatcher: u64,
    serialize_table: bool,
}

fn hash(bytes: &[u8]) -> u64 {
    u64::from(bytes.iter().fold(2_166_136_261u32, |h, b| {
        (h ^ u32::from(*b)).wrapping_mul(16_777_619)
    }))
}

impl Keys {
    pub(crate) fn new(table: &Table, dispatcher: u64) -> Result<Self> {
        let schema: serde_json::Value = serde_json::from_str(&table.fingerprint)?;
        // A nullable key can disappear from just one image of an UPDATE.
        // Every event without a stable handle must share the same dependency.
        let mut fallback = if table.keyless() {
            Some("keyless")
        } else if !table.exact_compaction_handle() {
            Some("inexact_handle")
        } else {
            None
        };
        let mut indexes = Vec::new();
        if table.integer {
            indexes.extend(table.columns.iter().enumerate().filter_map(|(i, c)| {
                (c.flag & 2 != 0).then_some(Some(vec![Part {
                    offset: i,
                    byte_prefix: None,
                }]))
            }));
        }
        for index in schema["index_info"].as_array().into_iter().flatten() {
            if index["is_primary"] != true && index["is_unique"] != true {
                continue;
            }
            let columns = index["idx_cols"]
                .as_array()
                .context("missing causality index columns")?;
            if columns.is_empty() {
                continue;
            }
            let mut offsets = Vec::new();
            for key in columns {
                let raw = crate::codec::index_column(&schema, key)?;
                let offset = table.columns.iter().position(|c| raw["id"] == c.id);
                let Some(offset) = offset.filter(|i| !table.columns[*i].generated()) else {
                    fallback.get_or_insert("generated_or_missing");
                    offsets.clear();
                    break;
                };
                let column = &table.columns[offset];
                let prefix = key["length"].as_u64().filter(|n| *n > 0);
                // A binary character set counts bytes. A _bin collation on a
                // text column can still count characters or ignore padding.
                let byte_prefix = if let Some(len) = prefix {
                    if column.binary_charset() && matches!(column.tp, 15 | 249..=254) {
                        Some(usize::try_from(len)?)
                    } else {
                        fallback.get_or_insert("text_prefix");
                        None
                    }
                } else {
                    if !column.exact_key_bytes() {
                        fallback.get_or_insert("collation");
                    }
                    None
                };
                offsets.push(Part {
                    offset,
                    byte_prefix,
                });
            }
            indexes.push((!offsets.is_empty()).then_some(offsets));
        }
        if let Some(reason) = fallback {
            crate::ticdc_metrics::pipeline::sql_table_fallback(reason);
        }
        Ok(Self {
            indexes,
            dispatcher,
            serialize_table: fallback.is_some(),
        })
    }

    pub(crate) fn image(&self, table: &Table, values: &[String]) -> Result<Vec<Vec<u8>>> {
        let mut result = Vec::new();
        for (ordinal, index) in self.indexes.iter().enumerate() {
            let Some(index) = index else { continue };
            if index.iter().any(|part| values[part.offset] == "NULL") {
                continue;
            }
            let mut key = Vec::new();
            for part in index {
                let i = part.offset;
                let mut bytes = table.columns[i].key_bytes(&values[i])?;
                if let Some(len) = part.byte_prefix {
                    bytes.truncate(len);
                }
                key.extend(bytes);
                key.push(0);
            }
            key.extend_from_slice(&(ordinal as u64).to_be_bytes());
            key.extend_from_slice(&self.dispatcher.to_be_bytes());
            result.push(key);
        }
        Ok(result)
    }

    pub(crate) fn order_table(mut self, ordered: bool) -> Self {
        self.serialize_table |= ordered;
        self
    }

    pub(crate) fn row(&self, table: &Table, row: &Row) -> Result<BTreeSet<u64>> {
        if self.serialize_table {
            return Ok(BTreeSet::from([hash(&self.dispatcher.to_be_bytes())]));
        }
        let mut images = Vec::new();
        for raw in [&row.value, &row.old_value] {
            if raw.is_empty() {
                continue;
            }
            images.extend(self.image(table, &table.decode(raw, table.handle(&row.key)?)?)?);
        }
        if images.is_empty() {
            images.push(self.dispatcher.to_be_bytes().to_vec());
        }
        Ok(images.iter().map(|key| hash(key)).collect())
    }
}

#[cfg(test)]
mod pinned_mysql_sink_tests {
    //! The pinned original regressions use native schema-order chunks, not KV input.
    use super::*;
    use serde_json::Value;

    fn fixture() -> Value {
        let value: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/mysql-sink-original-native.json"
        ))
        .unwrap();
        assert_eq!(
            value["source_commit"],
            "07713a9579ca948514e5e208cb8aa81a2afc6790"
        );
        assert_eq!(value["roots"].as_array().unwrap().len(), 12);
        assert_eq!(
            value["source_chunks_are_decoded_inputs_not_TiKV_subscription"],
            true
        );
        value
    }

    fn calls<'a>(value: &'a Value, root: &str, kind: &str) -> Vec<&'a Value> {
        value["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|record| record["root"] == root && record["kind"] == kind)
            .collect()
    }

    fn items(value: &Value) -> &[Value] {
        value["items"].as_array().unwrap()
    }

    fn bytes(value: &Value) -> Vec<u8> {
        assert_eq!(value["go_type"], "[]uint8");
        items(value)
            .iter()
            .map(|byte| {
                assert_eq!(byte["go_type"], "uint8");
                u8::try_from(byte["value"].as_u64().unwrap()).unwrap()
            })
            .collect()
    }

    fn table(value: &Value) -> Table {
        assert_eq!(value["go_type"], "*common.TableInfo");
        let native = &value["value"];
        Table::from_value(
            &native["table_info"],
            native["schema"].as_str().unwrap(),
            native["table"].as_str().unwrap(),
        )
        .unwrap()
    }

    fn dispatcher(value: &Value) -> u64 {
        assert_eq!(value["go_type"], "common.DispatcherID");
        assert_eq!(value["value"]["high"], 2);
        value["value"]["low"].as_u64().unwrap()
    }

    fn literals(table: &Table, native: &Value, row: &Value) -> Vec<String> {
        assert_eq!(row["empty"], false);
        assert_eq!(row["schema_order_not_visible_column_order"], true);
        let columns = native["value"]["table_info"]["cols"].as_array().unwrap();
        let cells = row["cells"].as_array().unwrap();
        assert_eq!(columns.len(), cells.len());
        table
            .columns
            .iter()
            .map(|column| {
                let position = columns
                    .iter()
                    .position(|value| value["id"] == column.id)
                    .unwrap();
                let cell = &cells[position];
                assert_eq!(cell["column_index"], position);
                if cell["is_null"] == true {
                    return "NULL".into();
                }
                assert!(matches!(column.tp, 3 | 8));
                let raw = cell["raw_hex"].as_str().unwrap();
                assert_eq!(raw.len(), 16);
                let raw = (0..8)
                    .map(|offset| u8::from_str_radix(&raw[offset * 2..offset * 2 + 2], 16).unwrap())
                    .collect::<Vec<_>>();
                i64::from_le_bytes(raw.try_into().unwrap()).to_string()
            })
            .collect()
    }

    #[test]
    fn original_virtual_generated_column_key_uses_the_schema_column_id() {
        let value = fixture();
        let calls = calls(
            &value,
            "TestGenKeyListUsesSchemaIndexWithVirtualGeneratedColumn",
            "operation_genKeyList",
        );
        assert_eq!(calls.len(), 1);
        let arguments = items(&calls[0]["data"]["arguments"]);
        assert_eq!(arguments.len(), 5);
        let table = table(&arguments[4]);
        assert_eq!(arguments[1]["value"], 0);
        let native_indexes = items(&arguments[4]["value"]["index_columns"]);
        assert_eq!(native_indexes.len(), 1);
        assert_eq!(native_indexes[0], arguments[2]);
        let keys = Keys::new(&table, dispatcher(&arguments[3])).unwrap();
        assert_eq!(keys.indexes.len(), 1);
        let actual = keys
            .image(
                &table,
                &literals(&table, &arguments[4], &arguments[0]["value"]),
            )
            .unwrap();
        assert_eq!(actual.len(), 1);
        assert!(!actual[0].is_empty());
        assert_eq!(&actual[0][..2], b"1\0");
        assert_eq!(actual[0], bytes(&items(&calls[0]["data"]["returns"])[0]));
    }

    #[test]
    fn original_update_and_delete_share_the_key_after_a_virtual_generated_column() {
        let value = fixture();
        let calls = calls(
            &value,
            "TestGenRowKeysStableAcrossUpdateAndDeleteWithVirtualGeneratedColumn",
            "operation_genRowKeys",
        );
        assert_eq!(calls.len(), 2);
        let mut observed = Vec::new();
        for (call, kind) in calls.iter().zip([2, 0]) {
            let arguments = items(&call["data"]["arguments"]);
            assert_eq!(arguments.len(), 3);
            assert_eq!(arguments[0]["go_type"], "event.RowChange");
            assert_eq!(arguments[0]["value"]["row_type"], kind);
            let table = table(&arguments[1]);
            let keys = Keys::new(&table, dispatcher(&arguments[2])).unwrap();
            let mut actual = Vec::new();
            for field in ["row", "pre_row"] {
                let row = &arguments[0]["value"][field];
                if row["empty"] == true {
                    continue;
                }
                actual.extend(
                    keys.image(&table, &literals(&table, &arguments[1], row))
                        .unwrap(),
                );
            }
            assert!(!actual.is_empty());
            let expected = items(&items(&call["data"]["returns"])[0])
                .iter()
                .map(bytes)
                .collect::<Vec<_>>();
            assert_eq!(actual, expected);
            observed.push(actual);
        }
        assert!(observed[1].iter().any(|key| observed[0].contains(key)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_keys_keep_schema_offsets_all_indexes_and_both_row_images() {
        let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-causality-keys-native.json"
        ))
        .unwrap();
        assert!(cases.len() > 150);
        for case in cases {
            let table = Table::from_value(&case["table"], "test", "keys").unwrap();
            let keys = Keys::new(&table, case["dispatcher"].as_u64().unwrap()).unwrap();
            let literals = |name: &str| {
                case[name].as_array().map(|values| {
                    values
                        .iter()
                        .map(|v| v.as_str().unwrap().to_owned())
                        .collect::<Vec<_>>()
                })
            };
            let mut actual = Vec::new();
            if let Some(values) = literals("literals") {
                actual.extend(keys.image(&table, &values).unwrap());
            } else {
                for name in ["after", "before"] {
                    if let Some(values) = literals(name) {
                        actual.extend(keys.image(&table, &values).unwrap());
                    }
                }
            }
            let encode = |key: &[u8]| key.iter().map(|b| format!("{b:02x}")).collect::<String>();
            if let Some(expected) = case["key"].as_str() {
                assert_eq!(actual.len(), 1);
                assert_eq!(encode(&actual[0]), expected, "{case}");
                assert_eq!(hash(&actual[0]), case["hash"].as_u64().unwrap());
            } else {
                let expected = case["keys"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap().to_owned())
                    .collect::<Vec<_>>();
                assert_eq!(
                    actual.iter().map(|k| encode(k)).collect::<Vec<_>>(),
                    expected,
                    "{case}"
                );
                assert_eq!(
                    actual.iter().map(|k| hash(k)).collect::<Vec<_>>(),
                    case["hashes"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|v| v.as_u64().unwrap())
                        .collect::<Vec<_>>()
                );
            }
        }
    }

    #[test]
    fn non_exact_unique_keys_serialize_even_with_an_integer_primary_key() -> Result<()> {
        use serde_json::json;
        let mut schema = json!({"id":120,"pk_is_handle":true,"cols":[
            {"id":1,"state":5,"name":{"O":"id"},"type":{"Tp":3,"Flag":3}},
            {"id":2,"state":5,"name":{"O":"k"},"type":{"Tp":15,"Flag":5,
                "Charset":"utf8mb4","Collate":"utf8mb4_bin","Flen":16}}
        ],"index_info":[{"id":1,"is_unique":true,"state":5,
            "idx_cols":[{"name":{"O":"k"},"length":-1,"offset":1}]}]});
        let serialized = |schema: &serde_json::Value| -> Result<bool> {
            let table = Table::from_value(schema, "db", "t")?;
            Ok(Keys::new(&table, 120)?.serialize_table)
        };
        assert!(serialized(&schema)?);
        schema["cols"][1]["type"]["Collate"] = json!("utf8mb4_0900_bin");
        assert!(!serialized(&schema)?);
        schema["index_info"][0]["idx_cols"][0]["length"] = json!(3);
        assert!(serialized(&schema)?);
        schema["cols"][1]["type"]["Charset"] = json!("binary");
        schema["cols"][1]["type"]["Collate"] = json!("binary");
        let table = Table::from_value(&schema, "db", "t")?;
        let keys = Keys::new(&table, 120)?;
        assert!(!keys.serialize_table);
        let secondary = |hex: &str| -> Result<Vec<u8>> {
            Ok(keys
                .image(&table, &["1".into(), format!("X'{hex}'")])?
                .pop()
                .unwrap())
        };
        assert_eq!(secondary("41002061")?, secondary("41002062")?);
        assert_ne!(secondary("41002061")?, secondary("61002061")?);
        assert_ne!(secondary("410020")?, secondary("4100")?);
        schema["index_info"] = json!([]);
        assert!(!serialized(&schema)?);
        Ok(())
    }

    #[test]
    fn nullable_unique_transitions_keep_the_same_dependency_in_both_directions() -> Result<()> {
        use serde_json::json;
        let schema = json!({"id":120,"force_replicate":true,"cols":[
            {"id":1,"state":5,"name":{"O":"k"},"type":{"Tp":3,"Flag":4}},
            {"id":2,"state":5,"name":{"O":"v"},"type":{"Tp":3,"Flag":4}}
        ],"index_info":[
            {"id":1,"is_unique":true,"state":5,"idx_cols":[{"name":{"O":"k"},"length":-1,"offset":0}]},
            {"id":2,"is_unique":true,"state":5,"idx_cols":[{"name":{"O":"v"},"length":-1,"offset":1}]}
        ]});
        let table = Table::from_value(&schema, "db", "t")?;
        let keys = Keys::new(&table, 120)?;
        let null = vec![128, 0, 0, 0, 2, 0, 1, 2];
        let value = vec![128, 0, 1, 0, 1, 0, 1, 2, 1, 0, 3];
        let mut key = table.prefix.clone();
        key.extend_from_slice(&((1u64 << 63) + 1).to_be_bytes());
        let dependencies = |old_value, value| {
            keys.row(
                &table,
                &Row {
                    key: key.clone(),
                    op_type: 1,
                    old_value,
                    value,
                    ..Default::default()
                },
            )
        };
        let insert = dependencies(vec![], null.clone())?;
        assert_eq!(insert, dependencies(null.clone(), value.clone())?);
        assert_eq!(insert, dependencies(value, null)?);
        Ok(())
    }

    #[test]
    fn delete_and_reinsert_with_pad_space_share_a_dependency() -> Result<()> {
        use serde_json::json;
        let schema = json!({"id":120,"cols":[
            {"id":1,"state":5,"name":{"O":"k"},"type":{"Tp":15,"Flag":3,"Flen":16,
                "Charset":"utf8mb4","Collate":"utf8mb4_bin"}}
        ],"index_info":[{"id":1,"is_unique":true,"is_primary":true,"state":5,
            "idx_cols":[{"name":{"O":"k"},"length":-1,"offset":0}]}]});
        let table = Table::from_value(&schema, "db", "t")?;
        let keys = Keys::new(&table, 120)?;
        let row = |id: u64, op_type, old_value, value| {
            let mut key = table.prefix.clone();
            key.extend_from_slice(&((1u64 << 63) + id).to_be_bytes());
            Row {
                key,
                op_type,
                old_value,
                value,
                ..Default::default()
            }
        };
        let delete = row(1, 2, vec![128, 0, 1, 0, 0, 0, 1, 1, 0, b'a'], vec![]);
        let insert = row(2, 1, vec![], vec![128, 0, 1, 0, 0, 0, 1, 2, 0, b'a', b' ']);
        assert!(!keys
            .row(&table, &delete)?
            .is_disjoint(&keys.row(&table, &insert)?));
        Ok(())
    }
}
