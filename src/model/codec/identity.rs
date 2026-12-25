//! Schema primary keys follow MySQL first-UNIQUE semantics, independently of row handles.
use serde_json::Value;

pub(crate) fn schema_primary_keys(raw: &Value) -> Vec<Value> {
    if raw["pk_is_handle"] == true {
        return raw["cols"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|col| col["type"]["Flag"].as_u64().unwrap_or(0) & 2 != 0)
            .map(|col| vec![col["name"]["O"].clone()])
            .unwrap_or_default();
    }
    let indexes = raw["index_info"].as_array().into_iter().flatten();
    // Native schema events use the first eligible UNIQUE index as an
    // implicit primary key, even when row routing chooses another handle.
    let primary = indexes
        .clone()
        .find(|index| index["is_primary"] == true)
        .or_else(|| {
            indexes.clone().find(|index| {
                index["is_unique"] == true
                    && index["idx_cols"].as_array().is_some_and(|cols| {
                        !cols.is_empty()
                            && cols.iter().all(|key| {
                                raw["cols"]
                                    .as_array()
                                    .into_iter()
                                    .flatten()
                                    .find(|col| {
                                        col["state"] == 5 && col["name"]["L"] == key["name"]["L"]
                                    })
                                    .is_some_and(|col| {
                                        col["hidden"] != true
                                            && col["type"]["Flag"].as_u64().unwrap_or(0) & 1 != 0
                                    })
                            })
                    })
            })
        });
    primary
        .and_then(|index| index["idx_cols"].as_array())
        .into_iter()
        .flatten()
        .map(|col| col["name"]["O"].clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::Table;

    #[test]
    fn native_handle_selection_and_schema_primary_keys_follow_distinct_rules() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/mq-identity-native.json"
        ))
        .unwrap();
        let cases = fixture["handles"].as_array().unwrap();
        assert_eq!(cases.len(), 8);
        for case in cases {
            let table = Table::from_value(&case["table_info"], "keys", "items").unwrap();
            let ids = table
                .keys
                .iter()
                .map(|(position, _)| table.columns[*position].id)
                .collect::<Vec<_>>();
            assert_eq!(
                serde_json::json!(ids),
                case["handle_ids"],
                "{}",
                case["name"]
            );
            assert_eq!(
                serde_json::json!(schema_primary_keys(&case["table_info"])),
                case["schema_primary_names"],
                "{}",
                case["name"]
            );
            if case["name"] == "prefix_unique_retains_prefix" {
                assert_eq!(table.keys[0].1, Some(3));
            }
            let packet = crate::simple::ddl(
                0,
                "",
                470232271403876354,
                Some(&table),
                None,
                &Default::default(),
                1_000_000,
                0,
            )
            .unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&packet.value).unwrap(),
                case["simple_schema"],
                "{}",
                case["name"]
            );
        }
    }
}
