use super::*;
use crate::mq_route::pinned_original_router_tests::{check_assertion, fixture, items, witness};

fn replay(root: &str) {
    let fixture = fixture();
    let mut selectors: Option<Selectors> = None;
    let mut table = Table::absent("", "");
    let mut last = Value::Null;
    let mut assertions = 0;
    for record in fixture["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["root"] == root)
    {
        let kind = record["kind"].as_str().unwrap();
        if kind == "assertion" {
            let actual = match record["data"]["helper"].as_str().unwrap() {
                "NoError" => Value::Null, // actual compile immediately above unwrapped
                "NotNil" => selectors
                    .as_ref()
                    .map(|s| json!({"rules":s.rules.len()}))
                    .unwrap_or(Value::Null),
                "Len" => json!(selectors.as_ref().unwrap().rules.len()),
                "True" | "False" => last.clone(),
                helper => panic!("unhandled selector assertion {helper}"),
            };
            check_assertion(record, actual);
            assertions += 1;
            continue;
        }
        let arguments = items(record, "arguments");
        match kind {
            "operation_New" => {
                let sink = &arguments[0]["value"];
                let rules = sink["column-selectors"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|rule| Rule {
                        matcher: serde_json::from_value(rule["matcher"].clone()).unwrap(),
                        columns: serde_json::from_value(rule["columns"].clone()).unwrap(),
                    })
                    .collect();
                selectors = Some(
                    Spec {
                        case_sensitive: sink["case-sensitive"].as_bool().unwrap_or(false),
                        rules,
                    }
                    .compile(None)
                    .unwrap(),
                );
                last = json!({"rules":selectors.as_ref().unwrap().rules.len()});
            }
            "operation_ColumnSelectors.Get" => {
                table = Table::absent(
                    arguments[1]["value"].as_str().unwrap(),
                    arguments[2]["value"].as_str().unwrap(),
                );
                last = json!({"default_all":selectors.as_ref().unwrap().get(&table).is_none()});
                assert_eq!(
                    last["default_all"],
                    items(record, "returns")[0]["value"]["default_all"]
                );
            }
            "operation_ColumnSelector.Select" => {
                let selected = selectors.as_ref().unwrap().get(&table);
                let column = arguments[1]["value"]["name"]["O"].as_str().unwrap();
                last = json!(selected.is_none_or(|filter| filter.matches(column)));
            }
            _ => panic!("unhandled selector operation {kind}"),
        }
        witness(record, kind, &last);
    }
    assert_eq!(
        assertions,
        if root == "TestNewColumnSelector" {
            5
        } else {
            16
        }
    );
}

#[test]
fn original_new_column_selector() {
    replay("TestNewColumnSelector");
}
#[test]
fn original_column_selector_get_selector() {
    replay("TestColumnSelectorGetSelector");
}
