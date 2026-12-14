use super::*;
use serde_json::Value;

fn observations(root: &str) -> Vec<Value> {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-router-registry-cases.json"
    ))
    .unwrap();
    assert_eq!(
        fixture["commit"],
        "07713a9579ca948514e5e208cb8aa81a2afc6790"
    );
    let rows: Vec<_> = fixture["observations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["root"] == root)
        .cloned()
        .collect();
    assert!(!rows.is_empty(), "missing original routing root {root}");
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(row["sequence"], index + 1);
    }
    rows
}

fn registry_state(registry: &Registry) -> Value {
    let mut state: Vec<_> = registry
        .source_to_target
        .iter()
        .map(|(source, target)| [&source.schema, &source.table, &target.schema, &target.table])
        .collect();
    state.sort();
    serde_json::to_value(state).unwrap()
}

fn native_code<T>(result: &Result<T>) -> Value {
    serde_json::to_value(result.as_ref().err().map(|error| error.native_code())).unwrap()
}

fn replay(root: &str) -> usize {
    let rows = observations(root);
    let mut registries = HashMap::<u64, Registry>::new();
    for row in &rows {
        match row["kind"].as_str().unwrap() {
            "substitute" => {
                assert_eq!(
                    substitute(
                        row["expression"].as_str().unwrap(),
                        row["schema"].as_str().unwrap(),
                        row["table"].as_str().unwrap(),
                        row["fallback"].as_str().unwrap(),
                    ),
                    row["result"].as_str().unwrap(),
                    "{row}"
                );
            }
            "compile" => {
                let rules: Vec<RuleSpec> = serde_json::from_value(row["rules"].clone()).unwrap();
                let result = Router::compile(&rules, row["case_sensitive"].as_bool().unwrap());
                assert_eq!(native_code(&result), row["code"], "{row}");
                if let Ok(router) = result {
                    assert_eq!(
                        router.0.len() as u64,
                        row["compiled_rules"].as_u64().unwrap()
                    );
                } else {
                    // The Go constructor returns an empty Router with its error.
                    // Rust returns no Router value on that path.
                    assert_eq!(row["compiled_rules"], 0);
                }
            }
            "route" => {
                let context = &row["router"];
                let rules: Vec<RuleSpec> =
                    serde_json::from_value(context["rules"].clone()).unwrap();
                let router = Router::compile(&rules, context["case_sensitive"].as_bool().unwrap())
                    .unwrap_or_else(|error| panic!("observed valid router failed: {error}"));
                let source: Name = serde_json::from_value(row["source"].clone()).unwrap();
                let result = router.route(&source.schema, &source.table);
                assert_eq!(native_code(&result), row["code"], "{row}");
                match result {
                    Ok(target) => {
                        assert_eq!(
                            serde_json::to_value(&target).unwrap(),
                            row["target"],
                            "{row}"
                        );
                        assert_eq!(
                            serde_json::to_value(&source).unwrap(),
                            row["binding_source"]
                        );
                        assert_eq!(source != target, row["routed"].as_bool().unwrap(), "{row}");
                    }
                    Err(error) => assert_eq!(error.to_string(), row["error"].as_str().unwrap()),
                }
            }
            "registry" => {
                let id = row["registry"].as_u64().unwrap();
                // Registry is an owned, non-null Rust value; both Go indexes
                // must still begin empty and every observed transition follows.
                assert_eq!(row["non_nil"], true);
                let registry = Registry::default();
                assert_eq!(
                    registry.source_to_target.len() as u64,
                    row["source_count"].as_u64().unwrap()
                );
                assert_eq!(
                    registry.target_to_source.len() as u64,
                    row["target_count"].as_u64().unwrap()
                );
                assert!(registries.insert(id, registry).is_none());
            }
            "transition" => {
                let registry = registries
                    .get_mut(&row["registry"].as_u64().unwrap())
                    .expect("transition preceded its observed constructor");
                assert_eq!(registry_state(registry), row["before"], "{row}");
                let removes: Vec<Name> = serde_json::from_value(row["removes"].clone()).unwrap();
                let adds: Vec<(Name, Name)> = row["adds"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|binding| {
                        (
                            serde_json::from_value(binding["source"].clone()).unwrap(),
                            serde_json::from_value(binding["target"].clone()).unwrap(),
                        )
                    })
                    .collect();
                let result = registry.transition(&removes, &adds, row["mutate"].as_bool().unwrap());
                assert_eq!(native_code(&result), row["code"], "{row}");
                if let Err(error) = result {
                    assert_eq!(error.to_string(), row["error"].as_str().unwrap());
                }
                assert_eq!(registry_state(registry), row["after"], "{row}");
                assert_eq!(
                    registry.source_to_target.len() as u64,
                    row["source_count"].as_u64().unwrap()
                );
                assert_eq!(
                    registry.target_to_source.len() as u64,
                    row["target_count"].as_u64().unwrap()
                );
            }
            kind => panic!("unreviewed operation {kind} in selected original root {root}"),
        }
    }
    rows.len()
}

#[test]
fn original_router_substitute_expression_preserves_all_fallbacks_and_placeholders() {
    assert_eq!(replay("TestSubstituteExpression"), 4);
}

#[test]
fn original_router_constructor_preserves_empty_dispatch_rules_errors_and_rule_count() {
    assert_eq!(replay("TestNewRouter"), 10);
}

#[test]
fn original_router_route_preserves_table_schema_and_ambiguous_schema_results() {
    assert_eq!(replay("TestRouterRoute"), 16);
}

#[test]
fn original_router_first_matching_rule_wins() {
    assert_eq!(replay("TestRouterFirstMatchWins"), 2);
}

#[test]
fn original_router_case_sensitivity_preserves_placeholder_source_case() {
    assert_eq!(replay("TestRouterCaseSensitivity"), 5);
}

#[test]
fn original_target_registry_preserves_atomic_removal_conflicts_and_dry_runs() {
    assert_eq!(replay("TestTargetTableRegistry"), 15);
}
