use super::*;

#[test]
fn pinned_go_splittable_uses_all_nine_original_table_definitions() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/original-event-metadata-cases.json"
    ))
    .unwrap();
    let cases = fixture["split_cases"].as_array().unwrap();
    assert_eq!(cases.len(), 9);
    let assertions = fixture["cases"]["TestIsSplitable"]["assertions"]
        .as_array()
        .unwrap();
    assert_eq!(assertions.len(), 9);
    for (case, assertion) in cases.iter().zip(assertions) {
        assert_eq!(case["expected"], case["actual"]);
        assert_eq!(case["expected"], assertion["expected"]);
        assert_eq!(assertion["expected"], assertion["actual"]);
        assert!(assertion["case_name"]
            .as_str()
            .unwrap()
            .ends_with(case["name"].as_str().unwrap()));
        // Force mode admits the original no-key tables for observation; None
        // selects the production strict PK/no-UK predicate without bypassing it.
        let table = Table::from_value_mode(
            &case["table_info"],
            case["schema"].as_str().unwrap(),
            case["table_info"]["name"]["O"].as_str().unwrap(),
            true,
        )
        .unwrap();
        assert_eq!(
            splittable(&table, None).unwrap(),
            case["expected"],
            "{}",
            case["name"]
        );
    }
}
