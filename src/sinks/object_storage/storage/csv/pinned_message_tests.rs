//! Literal assertion ports from v8.5.8 csv_message_test.go. These call the
//! production string/typed-row encoder; there is no second CSV implementation.
use super::*;
use serde_json::json;

#[test]
fn original_format_with_quotes_preserves_all_three_literals() {
    let config = Config::default();
    for (input, expected) in [
        ("a,b,c", "\"a,b,c\""),
        ("\"a,b,c", "\"\"\"a,b,c\""),
        ("", "\"\""),
    ] {
        assert_eq!(config.string(input), expected);
    }
}

#[test]
fn original_format_with_escape_preserves_all_six_literals() {
    for (delimiter, input, expected) in [
        (",", "abcdef", "abcdef"),
        (",", "abc\r\ndef", r"abc\r\ndef"),
        (",", r"abc\def", r"abc\\def"),
        (",", "abc,def", r"abc\,def"),
        ("***", "abc***def", r"abc\*\*\*def"),
        ("?", r"abc\def?ghi\r\n", r"abc\\def\?ghi\\r\\n"),
    ] {
        let config = Config {
            quote: String::new(),
            delimiter: delimiter.into(),
            ..Default::default()
        };
        assert_eq!(config.string(input), expected);
    }
}

// The Go message test starts after TiDB row conversion and assigns untyped
// scalar columns directly. Supply equivalent public-column type metadata to
// the Rust typed encoder. Forced keyless setup bypasses unrelated catalog
// admission, just as constructing csvMessage does in the original test.
fn table(name: &str, values: &[Value]) -> Table {
    let columns = values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let tp = if value.is_i64() || value.is_u64() {
                8
            } else if value.is_f64() {
                5
            } else {
                253
            };
            json!({"id":index + 1,"name":{"O":format!("c{index}")},"state":5,
                "type":{"Tp":tp,"Flag":0}})
        })
        .collect::<Vec<_>>();
    Table::from_value(
        &json!({"id":20,"force_replicate":true,"cols":columns}),
        "test",
        name,
    )
    .unwrap()
}

#[test]
fn original_csv_message_encode_preserves_all_nine_byte_sequences() {
    struct Case {
        table: &'static str,
        operation: &'static str,
        delimiter: &'static str,
        quote: &'static str,
        terminator: &'static str,
        commit_ts: bool,
        old_value: bool,
        values: Vec<Value>,
        expected: &'static [u8],
    }
    let cases = [
        Case {
            table: "table1", operation: "I", delimiter: ",", quote: "\"",
            terminator: "\n", commit_ts: true, old_value: false,
            values: vec![json!(123),json!("hello,world")],
            expected: b"\"I\",\"table1\",\"test\",435661838416609281,123,\"hello,world\"\n",
        },
        Case {
            table: "table2", operation: "U", delimiter: "!", quote: "",
            terminator: "\n", commit_ts: true, old_value: false,
            values: vec![json!("a!b!c"),json!("def")],
            expected: b"U!table2!test!435661838416609281!a\\!b\\!c!def\n",
        },
        Case {
            table: "table2", operation: "I", delimiter: "!", quote: "",
            terminator: "\n", commit_ts: true, old_value: true,
            values: vec![json!("a!b!c"),json!("def")],
            expected: b"I!table2!test!435661838416609281!false!a\\!b\\!c!def\n",
        },
        Case {
            table: "table3", operation: "U", delimiter: ",", quote: "\"",
            terminator: "\n", commit_ts: true, old_value: false,
            values: vec![json!("a,b,c"),json!("def"),json!("2022-08-31 17:07:00")],
            expected: b"\"U\",\"table3\",\"test\",435661838416609281,\"a,b,c\",\"def\",\"2022-08-31 17:07:00\"\n",
        },
        Case {
            table: "table4", operation: "D", delimiter: "[*]", quote: "",
            terminator: "\r\n", commit_ts: false, old_value: false,
            values: vec![json!("a[*]b[*]c"),json!("def")],
            expected: b"D[*]table4[*]test[*]a\\[\\*\\]b\\[\\*\\]c[*]def\r\n",
        },
        Case {
            table: "table5", operation: "I", delimiter: "[*]", quote: "'",
            terminator: "\n", commit_ts: false, old_value: false,
            values: vec![json!("a[*]b[*]c"),json!("def"),Value::Null,json!(12345.678)],
            expected: b"'I'[*]'table5'[*]'test'[*]'a[*]b[*]c'[*]'def'[*]\\N[*]12345.678\n",
        },
        Case {
            table: "table6", operation: "U", delimiter: ",", quote: "",
            terminator: "\n", commit_ts: true, old_value: false,
            values: vec![json!(r"a\b\c"),json!("def\n")],
            expected: b"U,table6,test,435661838416609281,a\\\\b\\\\c,def\\n\n",
        },
        Case {
            table: "table7", operation: "I", delimiter: ",", quote: "'",
            terminator: "\n", commit_ts: false, old_value: false,
            values: vec![json!("\\"),json!("\\\r"),json!("\\\\")],
            expected: b"'I','table7','test','\\','\\\r','\\\\'\n",
        },
        Case {
            table: "table8", operation: "D", delimiter: "\t", quote: "\"",
            terminator: "\n", commit_ts: true, old_value: false,
            values: vec![json!("a\tb"),json!(123.456),json!("你好，世界")],
            expected: "\"D\"\t\"table8\"\t\"test\"\t435661838416609281\t\"a\tb\"\t123.456\t\"你好，世界\"\n".as_bytes(),
        },
    ];
    for case in cases {
        let config = Config {
            delimiter: case.delimiter.into(),
            quote: case.quote.into(),
            include_commit_ts: case.commit_ts,
            output_old_value: case.old_value,
            ..Default::default()
        };
        config.validate().unwrap();
        let table = table(case.table, &case.values);
        // Go assigns operationUpdate directly without preColumns in the three
        // U cases. Rust selects U from two row images; old-value output is off
        // in every such original case, so the synthetic before image is unused.
        let (after, before) = match case.operation {
            "I" => (Some(case.values.as_slice()), None),
            "U" => {
                assert!(!case.old_value);
                (Some(case.values.as_slice()), Some(case.values.as_slice()))
            }
            "D" => (None, Some(case.values.as_slice())),
            other => panic!("unexpected original operation {other}"),
        };
        assert_eq!(
            config
                .row(&table, 435661838416609281, after, before, case.terminator)
                .unwrap(),
            case.expected,
            "{} {}",
            case.table,
            case.operation,
        );
    }
}

#[test]
fn original_csv_row_conversion_uses_both_target_names() {
    let mut table = Table::from_value(
        &json!({"id":20,"force_replicate":true,"cols":[{
            "id":1,"name":{"O":"id"},"state":5,"type":{"Tp":3,"Flag":0}}]}),
        "source_db",
        "source_table",
    )
    .unwrap();
    table
        .set_target(crate::table_route::Name::new("target_db", "target_table"))
        .unwrap();
    let encoded = Config::default().row(&table, 0, Some(&[json!(1)]), None, "\n");
    assert!(encoded.is_ok());
    assert_eq!(table.target_db(), "target_db");
    assert_eq!(table.target_name(), "target_table");
    assert!(String::from_utf8(encoded.unwrap())
        .unwrap()
        .contains("\"target_table\",\"target_db\""));
    assert_eq!(
        (&table.db[..], &table.name[..], table.id),
        ("source_db", "source_table", 20)
    );
}
