    use super::*;
    use serde_json::{json, Value};
    fn bytes(s: &str) -> Vec<u8> {
        s.as_bytes()
            .chunks_exact(2)
            .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
            .collect()
    }
    #[test]
    fn native_go_vectors_keep_float32_bits_and_exact_fixed_point_text() {
        let samples: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/vector-native.json")).unwrap();
        assert_eq!(samples.len(), 132);
        for sample in samples {
            let raw = bytes(sample["binary"].as_str().unwrap());
            let expected = sample["text"].as_str().unwrap();
            assert_eq!(decode(&raw, None).unwrap(), expected);
            assert_eq!(text(expected, None).unwrap(), expected);
            assert_eq!(encode(expected).unwrap(), raw);
        }
    }
    #[test]
    fn malformed_and_wrong_dimension_vectors_are_rejected_without_truncation() {
        let raw = encode("[1,-0,0.1]").unwrap();
        for end in 0..raw.len() {
            assert!(decode(&raw[..end], None).is_err());
        }
        let mut extra = raw.clone();
        extra.push(0);
        assert!(decode(&extra, None).is_err());
        assert!(decode(&raw, Some(2)).is_err());
        assert!(sql("[1,2]", Some(3)).is_err());
        for bad in [
            "null", "{}", "[null]", "[true]", "[\"1\"]", "[1e100]", "[NaN]", "[1] x",
        ] {
            assert!(text(bad, None).is_err(), "{bad}");
        }
        for bits in [
            f32::NAN.to_bits(),
            f32::INFINITY.to_bits(),
            f32::NEG_INFINITY.to_bits(),
        ] {
            let mut raw = 1u32.to_le_bytes().to_vec();
            raw.extend(bits.to_le_bytes());
            assert!(decode(&raw, None).is_err());
        }
        assert!(dimension(-2).is_err());
        assert!(dimension(16384).is_err());
        assert_eq!(dimension(-1).unwrap(), None);
        assert_eq!(decode(&[0, 0, 0, 0], Some(0)).unwrap(), "[]");
    }
    #[test]
    fn fallback_rewrites_only_vector_column_definitions_and_keeps_other_sql_bytes() {
        let query="CREATE TABLE `库`.`表` (`id` INT PRIMARY KEY, `向量` VECTOR(3) NOT NULL COMMENT 'vector', note VARCHAR(20) DEFAULT 'quote''s\\tail') PARTITION BY HASH(id) PARTITIONS 2";
        assert_eq!(
            rewrite(query).unwrap(),
            query.replace("VECTOR(3) NOT NULL COMMENT 'vector'", "LONGTEXT ")
        );
        assert_eq!(rewrite("ALTER TABLE t ADD COLUMN v VECTOR(3) COMMENT 'a' AFTER id, MODIFY COLUMN w VECTOR(2) NOT NULL FIRST").unwrap(),"ALTER TABLE t ADD COLUMN v LONGTEXT AFTER id, MODIFY COLUMN w LONGTEXT FIRST");
        assert_eq!(
            rewrite("ALTER TABLE t CHANGE COLUMN v new_v VECTOR(5) COMMENT 'x'").unwrap(),
            "ALTER TABLE t CHANGE COLUMN v new_v LONGTEXT "
        );
        for query in [
            "CREATE TABLE vector_names (v VARCHAR(10) DEFAULT 'VECTOR(3)')",
            "CREATE VIEW vector_view AS SELECT 'vector' AS v",
        ] {
            assert_eq!(rewrite(query).unwrap(), query);
        }
    }
    #[test]
    fn vector_fallback_is_explicit_and_uses_the_native_tidb_version_threshold() {
        for v in ["1", "t", "T", "true", "TRUE", "True"] {
            assert!(requested(&format!("mysql://localhost/?has-vector-type={v}")).unwrap());
        }
        for v in ["", "0", "false", "FALSE", "False", "f", "F"] {
            assert!(!requested(&format!("mysql://localhost/?has-vector-type={v}")).unwrap());
        }
        assert!(requested("mysql://localhost/?has-vector-type=yes").is_err());
        for v in [
            "5.7.25-TiDB-v8.4.0",
            "5.7.25-TiDB-v8.5.8",
            "8.0.11-TiDB-v9.0.0-alpha",
        ] {
            assert!(supports(v), "{v}");
        }
        for v in [
            "8.2.0",
            "5.7.25-TiDB-v8.3.1",
            "5.7.25-TiDB-v8.4.0-alpha",
            "5.7.25-TiDB-unknown",
        ] {
            assert!(!supports(v), "{v}");
        }
    }
    #[test]
    fn both_tikv_row_formats_preserve_vector_strings_despite_the_binary_flag() {
        let schema = json!({"id":42,"name":{"O":"vectors"},"pk_is_handle":true,"cols":[
            {"id":1,"name":{"O":"id","L":"id"},"state":5,"type":{"Tp":3,"Flag":3,"Flen":11,"Charset":"binary","Collate":"binary"}},
            {"id":2,"name":{"O":"embedding","L":"embedding"},"state":5,"type":{"Tp":225,"Flag":128,"Flen":3,"Charset":"binary","Collate":"binary"}}
        ]});
        let table = crate::codec::Table::from_value(&schema, "test", "vectors").unwrap();
        let vector = encode("[0.1,-0,1.5]").unwrap();
        let mut v2 = vec![128, 0, 1, 0, 0, 0, 2];
        v2.extend((vector.len() as u16).to_le_bytes());
        v2.extend(&vector);
        let mut v1 = vec![8, 4, 20];
        v1.extend(&vector);
        for raw in [v1, v2] {
            let values = table.decode(&raw, vec![Some("7".into())]).unwrap();
            assert_eq!(values[1], "'[0.1,-0,1.5]'");
            let column = &table.columns[1];
            assert_eq!(
                column.wire_literal(&values[1]).unwrap(),
                json!("[0.1,-0,1.5]")
            );
            assert_eq!(column.checksum_value(&values[1], &vector).unwrap(), vector);
            assert_eq!(column.canal_type(true).unwrap(), "vector(3)");
        }
        assert!(table
            .create_sql(0)
            .unwrap()
            .contains("`embedding` vector(3)"));
    }
