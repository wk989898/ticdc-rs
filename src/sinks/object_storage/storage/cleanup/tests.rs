    use super::*;
    #[test]
    fn native_checkpoint_ttl_timezone_and_first_path_date_selection() {
        let samples: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/storage-cleanup-native.json"
        ))
        .unwrap();
        let mut count = 0;
        for v in samples.iter().filter(|v| v["kind"] == "cleanup") {
            count += 1;
            assert_eq!(v["valid"], true);
            let before = cutoff(
                v["checkpoint"].as_u64().unwrap(),
                v["days"].as_i64().unwrap_or(0),
                v["zone"].as_str().unwrap().parse().unwrap(),
            )
            .unwrap();
            let kept = v["files"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|path| v["separator"] != "day" || !expired(path.as_str().unwrap(), &before))
                .cloned()
                .collect::<Vec<_>>();
            assert_eq!(json!(kept), v["kept"], "{v}");
        }
        assert_eq!(count, 45);
    }
