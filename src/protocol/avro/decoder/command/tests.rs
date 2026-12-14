    use super::*;
    #[test]
    fn invalid_options_are_rejected_before_registry_access() {
        for args in [
            vec!["--unknown", "1"],
            vec!["--extension", "yes"],
            vec!["--watermark"],
            vec!["--max-message-bytes", "0"],
            vec!["--index", "-1"],
            vec!["--extension", "true", "--extension", "false"],
        ] {
            assert!(
                Options::parse(&args.into_iter().map(str::to_owned).collect::<Vec<_>>()).is_err()
            );
        }
    }
    #[tokio::test]
    async fn completed_lines_remain_available_after_invalid_third_record() {
        let decoder = Decoder::new(Config::default(), 0, None, String::new(), 4096).unwrap();
        let marker = |ts: u64| {
            let mut bytes = vec![2];
            bytes.extend(ts.to_be_bytes());
            serde_json::to_string(&json!({"value":STANDARD.encode(bytes)})).unwrap()
        };
        let input = format!("{}\n{}\n{{bad\n", marker(91), marker(u64::MAX));
        let mut output = Vec::new();
        let error = decode(&mut io::Cursor::new(input), &mut output, decoder, 4096)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("line 3"));
        let events = output
            .split(|b| *b == b'\n')
            .filter(|b| !b.is_empty())
            .map(|b| serde_json::from_slice::<Value>(b).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            events,
            vec![
                json!({"type":"resolved","ts":91}),
                json!({"type":"resolved","ts":u64::MAX})
            ]
        );
    }
