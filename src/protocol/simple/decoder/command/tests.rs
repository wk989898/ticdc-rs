    use super::*;
    #[test]
    fn reject_invalid_options_before_opening_sources() {
        for args in [
            vec!["--encoding-format", "xml"],
            vec!["--compression", "gzip"],
            vec!["--checksum", "yes"],
            vec!["--claim-raw-value", "true"],
            vec!["--upstream"],
            vec!["--max-message-bytes", "0"],
            vec!["--compression", "none", "--compression", "lz4"],
        ] {
            assert!(
                Options::parse(&args.into_iter().map(str::to_owned).collect::<Vec<_>>()).is_err()
            );
        }
    }
    #[tokio::test]
    async fn preserve_completed_prefix_and_release_rows_after_ddl() {
        let messages = [
            json!({"type":"INSERT","database":"test","table":"t","tableID":1,"commitTs":90,"schemaVersion":100,"data":{"id":"1"}}),
            json!({"type":"CREATE","tableSchema":{"schema":"test","table":"t","tableID":1,"version":100,"columns":[{"name":"id","dataType":{"mysqlType":"bigint"}}]}}),
            json!({"type":"WATERMARK","commitTs":101}),
        ];
        let mut input = Vec::new();
        for message in messages {
            serde_json::to_writer(
                &mut input,
                &json!({"value":STANDARD.encode(serde_json::to_vec(&message).unwrap())}),
            )
            .unwrap();
            input.push(b'\n');
        }
        input.extend_from_slice(b"{bad json}\n");
        let mut output = Vec::new();
        let error = decode(
            &mut &input[..],
            &mut output,
            Decoder::new(Config::default(), 2048).unwrap(),
            2048,
        )
        .await
        .unwrap_err();
        assert!(format!("{error:#}").contains("Simple JSONL line 4"));
        let events = output
            .split(|b| *b == b'\n')
            .filter(|v| !v.is_empty())
            .map(|v| serde_json::from_slice::<Value>(v).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0]["type"], "ddl");
        assert_eq!(events[1]["type"], "row");
        assert_eq!(events[1]["commit_ts"], 90);
        assert_eq!(events[2], json!({"type":"resolved","ts":101}));
    }
