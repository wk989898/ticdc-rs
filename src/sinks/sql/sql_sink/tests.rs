    use super::*;

    #[test]
    fn native_socket_timeouts_keep_go_units_out_of_driver_options() {
        let uri = connection_uri("mysql://root@localhost/?read-timeout=300ms").unwrap();
        assert_eq!(
            crate::sql_timeout::Spec::parse(&uri).unwrap().read,
            300_000_000
        );
        assert!(!driver_uri(&uri).unwrap().contains("read-timeout"));
        assert_eq!(
            crate::sql_timeout::Spec::parse("mysql://root@localhost")
                .unwrap()
                .read,
            120_000_000_000
        );
        assert_eq!(
            crate::sql_timeout::Spec::parse("mysql://root@localhost/?read-timeout=0")
                .unwrap()
                .read,
            0
        );
        assert!(connection_uri("mysql://root@localhost/?read-timeout=broken").is_err());
        assert!(connection_uri("mysql://root@localhost/?read-timeout=-1s").is_ok());
    }

    #[test]
    fn base64_fallback_decoding_matches_go_padding_newlines_and_trailing_bits() {
        for (password, decoded) in [
            ("MTIzNDU2", "123456"),
            ("MTIz%0D%0ANDU2", "123456"),
            ("YWJ=", "ab"),
        ] {
            assert_eq!(
                decoded_password(&format!("mysql://user:{password}@localhost")),
                Some(decoded.into())
            );
        }
        for password in ["123456", "MTIzNDU2=", "not-base64!", ""] {
            assert!(decoded_password(&format!("mysql://user:{password}@localhost")).is_none());
        }
    }
    #[test]
    fn native_sql_connection_projection() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/sql-sink-native.json")).unwrap();
        let cases = fixture["outcomes"].as_array().unwrap();
        assert_eq!(cases.len(), 192);
        for case in cases {
            assert!(case.get("error").is_none(), "{case}");
            let raw = case["uri"].as_str().unwrap();
            assert_eq!(
                crate::native_create::mask(raw),
                case["masked"].as_str().unwrap(),
                "{raw}"
            );
            let uri = connection_uri(raw).unwrap();
            let parsed = reqwest::Url::parse(&uri).unwrap();
            let options: sqlx::mysql::MySqlConnectOptions =
                driver_uri(&uri).unwrap().parse().unwrap();
            assert_eq!(
                options.get_username(),
                case["user"].as_str().unwrap(),
                "{raw}"
            );
            assert_eq!(
                options.get_host().trim_matches(['[', ']']),
                case["host"].as_str().unwrap(),
                "{raw}"
            );
            assert_eq!(
                options.get_port().to_string(),
                case["port"].as_str().unwrap(),
                "{raw}"
            );
            let password = percent_encoding::percent_decode_str(parsed.password().unwrap_or(""))
                .decode_utf8()
                .unwrap();
            assert_eq!(password, case["password"].as_str().unwrap(), "{raw}");
            assert!(options.get_database().is_none(), "{raw}");
            assert!(case["database"].as_str().unwrap().is_empty());
            assert!(case["tls"].as_str().unwrap().is_empty());
        }
        assert!(connection_uri("mysql://root@host/?ssl-ca=/tmp/ca.pem").is_err());
    }
