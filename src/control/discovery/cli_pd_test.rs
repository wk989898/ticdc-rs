use std::time::Duration;
use tokio::net::TcpListener;

fn commands() -> Vec<Vec<String>> {
    [
        vec!["cli", "changefeed", "list"],
        vec!["cli", "capture", "list"],
        vec!["cli", "tso", "query"],
        vec!["cli", "unsafe", "show-metadata"],
        vec!["cli", "unsafe", "reset", "--no-confirm=true"],
    ]
    .into_iter()
    .map(|args| args.into_iter().map(str::to_owned).collect())
    .collect()
}

#[test]
fn native_pd_url_and_tls_policy_matches_go_oracle() {
    let rows: serde_json::Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/pd-endpoint-native.json")).unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 36);
    for row in rows {
        let result =
            super::validate_cli_pd(row["pd"].as_str().unwrap(), row["tls"].as_bool().unwrap());
        assert_eq!(
            result.is_ok(),
            row["accepted"].as_bool().unwrap(),
            "{}",
            row["name"]
        );
        if let Err(error) = result {
            let error = error.to_string();
            let detail = error
                .strip_prefix("[CDC:ErrInvalidServerOption]invalid server option: ")
                .unwrap();
            let native = row["error"].as_str().unwrap();
            if native.starts_with("parse PD endpoint:") {
                assert!(
                    detail.starts_with("parse PD endpoint:"),
                    "{}: {error}",
                    row["name"]
                );
            } else {
                assert_eq!(detail, native, "{}", row["name"]);
            }
        }
    }
}

#[tokio::test]
async fn native_cli_rejects_pd_before_connecting() {
    let certs = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/integration_tests/_certificates");
    for mode in [
        "bare",
        "https-without-credentials",
        "http-with-credentials",
        "https-ca-only",
    ] {
        for mut args in commands() {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let endpoint = match mode {
                "bare" => address.to_string(),
                "http-with-credentials" => format!("http://{address}"),
                _ => format!("https://{address}"),
            };
            args.extend(["--pd".into(), endpoint]);
            if matches!(mode, "http-with-credentials" | "https-ca-only") {
                args.extend(["--ca".into(), certs.join("ca.pem").display().to_string()]);
            }
            if mode == "http-with-credentials" {
                args.extend([
                    "--cert".into(),
                    certs.join("client.pem").display().to_string(),
                    "--key".into(),
                    certs.join("client-key.pem").display().to_string(),
                ]);
            }
            tokio::select! {
                result = crate::server::command(&args) => {
                    let error = result.unwrap_err().to_string();
                    assert!(error.starts_with("[CDC:ErrInvalidServerOption]"), "{mode}: {args:?}: {error}");
                }
                connection = listener.accept() => {
                    panic!("invalid CLI PD input reached TCP before validation: {mode}: {args:?}: {connection:?}");
                }
                _ = tokio::time::sleep(Duration::from_secs(2)) => {
                    panic!("CLI PD validation did not finish: {mode}: {args:?}");
                }
            }
        }
    }
}

#[tokio::test]
async fn cli_explicit_server_and_valid_pd_keep_network_paths() {
    for mut args in commands() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        args.extend(["--pd".into(), format!("http://{address}")]);
        tokio::select! {
            connection = listener.accept() => { connection.unwrap(); }
            result = crate::server::command(&args) => panic!("valid CLI PD URL was rejected before connecting: {args:?}: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(2)) => panic!("valid CLI PD URL never connected: {args:?}"),
        }
    }
    for resource in ["capture", "changefeed"] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let args = ["cli", resource, "list", "--server"]
            .into_iter()
            .map(str::to_owned)
            .chain([listener.local_addr().unwrap().to_string()])
            .collect::<Vec<_>>();
        tokio::select! {
            connection = listener.accept() => { connection.unwrap(); }
            result = crate::server::command(&args) => panic!("explicit CDC server was treated as a PD URL: {args:?}: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(2)) => panic!("explicit CDC server never connected"),
        }
    }
}
