//! Resolve role credentials independently of the S3 service endpoint.
use aws_config::{sts::AssumeRoleProvider, BehaviorVersion, SdkConfig};
use aws_sdk_glue::config::{timeout::TimeoutConfig, ProvideCredentials, Region};
use object_store::{aws::AwsCredential, CredentialProvider};
use std::{fmt, sync::Arc, time::Duration};

/// Both callers validate URI credential pairs before reaching this function.
/// The reference S3-specific credential option takes precedence over RoleARN.
pub(crate) async fn credentials(
    role_arn: &str,
    external_id: &str,
    uri_key_pair: bool,
    region: &str,
) -> Option<Arc<dyn CredentialProvider<Credential = AwsCredential>>> {
    if role_arn.is_empty() || uri_key_pair {
        return None;
    }
    let sdk = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new(region.to_owned()))
        .timeout_config(
            TimeoutConfig::builder()
                .connect_timeout(Duration::from_secs(3))
                .operation_attempt_timeout(Duration::from_secs(5))
                .operation_timeout(Duration::from_secs(15))
                .build(),
        )
        .load()
        .await;
    Some(Arc::new(
        RoleCredentials::with_sdk(role_arn, external_id, &sdk).await,
    ))
}

struct RoleCredentials {
    provider: AssumeRoleProvider,
}

impl RoleCredentials {
    async fn with_sdk(role_arn: &str, external_id: &str, sdk: &SdkConfig) -> Self {
        let mut builder = AssumeRoleProvider::builder(role_arn).configure(sdk);
        if !external_id.is_empty() {
            builder = builder.external_id(external_id);
        }
        Self {
            provider: builder.build().await,
        }
    }
}

impl fmt::Debug for RoleCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("S3RoleCredentials")
    }
}

#[async_trait::async_trait]
impl CredentialProvider for RoleCredentials {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        // Resolve on each signing request, as the reference provider does.
        // No static snapshot or stale credential fallback survives a denial.
        let credential = self.provider.provide_credentials().await.map_err(|error| {
            object_store::Error::Generic {
                store: "S3",
                source: Box::new(error),
            }
        })?;
        Ok(Arc::new(AwsCredential {
            key_id: credential.access_key_id().into(),
            secret_key: credential.secret_access_key().into(),
            token: credential.session_token().map(str::to_owned),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_glue::config::Credentials;
    use axum::{
        body::{to_bytes, Body},
        extract::State,
        http::{Request, StatusCode},
        response::{IntoResponse, Response},
        routing::any,
        Router,
    };
    use object_store::{path::Path as ObjectPath, ObjectStore};
    use serde_json::Value;
    use std::{ffi::OsString, path::PathBuf, sync::Mutex};
    use tokio::sync::oneshot;

    const ROLE_ARN: &str = "arn:aws:iam::123456789012:role/rust-reference-fixture";
    const ENV_KEY: &str = "ENVBASEACCESSKEY12345";
    const URI_KEY: &str = "URIBASEACCESSKEY12345";
    const ROLE_KEY: &str = "ASIAABCDEFGHIJKLMNOP";
    const ROLE_SECRET: &str = "mock-assumed-secret-key-with-no-real-access";

    // The SDK reads process-wide environment variables while constructing clients.
    // Each role test gets a separate process so concurrent tests keep their own
    // credentials and proxy settings.
    fn in_role_test_process(test: &str) -> bool {
        const CHILD: &str = "TICDC_RS_S3_ROLE_TEST_CHILD";
        if std::env::var(CHILD).as_deref() == Ok(test) {
            println!("{CHILD}={test}");
            return true;
        }

        let module = module_path!().split_once("::").unwrap().1;
        let name = format!("{module}::{test}");
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([name.as_str(), "--exact", "--test-threads=1", "--nocapture"])
            .env(CHILD, test)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains(&format!("{CHILD}={test}")),
            "{name} child failed: {stdout}{}",
            String::from_utf8_lossy(&output.stderr),
        );
        false
    }

    struct AwsEnvironment {
        previous: Vec<(OsString, OsString)>,
        directory: PathBuf,
    }

    impl AwsEnvironment {
        fn new(sts: &str) -> Self {
            let previous: Vec<_> = std::env::vars_os()
                .filter(|(key, _)| {
                    key.to_str().is_some_and(|key| {
                        key.starts_with("AWS_") || matches!(key, "NO_PROXY" | "no_proxy")
                    })
                })
                .collect();
            for (key, _) in &previous {
                std::env::remove_var(key);
            }
            let directory =
                std::env::temp_dir().join(format!("s3-role-env-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir(&directory).unwrap();
            let empty = directory.join("empty-config");
            std::fs::write(&empty, []).unwrap();
            for (key, value) in [
                ("AWS_ACCESS_KEY_ID", ENV_KEY),
                (
                    "AWS_SECRET_ACCESS_KEY",
                    "mock-env-secret-key-with-no-real-access",
                ),
                ("AWS_SESSION_TOKEN", "mock-env-token"),
                ("AWS_REGION", "us-east-1"),
                ("AWS_DEFAULT_REGION", "us-east-1"),
                ("AWS_EC2_METADATA_DISABLED", "true"),
                ("AWS_ENDPOINT_URL_STS", sts),
                ("AWS_ENDPOINT_URL", sts),
                ("AWS_MAX_ATTEMPTS", "1"),
            ] {
                std::env::set_var(key, value);
            }
            std::env::set_var("AWS_CONFIG_FILE", &empty);
            std::env::set_var("AWS_SHARED_CREDENTIALS_FILE", &empty);
            std::env::set_var("NO_PROXY", "127.0.0.1,localhost,::1");
            std::env::set_var("no_proxy", "127.0.0.1,localhost,::1");
            Self {
                previous,
                directory,
            }
        }
    }

    impl Drop for AwsEnvironment {
        fn drop(&mut self) {
            for (key, _) in std::env::vars_os().filter(|(key, _)| {
                key.to_str().is_some_and(|key| {
                    key.starts_with("AWS_") || matches!(key, "NO_PROXY" | "no_proxy")
                })
            }) {
                std::env::remove_var(key);
            }
            for (key, value) in &self.previous {
                std::env::set_var(key, value);
            }
            std::fs::remove_dir_all(&self.directory).unwrap();
        }
    }

    #[derive(Clone, Debug)]
    struct Observed {
        method: String,
        path: String,
        credential: String,
        token: String,
        authorization: String,
        body: Vec<u8>,
    }

    async fn observed(request: Request<Body>) -> Observed {
        let (parts, body) = request.into_parts();
        let authorization = parts
            .headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        let credential = authorization
            .split("Credential=")
            .nth(1)
            .and_then(|value| value.split('/').next())
            .unwrap_or_default()
            .to_owned();
        Observed {
            method: parts.method.to_string(),
            path: parts.uri.path().into(),
            credential,
            token: parts
                .headers
                .get("x-amz-security-token")
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .into(),
            authorization,
            body: to_bytes(body, 64 * 1024).await.unwrap().to_vec(),
        }
    }

    #[derive(Default)]
    struct StsState {
        requests: Vec<Observed>,
        deny: bool,
        rotate: bool,
    }

    async fn sts(State(state): State<Arc<Mutex<StsState>>>, request: Request<Body>) -> Response {
        let row = observed(request).await;
        let mut state = state.lock().unwrap();
        state.requests.push(row);
        if state.deny {
            return (StatusCode::FORBIDDEN, [("content-type", "text/xml")],
            "<ErrorResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\"><Error><Type>Sender</Type><Code>AccessDenied</Code><Message>mock role denied</Message></Error><RequestId>mock-denied</RequestId></ErrorResponse>").into_response();
        }
        let key = if state.rotate {
            format!("ASIA{:016}", state.requests.len())
        } else {
            ROLE_KEY.into()
        };
        let token = if state.rotate {
            format!("mock-assumed-token-{}", state.requests.len())
        } else {
            "mock-assumed-token".into()
        };
        let expires = chrono::DateTime::<chrono::Utc>::from(
            std::time::SystemTime::now() + Duration::from_secs(3600),
        )
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        (StatusCode::OK, [("content-type", "text/xml")], format!(
        "<AssumeRoleResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\"><AssumeRoleResult><Credentials><AccessKeyId>{key}</AccessKeyId><SecretAccessKey>{ROLE_SECRET}</SecretAccessKey><SessionToken>{token}</SessionToken><Expiration>{expires}</Expiration></Credentials><AssumedRoleUser><Arn>{ROLE_ARN}</Arn><AssumedRoleId>mock:fixture</AssumedRoleId></AssumedRoleUser></AssumeRoleResult><ResponseMetadata><RequestId>mock-success</RequestId></ResponseMetadata></AssumeRoleResponse>"
    )).into_response()
    }

    async fn s3(
        State(state): State<Arc<Mutex<Vec<Observed>>>>,
        request: Request<Body>,
    ) -> Response {
        let row = observed(request).await;
        let valid = matches!(row.method.as_str(), "HEAD" | "PUT");
        state.lock().unwrap().push(row);
        (
            if valid {
                StatusCode::OK
            } else {
                StatusCode::BAD_REQUEST
            },
            [
                ("x-amz-bucket-region", "us-east-1"),
                ("etag", "\"mock-etag\""),
            ],
            "",
        )
            .into_response()
    }

    struct Server {
        endpoint: String,
        stop: oneshot::Sender<()>,
        task: tokio::task::JoinHandle<std::io::Result<()>>,
    }

    impl Server {
        async fn start(router: Router) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let (stop, stopped) = oneshot::channel();
            let task = tokio::spawn(async move {
                axum::serve(listener, router)
                    .with_graceful_shutdown(async {
                        let _ = stopped.await;
                    })
                    .await
            });
            Self {
                endpoint,
                stop,
                task,
            }
        }
        async fn close(self) {
            let _ = self.stop.send(());
            tokio::time::timeout(Duration::from_secs(5), self.task)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
    }

    fn cases() -> Vec<Value> {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/pinned-s3-role-credentials.json"
        ))
        .unwrap();
        assert_eq!(fixture["completed"], true);
        let rows = fixture["observations"].as_array().unwrap().clone();
        assert_eq!(rows.len(), 7);
        rows
    }

    fn uri(case: &Value, endpoint: &str) -> String {
        let mut uri = reqwest::Url::parse("s3://bucket/prefix").unwrap();
        {
            let mut query = uri.query_pairs_mut();
            query
                .append_pair("endpoint", endpoint)
                .append_pair("region", "us-east-1");
            if case["role"] == true {
                query.append_pair("role-arn", ROLE_ARN);
            }
            if let Some(external) = case["external_id"]
                .as_str()
                .filter(|value| !value.is_empty())
            {
                query.append_pair("external-id", external);
            }
            if case["uri_keys"] == true {
                query.append_pair("access-key", URI_KEY).append_pair(
                    "secret-access-key",
                    "mock-uri-secret-key-with-no-real-access",
                );
            }
            if let Some(token) = case["uri_token"].as_str().filter(|value| !value.is_empty()) {
                query.append_pair("session-token", token);
            }
        }
        uri.to_string()
    }

    fn check_requests(row: &Value, sts: &StsState, s3: &[Observed], expected_success_count: usize) {
        let case = &row["case"];
        if case["role"] == true && case["uri_keys"] == false {
            assert!(!sts.requests.is_empty(), "role never reached STS: {case}");
        } else {
            assert!(sts.requests.is_empty(), "unused role was resolved: {case}");
        }
        for request in &sts.requests {
            assert_eq!(request.method, "POST");
            assert_eq!(request.credential, ENV_KEY);
            assert_eq!(request.token, "mock-env-token");
            assert!(request
                .authorization
                .contains("/us-east-1/sts/aws4_request"));
            let form = reqwest::Url::parse(&format!(
                "http://localhost/?{}",
                String::from_utf8_lossy(&request.body)
            ))
            .unwrap();
            let form: std::collections::HashMap<_, _> = form.query_pairs().collect();
            assert_eq!(
                form.get("Action").map(|value| value.as_ref()),
                Some("AssumeRole")
            );
            assert_eq!(
                form.get("RoleArn").map(|value| value.as_ref()),
                Some(ROLE_ARN)
            );
            assert_eq!(
                form.get("ExternalId")
                    .map(|value| value.as_ref())
                    .unwrap_or_default(),
                case["external_id"].as_str().unwrap()
            );
            assert!(!form.get("RoleSessionName").unwrap().is_empty());
        }
        if !row["error"].as_str().unwrap().is_empty() {
            assert!(s3.is_empty(), "denied role reached S3");
        } else {
            assert_eq!(s3.len(), expected_success_count, "{case}: {s3:?}");
            for request in s3 {
                assert_eq!(request.credential, row["expected_s3_credential"]);
                assert_eq!(request.token, row["expected_s3_token"]);
                assert!(request.authorization.contains("/us-east-1/s3/aws4_request"));
                assert!(request.path.starts_with("/bucket"));
            }
        }
    }

    #[tokio::test]
    async fn native_s3_roles_preserve_pinned_uri_and_environment_credential_precedence() {
        if !in_role_test_process(
            "native_s3_roles_preserve_pinned_uri_and_environment_credential_precedence",
        ) {
            return;
        }
        for row in cases() {
            let sts_state = Arc::new(Mutex::new(StsState {
                deny: row["case"]["deny"].as_bool().unwrap(),
                ..Default::default()
            }));
            let s3_state = Arc::new(Mutex::new(Vec::new()));
            let sts_server = Server::start(
                Router::new()
                    .fallback(any(sts))
                    .with_state(sts_state.clone()),
            )
            .await;
            let s3_server =
                Server::start(Router::new().fallback(any(s3)).with_state(s3_state.clone())).await;
            let environment = AwsEnvironment::new(&sts_server.endpoint);
            let raw = uri(&row["case"], &s3_server.endpoint);
            let result: anyhow::Result<()> = tokio::time::timeout(Duration::from_secs(6), async {
                let (builder, _) = crate::s3_native::builder(&raw).await?;
                let store = builder.build()?;
                store
                    .put(&ObjectPath::from("prefix/first"), b"first".to_vec().into())
                    .await?;
                store
                    .put(
                        &ObjectPath::from("prefix/second"),
                        b"second".to_vec().into(),
                    )
                    .await?;
                Ok(())
            })
            .await
            .expect("local SDK and S3 calls timed out");
            assert_eq!(
                result.is_err(),
                !row["error"].as_str().unwrap().is_empty(),
                "{}: {result:?}",
                row["case"]
            );
            check_requests(
                &row,
                &sts_state.lock().unwrap(),
                &s3_state.lock().unwrap(),
                3,
            );
            if result.is_ok() {
                let requests = s3_state.lock().unwrap();
                assert_eq!(requests[1].body, b"first");
                assert_eq!(requests[2].body, b"second");
            }
            drop(environment);
            s3_server.close().await;
            sts_server.close().await;
        }
    }

    #[tokio::test]
    async fn preflight_s3_roles_preserve_pinned_uri_and_environment_credential_precedence() {
        if !in_role_test_process(
            "preflight_s3_roles_preserve_pinned_uri_and_environment_credential_precedence",
        ) {
            return;
        }
        for row in cases() {
            let sts_state = Arc::new(Mutex::new(StsState {
                deny: row["case"]["deny"].as_bool().unwrap(),
                ..Default::default()
            }));
            let s3_state = Arc::new(Mutex::new(Vec::new()));
            let sts_server = Server::start(
                Router::new()
                    .fallback(any(sts))
                    .with_state(sts_state.clone()),
            )
            .await;
            let s3_server =
                Server::start(Router::new().fallback(any(s3)).with_state(s3_state.clone())).await;
            let environment = AwsEnvironment::new(&sts_server.endpoint);
            let raw = uri(&row["case"], &s3_server.endpoint);
            let result = crate::preflight_storage::check(crate::replica_validation::StorageCheck {
                uri: crate::compat::uri::Uri::parse(&raw).unwrap(),
                raw_uri: raw,
            })
            .await;
            assert_eq!(
                result.is_err(),
                !row["error"].as_str().unwrap().is_empty(),
                "{}: {result:?}",
                row["case"]
            );
            if let Err(error) = result {
                assert_eq!(error.code, Some("CDC:ErrStorageInitialize"));
            }
            check_requests(
                &row,
                &sts_state.lock().unwrap(),
                &s3_state.lock().unwrap(),
                2,
            );
            drop(environment);
            s3_server.close().await;
            sts_server.close().await;
        }
    }

    async fn configured_provider(endpoint: &str) -> RoleCredentials {
        let config = aws_config::defaults(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new(
                ENV_KEY,
                "mock-env-secret-key-with-no-real-access",
                Some("mock-env-token".into()),
                None,
                "mock-base",
            ))
            .endpoint_url(endpoint)
            .load()
            .await;
        RoleCredentials::with_sdk(ROLE_ARN, "", &config).await
    }

    #[tokio::test]
    async fn s3_role_provider_retrieves_new_session_credentials_for_each_signing_request() {
        if !in_role_test_process(
            "s3_role_provider_retrieves_new_session_credentials_for_each_signing_request",
        ) {
            return;
        }
        let state = Arc::new(Mutex::new(StsState {
            rotate: true,
            ..Default::default()
        }));
        let server =
            Server::start(Router::new().fallback(any(sts)).with_state(state.clone())).await;
        let environment = AwsEnvironment::new(&server.endpoint);
        let provider = configured_provider(&server.endpoint).await;
        let first = provider.get_credential().await.unwrap();
        let second = provider.get_credential().await.unwrap();
        assert_ne!(first.key_id, second.key_id);
        assert_ne!(first.token, second.token);
        assert_eq!(first.secret_key, ROLE_SECRET);
        assert_eq!(second.secret_key, ROLE_SECRET);
        assert_eq!(state.lock().unwrap().requests.len(), 2);
        drop(environment);
        server.close().await;
    }

    #[tokio::test]
    async fn s3_role_provider_does_not_reuse_old_credentials_after_a_role_is_denied() {
        if !in_role_test_process(
            "s3_role_provider_does_not_reuse_old_credentials_after_a_role_is_denied",
        ) {
            return;
        }
        let state = Arc::new(Mutex::new(StsState::default()));
        let server =
            Server::start(Router::new().fallback(any(sts)).with_state(state.clone())).await;
        let environment = AwsEnvironment::new(&server.endpoint);
        let provider = configured_provider(&server.endpoint).await;
        assert_eq!(provider.get_credential().await.unwrap().key_id, ROLE_KEY);
        state.lock().unwrap().deny = true;
        assert!(provider.get_credential().await.is_err());
        assert_eq!(state.lock().unwrap().requests.len(), 2);
        drop(environment);
        server.close().await;
    }

    #[tokio::test]
    async fn native_s3_uri_key_pair_with_role_needs_no_environment_credentials_or_token() {
        if !in_role_test_process(
            "native_s3_uri_key_pair_with_role_needs_no_environment_credentials_or_token",
        ) {
            return;
        }
        let sts_state = Arc::new(Mutex::new(StsState::default()));
        let s3_state = Arc::new(Mutex::new(Vec::new()));
        let sts_server = Server::start(
            Router::new()
                .fallback(any(sts))
                .with_state(sts_state.clone()),
        )
        .await;
        let s3_server =
            Server::start(Router::new().fallback(any(s3)).with_state(s3_state.clone())).await;
        let environment = AwsEnvironment::new(&sts_server.endpoint);
        std::env::remove_var("AWS_ACCESS_KEY_ID");
        std::env::remove_var("AWS_SECRET_ACCESS_KEY");
        let raw = uri(
            &serde_json::json!({"role":true,"uri_keys":true,"external_id":"","uri_token":""}),
            &s3_server.endpoint,
        );
        let (builder, _) = crate::s3_native::builder(&raw).await.unwrap();
        builder
            .build()
            .unwrap()
            .put(
                &ObjectPath::from("prefix/static"),
                b"static".to_vec().into(),
            )
            .await
            .unwrap();
        assert!(sts_state.lock().unwrap().requests.is_empty());
        {
            let requests = s3_state.lock().unwrap();
            assert_eq!(requests.len(), 2);
            assert!(requests
                .iter()
                .all(|row| row.credential == URI_KEY && row.token.is_empty()));
        }
        drop(environment);
        s3_server.close().await;
        sts_server.close().await;
    }
}
