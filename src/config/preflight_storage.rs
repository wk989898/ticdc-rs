//! The native consistency-storage check: local/nfs write/read/delete file.test;
//! external backends initialize and inspect the existence of `test`. A missing
//! object is allowed. External credential discovery and requests share 3 seconds.
use crate::compat::collections::BTreeMap;
use crate::{
    compat::uri::Uri,
    filter::simple_lowercase,
    replica_validation::{Error, StorageCheck},
};
use anyhow::{bail, ensure, Context, Result};
use axum::http::{Method, Request};
use object_store::{
    aws::{AmazonS3Builder, AwsAuthorizer},
    azure::{AzureAuthorizer, MicrosoftAzureBuilder},
    client::{HttpRequest, HttpRequestBody},
    gcp::GoogleCloudStorageBuilder,
    ClientOptions, RetryConfig,
};
use reqwest::{Client, Response, Url};
use std::{
    ffi::OsString,
    os::unix::{
        ffi::OsStringExt,
        fs::{DirBuilderExt, PermissionsExt},
    },
    path::{Path, PathBuf},
    time::Duration,
};

type Options = BTreeMap<String, Vec<u8>>;

fn options(uri: &Uri) -> Options {
    uri.query
        .iter()
        .filter_map(|(key, values)| {
            let key = std::str::from_utf8(key).ok()?;
            Some((
                simple_lowercase(&key.replace('_', "-")).into_owned(),
                values.first()?.clone(),
            ))
        })
        .collect()
}
fn value<'a>(options: &'a Options, key: &str) -> Result<&'a str> {
    std::str::from_utf8(options.get(key).map(Vec::as_slice).unwrap_or_default())
        .context("invalid UTF-8 backend option")
}
fn text(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).context("invalid UTF-8 backend component")
}
fn bool_option(options: &Options, key: &str, default: bool) -> bool {
    match options.get(key).map(Vec::as_slice) {
        Some(b"1" | b"t" | b"T" | b"TRUE" | b"true" | b"True") => true,
        Some(b"0" | b"f" | b"F" | b"FALSE" | b"false" | b"False") => false,
        _ => default, // Native ExtractQueryParameters leaves invalid bools unchanged.
    }
}
fn retry() -> RetryConfig {
    RetryConfig {
        max_retries: 6,
        retry_timeout: Duration::from_secs(3),
        ..Default::default()
    }
}
fn client_options() -> ClientOptions {
    ClientOptions::new()
        .with_allow_http(true)
        .with_timeout(Duration::from_secs(3))
}
fn client() -> Result<Client> {
    Ok(Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(3))
        .build()?)
}

fn escape(bytes: &[u8], slash: bool) -> String {
    let mut out = String::new();
    for byte in bytes {
        if byte.is_ascii_alphanumeric() || b"-_.~".contains(byte) || (slash && *byte == b'/') {
            out.push(*byte as char);
        } else {
            use std::fmt::Write;
            write!(&mut out, "%{byte:02X}").unwrap();
        }
    }
    out
}

fn azure_blob_segment(bytes: &[u8]) -> String {
    let mut out = String::new();
    for byte in bytes {
        // Escape a single path segment. Keep '+' literal, while
        // '/' is escaped even when it belongs to a virtual blob directory.
        if byte.is_ascii_alphanumeric() || b"-_.~$&+:=@".contains(byte) {
            out.push(*byte as char);
        } else {
            use std::fmt::Write;
            write!(&mut out, "%{byte:02X}").unwrap();
        }
    }
    out
}
fn prefix(uri: &Uri) -> &[u8] {
    let start = uri
        .path
        .iter()
        .position(|c| *c != b'/')
        .unwrap_or(uri.path.len());
    let end = uri
        .path
        .iter()
        .rposition(|c| *c != b'/')
        .map(|i| i + 1)
        .unwrap_or(start);
    &uri.path[start..end]
}
fn joined_object(uri: &Uri, clean: bool) -> Vec<u8> {
    let mut name = prefix(uri).to_vec();
    if !name.is_empty() {
        name.push(b'/');
    }
    name.extend(b"test");
    if !clean {
        return name;
    }
    let mut parts: Vec<&[u8]> = Vec::new();
    for part in name.split(|b| *b == b'/') {
        match part {
            b"" | b"." => {}
            b".." if parts.last().is_some_and(|p| *p != b"..") => {
                parts.pop();
            }
            _ => parts.push(part),
        }
    }
    parts.join(b"/".as_slice())
}
fn request(method: Method, url: &Url) -> Result<HttpRequest> {
    Ok(Request::builder()
        .method(method)
        .uri(url.as_str())
        .body(HttpRequestBody::empty())?)
}
#[derive(Clone, Copy)]
enum Backend {
    S3,
    Gcs,
    Azure,
}
fn azure_retry_after(response: &Response) -> Option<f64> {
    for (name, scale) in [
        ("retry-after-ms", 0.001),
        ("x-ms-retry-after-ms", 0.001),
        ("retry-after", 1.0),
    ] {
        let Some(value) = response.headers().get(name).and_then(|v| v.to_str().ok()) else {
            continue;
        };
        if let Ok(number) = value.parse::<i64>() {
            if number > 0 {
                return Some(number as f64 * scale);
            }
        }
        if name == "retry-after" {
            if let Ok(date) = chrono::DateTime::parse_from_rfc2822(value) {
                let seconds = (date.with_timezone(&chrono::Utc) - chrono::Utc::now())
                    .num_milliseconds() as f64
                    / 1000.0;
                if seconds > 0.0 {
                    return Some(seconds);
                }
            }
        }
    }
    None
}
async fn send(client: &Client, request: HttpRequest, backend: Backend) -> Result<Response> {
    let mut attempt = 0i32;
    loop {
        let result = client
            .request(request.method().clone(), request.uri().to_string())
            .headers(request.headers().clone())
            .send()
            .await;
        let retry = match &result {
            Ok(response) => match backend {
                Backend::S3 => {
                    response.status().is_server_error()
                        || matches!(response.status().as_u16(), 408 | 429)
                }
                Backend::Gcs => {
                    response.status().is_server_error()
                        || matches!(response.status().as_u16(), 401 | 408 | 429)
                }
                Backend::Azure => matches!(
                    response.status().as_u16(),
                    408 | 429 | 500 | 502 | 503 | 504
                ),
            },
            Err(error) => error.is_connect() || error.is_timeout() || error.is_request(),
        };
        let exhausted = match backend {
            Backend::S3 => attempt == 6,
            Backend::Azure => attempt == 15,
            Backend::Gcs => false,
        };
        if !retry || exhausted {
            return Ok(result?);
        }
        let throttle = result.as_ref().is_ok_and(|r| r.status() == 429);
        let random = rand::random::<f64>();
        let mut seconds = match backend {
            Backend::S3 => (random * 2f64.powi(attempt + 1))
                .min(20.0)
                .max(if throttle { 2.0 } else { 1.0 }),
            Backend::Gcs => 1e-9 + random * 2f64.powi(attempt.min(5)).min(30.0),
            Backend::Azure => {
                (((2f64.powi((attempt + 1).min(30)) - 1.0) * 0.8) * (0.8 + random / 2.0)).min(60.0)
            }
        };
        if let Backend::Azure = backend {
            if let Some(delay) = result.as_ref().ok().and_then(azure_retry_after) {
                if delay > 60.0 {
                    return Ok(result?);
                }
                seconds = delay;
            }
        }
        drop(result);
        tokio::time::sleep(Duration::from_secs_f64(seconds)).await;
        attempt += 1;
    }
}

async fn local(uri: &Uri, probe: bool) -> Result<()> {
    let root = PathBuf::from(OsString::from_vec(uri.path.clone()));
    ensure!(!root.as_os_str().is_empty(), "empty local storage path");
    let directory = root.clone();
    tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        if probe {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o755)
                .create(directory)
        } else {
            external_file_directory(&directory)
        }
    })
    .await??;
    if probe {
        let file = root.join("file.test");
        drop(
            tokio::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o644)
                .open(&file)
                .await?,
        );
        tokio::fs::read(&file).await?;
        let _ = tokio::fs::remove_file(&file).await; // Native ignores only removal errors.
    } else {
        match tokio::fs::metadata(root.join("test")).await {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

fn external_file_directory(path: &Path) -> std::io::Result<()> {
    match std::fs::metadata(path) {
        Ok(_) => return Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        external_file_directory(parent)?;
    }
    match std::fs::create_dir(path) {
        Ok(()) => std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o777)),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists && path.is_dir() => Ok(()),
        Err(error) => Err(error),
    }
}

async fn s3(uri: &Uri) -> Result<()> {
    ensure!(!uri.host.is_empty(), "S3 bucket is required");
    let opts = options(uri);
    let bucket = text(&uri.host)?;
    let key = value(&opts, "access-key")?;
    let secret = value(&opts, "secret-access-key")?;
    ensure!(
        key.is_empty() == secret.is_empty(),
        "S3 credentials must be supplied together"
    );
    let endpoint = value(&opts, "endpoint")?;
    if !endpoint.is_empty() {
        let endpoint = Uri::parse(endpoint)?;
        ensure!(
            !endpoint.scheme.is_empty() && !endpoint.host.is_empty(),
            "invalid S3 endpoint"
        );
    }
    let provider = value(&opts, "provider")?;
    let path_style = bool_option(&opts, "force-path-style", true)
        && !matches!(provider, "alibaba" | "netease")
        && !bool_option(&opts, "use-accelerate-endpoint", false);
    let configured_region = value(&opts, "region")?;
    let mut region = if configured_region.is_empty() {
        "us-east-1".to_string()
    } else {
        configured_region.into()
    };
    // A native URI credential pair is a complete static provider. It must not
    // inherit an unrelated AWS_SESSION_TOKEN from the default environment.
    let mut builder = if key.is_empty() {
        AmazonS3Builder::from_env()
    } else {
        AmazonS3Builder::new()
    }
    .with_bucket_name(bucket)
    .with_region(&region)
    .with_allow_http(true)
    .with_client_options(client_options())
    .with_retry(retry());
    if !key.is_empty() {
        builder = builder
            .with_access_key_id(key)
            .with_secret_access_key(secret);
    }
    let token = value(&opts, "session-token")?;
    if !key.is_empty() && !token.is_empty() {
        builder = builder.with_token(token);
    }
    if let Some(credentials) = crate::s3_native::role_credentials(
        value(&opts, "role-arn")?,
        value(&opts, "external-id")?,
        !key.is_empty(),
        &region,
    )
    .await
    {
        builder = builder.with_credentials(credentials);
    }
    let store = builder.build()?;
    let credentials = store.credentials();
    let mut base = Url::parse(if endpoint.is_empty() {
        "https://s3.amazonaws.com"
    } else {
        endpoint
    })?;
    let base_path = base.path().trim_end_matches('/').to_string();
    if path_style {
        base.set_path(&format!("{base_path}/{}", escape(&uri.host, false)));
    } else {
        base.set_host(Some(&format!(
            "{bucket}.{}",
            base.host_str().context("S3 endpoint host")?
        )))?;
    }
    let client = client()?;
    if matches!(provider, "" | "aws") {
        let mut head = request(Method::HEAD, &base)?;
        let credential = credentials.get_credential().await?;
        AwsAuthorizer::new(&credential, "s3", &region).authorize(&mut head, None);
        let response = send(&client, head, Backend::S3).await?;
        let detected = response
            .headers()
            .get("x-amz-bucket-region")
            .and_then(|v| v.to_str().ok())
            .filter(|v| !v.is_empty());
        ensure!(
            response.status().is_success() || detected.is_some(),
            "S3 bucket region discovery failed"
        );
        let detected = detected.unwrap_or("us-east-1");
        ensure!(
            configured_region.is_empty() || configured_region == detected,
            "S3 bucket and configured region differ"
        );
        region = detected.into();
        if endpoint.is_empty() {
            base.set_host(Some(&if path_style {
                format!("s3.{region}.amazonaws.com")
            } else {
                format!("{bucket}.s3.{region}.amazonaws.com")
            }))?;
        }
    }
    base.set_path(&format!(
        "{}/{}",
        base.path().trim_end_matches('/'),
        escape(&joined_object(uri, false), true)
    ));
    let mut head = request(Method::HEAD, &base)?;
    let credential = credentials.get_credential().await?;
    AwsAuthorizer::new(&credential, "s3", &region).authorize(&mut head, None);
    let response = send(&client, head, Backend::S3).await?;
    ensure!(
        response.status().is_success() || response.status() == 404,
        "S3 object existence check failed"
    );
    Ok(())
}

async fn gcs(uri: &Uri) -> Result<()> {
    ensure!(!uri.host.is_empty(), "GCS bucket is required");
    let opts = options(uri);
    let file = value(&opts, "credentials-file")?;
    let mut builder = if file.is_empty() {
        GoogleCloudStorageBuilder::from_env()
    } else {
        GoogleCloudStorageBuilder::new().with_application_credentials(file)
    }
    .with_bucket_name(text(&uri.host)?)
    .with_client_options(client_options())
    .with_retry(retry());
    if !file.is_empty() {
        let raw = tokio::fs::read_to_string(file).await?;
        let mut credentials: serde_json::Value = serde_json::from_str(&raw)?;
        if credentials["type"] == "service_account" {
            if let Some(object) = credentials.as_object_mut() {
                object.remove("disable_oauth");
                object.remove("gcs_base_url");
            }
            builder = builder.with_service_account_key(credentials.to_string());
        } else {
            builder = builder.with_application_credentials(file);
        }
    }
    let store = builder.build()?;
    let credential = store.credentials().get_credential().await?;
    let endpoint = value(&opts, "endpoint")?;
    let endpoint = if endpoint.is_empty() {
        "https://storage.googleapis.com/storage/v1/"
    } else {
        endpoint
    };
    let mut url = Url::parse(&format!(
        "{}/b/{}/o/{}",
        endpoint.trim_end_matches('/'),
        escape(&uri.host, false),
        escape(&joined_object(uri, true), false)
    ))?;
    url.query_pairs_mut()
        .append_pair("alt", "json")
        .append_pair("prettyPrint", "false")
        .append_pair("projection", "full");
    let mut get = request(Method::GET, &url)?;
    get.headers_mut().insert(
        "authorization",
        format!("Bearer {}", credential.bearer).parse()?,
    );
    let response = send(&client()?, get, Backend::Gcs).await?;
    if response.status() == 404 {
        return Ok(());
    }
    ensure!(
        response.status().is_success(),
        "GCS object existence check failed"
    );
    ensure!(
        response.json::<serde_json::Value>().await?.is_object(),
        "invalid GCS metadata response"
    );
    Ok(())
}

async fn azure(uri: &Uri) -> Result<()> {
    ensure!(!uri.host.is_empty(), "Azure container is required");
    let opts = options(uri);
    let account = match value(&opts, "account-name")? {
        "" => std::env::var("AZURE_STORAGE_ACCOUNT").unwrap_or_default(),
        s => s.into(),
    };
    ensure!(!account.is_empty(), "Azure account name is required");
    let key = value(&opts, "account-key")?;
    let token = value(&opts, "sas-token")?;
    let endpoint = value(&opts, "endpoint")?;
    let mut base = Url::parse(if endpoint.is_empty() {
        "https://placeholder.blob.core.windows.net"
    } else {
        endpoint
    })?;
    if endpoint.is_empty() {
        base.set_host(Some(&format!("{account}.blob.core.windows.net")))?;
    }
    let explicit =
        !value(&opts, "account-name")?.is_empty() && (!key.is_empty() || !token.is_empty());
    let mut builder = if explicit {
        MicrosoftAzureBuilder::new()
    } else {
        MicrosoftAzureBuilder::from_env()
    }
    .with_account(&account)
    .with_container_name(text(&uri.host)?)
    .with_allow_http(true)
    .with_client_options(client_options())
    .with_retry(retry());
    // Native explicit SAS uses the endpoint's query unchanged when an endpoint
    // is supplied; it adds sas-token only when constructing its own endpoint.
    let sas_mode = !value(&opts, "account-name")?.is_empty() && !token.is_empty();
    if sas_mode {
        if endpoint.is_empty() {
            base.set_query(Some(token.trim_start_matches('?')));
        }
        builder = builder.with_skip_signature(true);
    } else if !value(&opts, "account-name")?.is_empty() && !key.is_empty() {
        builder = builder.with_access_key(key);
    } else if let Ok(key) = std::env::var("AZURE_STORAGE_KEY") {
        builder = builder.with_access_key(key);
    }
    let store = builder.build()?;
    let credential = if sas_mode {
        None
    } else {
        Some(store.credentials().get_credential().await?)
    };
    base.set_path(&format!(
        "{}/{}",
        base.path().trim_end_matches('/'),
        escape(&uri.host, false)
    ));
    let client = client()?;
    let mut container = base.clone();
    container
        .query_pairs_mut()
        .append_pair("restype", "container");
    let mut head = request(Method::GET, &container)?;
    if let Some(credential) = &credential {
        AzureAuthorizer::new(credential, &account).authorize(&mut head);
    }
    ensure!(
        send(&client, head, Backend::Azure)
            .await?
            .status()
            .is_success(),
        "Azure container initialization failed"
    );
    // Native checks tier/encryption compatibility after container properties.
    let encryption = value(&opts, "encryption-key")?.to_string();
    let encryption = if encryption.is_empty() {
        std::env::var("AZURE_ENCRYPTION_KEY").unwrap_or_default()
    } else {
        encryption
    };
    let scope = value(&opts, "encryption-scope")?;
    let tier = value(&opts, "access-tier")?;
    ensure!(
        (tier.is_empty() || (scope.is_empty() && encryption.is_empty()))
            && (scope.is_empty() || encryption.is_empty()),
        "incompatible Azure encryption/tier settings"
    );
    base.set_path(&format!(
        "{}/{}",
        base.path().trim_end_matches('/'),
        azure_blob_segment(&joined_object(uri, true))
    ));
    let mut head = request(Method::HEAD, &base)?;
    if let Some(credential) = &credential {
        AzureAuthorizer::new(credential, &account).authorize(&mut head);
    }
    let response = send(&client, head, Backend::Azure).await?;
    ensure!(
        response.status().is_success()
            || (response.status() == 404
                && response
                    .headers()
                    .get("x-ms-error-code")
                    .is_some_and(|v| v == "BlobNotFound")),
        "Azure blob existence check failed"
    );
    Ok(())
}

pub(crate) async fn check(check: StorageCheck) -> std::result::Result<(), Error> {
    let failure = || {
        Error::new(
            "storage",
            Some("CDC:ErrStorageInitialize"),
            "cannot initialize consistency storage",
        )
    };
    if matches!(check.uri.scheme.as_str(), "local" | "nfs") {
        return local(&check.uri, true).await.map_err(|_| failure());
    }
    let operation = async {
        match check.uri.scheme.as_str() {
            "file" => local(&check.uri, false).await,
            "noop" => Ok(()),
            "s3" => s3(&check.uri).await,
            "gcs" | "gs" => gcs(&check.uri).await,
            "azure" | "azblob" => azure(&check.uri).await,
            s if s.starts_with("blackhole") => Ok(()),
            _ => bail!("unsupported consistency storage"),
        }
    };
    tokio::time::timeout(Duration::from_secs(3), operation)
        .await
        .map_err(|_| failure())?
        .map_err(|_| failure())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn native_local_probe_differs_from_external_file_existence_check() {
        let root =
            std::env::temp_dir().join(format!("ticdc-rs-preflight-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir_all(&root).await.unwrap();
        let probe = root.join("file.test");
        tokio::fs::write(&probe, b"keep for file backend")
            .await
            .unwrap();
        let raw = format!("file://{}", root.display());
        check(StorageCheck {
            uri: Uri::parse(&raw).unwrap(),
            raw_uri: raw,
        })
        .await
        .unwrap();
        assert_eq!(
            tokio::fs::read(&probe).await.unwrap(),
            b"keep for file backend"
        );
        let raw = format!("local://{}", root.display());
        check(StorageCheck {
            uri: Uri::parse(&raw).unwrap(),
            raw_uri: raw,
        })
        .await
        .unwrap();
        assert!(!probe.exists());
        tokio::fs::create_dir(&probe).await.unwrap();
        let raw = format!("nfs://{}", root.display());
        let error = check(StorageCheck {
            uri: Uri::parse(&raw).unwrap(),
            raw_uri: raw,
        })
        .await
        .unwrap_err();
        assert_eq!(error.code, Some("CDC:ErrStorageInitialize"));
        assert!(probe.is_dir());
        let raw = "noop://owned-fixture".to_string();
        check(StorageCheck {
            uri: Uri::parse(&raw).unwrap(),
            raw_uri: raw,
        })
        .await
        .unwrap();
        let external = root.join("new-external/deep");
        let raw = format!("file://{}", external.display());
        check(StorageCheck {
            uri: Uri::parse(&raw).unwrap(),
            raw_uri: raw,
        })
        .await
        .unwrap();
        assert_eq!(
            std::fs::metadata(&external).unwrap().permissions().mode() & 0o777,
            0o777
        );
        assert_eq!(
            std::fs::metadata(external.parent().unwrap())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o777
        );
        tokio::fs::remove_dir_all(root).await.unwrap();
    }
}
