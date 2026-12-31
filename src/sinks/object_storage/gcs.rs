//! The Go storage client uses JSON API endpoint URLs. object_store uses
//! the XML API for data and a separate client for OAuth and metadata.
use anyhow::{bail, ensure, Result};
use axum::http::{HeaderValue, Method, Uri};
use object_store::{
    client::{
        HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse,
        HttpService, ReqwestConnector,
    },
    gcp::{GcpCredential, GoogleCloudStorageBuilder},
    ClientOptions, StaticCredentialProvider,
};
use reqwest::Url;

#[derive(Clone, Debug)]
pub(crate) struct Config {
    root: String,
    json_endpoint: String,
    pub(crate) emulator: bool,
    acl: Option<HeaderValue>,
}

fn loopback(url: &Url) -> bool {
    url.host_str()
        .and_then(|host| {
            host.trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .ok()
        })
        .is_some_and(|ip| ip.is_loopback())
}

fn endpoint(raw: &str) -> Result<Url> {
    let url = Url::parse(raw)?;
    ensure!(
        url.has_host()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "invalid GCS endpoint"
    );
    ensure!(
        url.scheme() == "https" || (url.scheme() == "http" && loopback(&url)),
        "GCS requires HTTPS outside loopback"
    );
    Ok(url)
}

impl Config {
    pub(crate) fn new(url: &str, acl: &str) -> Result<Self> {
        Self::parse(
            url,
            acl,
            &std::env::var("STORAGE_EMULATOR_HOST").unwrap_or_default(),
        )
    }

    fn parse(url: &str, acl: &str, host: &str) -> Result<Self> {
        let emulator = !host.is_empty();
        let base = if emulator {
            let url = if host.contains("://") {
                host.to_owned()
            } else {
                format!("http://{host}")
            };
            let local = endpoint(&url)?;
            ensure!(
                local.path() == "/" && loopback(&local),
                "GCS emulator requires a loopback address"
            );
            local
        } else if url.is_empty() {
            endpoint("https://storage.googleapis.com")?
        } else {
            endpoint(url)?
        };
        let root = base.as_str().trim_end_matches('/');
        let json_endpoint = if emulator || url.is_empty() {
            format!("{root}/storage/v1")
        } else {
            root.to_owned()
        };
        let root = root.strip_suffix("/storage/v1").unwrap_or(root).to_owned();
        if emulator && !url.is_empty() {
            let explicit = endpoint(url)?;
            ensure!(
                explicit.origin() == base.origin()
                    && matches!(explicit.path().trim_end_matches('/'), "" | "/storage/v1"),
                "conflicting GCS emulator and endpoint"
            );
        }
        let acl = match acl {
            "" => None,
            "private" => Some("private"),
            "publicRead" => Some("public-read"),
            "authenticatedRead" => Some("authenticated-read"),
            "bucketOwnerRead" => Some("bucket-owner-read"),
            "bucketOwnerFullControl" => Some("bucket-owner-full-control"),
            "projectPrivate" => Some("project-private"),
            _ => bail!("unsupported GCS predefined ACL"),
        }
        .map(HeaderValue::from_static);
        Ok(Self {
            root,
            json_endpoint,
            emulator,
            acl,
        })
    }

    pub(crate) fn json_endpoint(&self) -> &str {
        &self.json_endpoint
    }

    pub(crate) async fn builder(
        &self,
        bucket: &str,
        file: &str,
    ) -> Result<GoogleCloudStorageBuilder> {
        let builder = if self.emulator {
            // object_store 0.12 still obtains a credential for PUT even
            // with skip_signature. Do not consult ADC or instance metadata.
            GoogleCloudStorageBuilder::new()
                .with_skip_signature(true)
                .with_credentials(std::sync::Arc::new(StaticCredentialProvider::new(
                    GcpCredential {
                        bearer: String::new(),
                    },
                )))
        } else if file.is_empty() {
            GoogleCloudStorageBuilder::from_env()
        } else {
            let mut value: serde_json::Value =
                serde_json::from_slice(&tokio::fs::read(file).await?)?;
            if value["type"] == "service_account" {
                // Only the URI selects a custom endpoint. Credentials must
                // never be allowed to redirect requests or disable signing.
                let fields = value.as_object_mut().unwrap();
                fields.remove("disable_oauth");
                fields.remove("gcs_base_url");
                GoogleCloudStorageBuilder::new().with_service_account_key(value.to_string())
            } else {
                GoogleCloudStorageBuilder::new().with_application_credentials(file)
            }
        };
        let mut builder = builder.with_bucket_name(bucket);
        if self.root != "https://storage.googleapis.com" || self.acl.is_some() {
            builder = builder.with_http_connector(self.clone());
        }
        Ok(builder)
    }

    fn apply(&self, req: &mut HttpRequest) -> Result<(), HttpError> {
        if req.uri().scheme_str() != Some("https")
            || req.uri().authority().map(|a| a.as_str()) != Some("storage.googleapis.com")
        {
            return Ok(());
        }
        // Keep all XML API escaping, list cursors and generation preconditions.
        let path = req.uri().path_and_query().map_or("/", |p| p.as_str());
        *req.uri_mut() = format!("{}{path}", self.root)
            .parse::<Uri>()
            .map_err(|err| HttpError::new(HttpErrorKind::Unknown, err))?;
        if self.emulator {
            req.headers_mut().remove(axum::http::header::AUTHORIZATION);
        }
        if let Some(acl) = &self.acl {
            let query = req.uri().query();
            if (req.method() == Method::PUT && query.is_none())
                || (req.method() == Method::POST && matches!(query, Some("uploads" | "uploads=")))
            {
                req.headers_mut().insert("x-goog-acl", acl.clone());
            }
        }
        Ok(())
    }
}

impl HttpConnector for Config {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let mut options = options.clone();
        if self.root.starts_with("http://") {
            options = options.with_allow_http(true);
        }
        let client = ReqwestConnector::default().connect(&options)?;
        Ok(HttpClient::new(StorageClient(self.clone(), client)))
    }
}

#[derive(Debug)]
struct StorageClient(Config, HttpClient);

#[async_trait::async_trait]
impl HttpService for StorageClient {
    async fn call(&self, mut request: HttpRequest) -> Result<HttpResponse, HttpError> {
        self.0.apply(&mut request)?;
        self.1.execute(request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn custom_endpoint_keeps_object_names_and_leaves_oauth_untouched() {
        let config =
            Config::parse("https://example.org/gcs/storage/v1/", "projectPrivate", "").unwrap();
        assert_eq!(config.json_endpoint(), "https://example.org/gcs/storage/v1");
        let mut request = HttpRequest::new(object_store::client::HttpRequestBody::empty());
        *request.method_mut() = Method::PUT;
        *request.uri_mut() = "https://storage.googleapis.com/b/a%2Fb%20c"
            .parse()
            .unwrap();
        request
            .headers_mut()
            .insert("x-goog-if-generation-match", HeaderValue::from_static("17"));
        config.apply(&mut request).unwrap();
        assert_eq!(request.uri(), "https://example.org/gcs/b/a%2Fb%20c");
        assert_eq!(request.headers()["x-goog-acl"], "project-private");
        assert_eq!(request.headers()["x-goog-if-generation-match"], "17");
        for (uri, expected) in [
            (
                "https://storage.googleapis.com/b?prefix=x%2F&list-type=2",
                "https://example.org/gcs/b?prefix=x%2F&list-type=2",
            ),
            (
                "https://oauth2.googleapis.com/token",
                "https://oauth2.googleapis.com/token",
            ),
            (
                "http://metadata.google.internal/token",
                "http://metadata.google.internal/token",
            ),
        ] {
            let mut request = HttpRequest::new(object_store::client::HttpRequestBody::empty());
            *request.uri_mut() = uri.parse().unwrap();
            config.apply(&mut request).unwrap();
            assert_eq!(request.uri(), expected);
            assert!(!request.headers().contains_key("x-goog-acl"));
        }
    }

    #[test]
    fn emulator_is_confined_to_an_explicit_local_service() {
        let config =
            Config::parse("http://127.0.0.1:4443/storage/v1/", "", "127.0.0.1:4443").unwrap();
        assert!(config.emulator);
        let mut req = HttpRequest::new(object_store::client::HttpRequestBody::empty());
        *req.uri_mut() = "https://storage.googleapis.com/a/b".parse().unwrap();
        req.headers_mut()
            .insert("authorization", HeaderValue::from_static("Bearer "));
        config.apply(&mut req).unwrap();
        assert!(!req.headers().contains_key("authorization"));
        assert_eq!(config.root, "http://127.0.0.1:4443");
        assert!(Config::parse("https://storage.googleapis.com", "", "127.0.0.1:4443").is_err());
        assert!(Config::parse("http://example.org", "", "").is_err());
        assert!(Config::parse("https://example.org?x=y", "", "").is_err());
        assert!(Config::parse("", "unsupported", "").is_err());
        assert!(Config::parse("", "", "https://example.org").is_err());
    }
}
