//! Native HTTP lookup shares credentials and TLS policy with binary broker connections.
use super::*;
use ::pulsar::{
    authentication::Authentication as AuthProvider,
    error::{AuthenticationError, ConnectionError, ServiceDiscoveryError},
    message::proto::{command_get_topics_of_namespace::Mode, ServerError},
    BrokerAddress, TopicLookup,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use reqwest::{header, Url};

#[derive(Clone)]
pub(super) struct SharedAuth {
    method: String,
    inner: Arc<Mutex<Box<dyn AuthProvider>>>,
}

impl SharedAuth {
    pub(super) fn new(provider: Box<dyn AuthProvider>) -> Self {
        Self {
            method: provider.auth_method_name(),
            inner: Arc::new(Mutex::new(provider)),
        }
    }
}

#[async_trait::async_trait]
impl AuthProvider for SharedAuth {
    fn auth_method_name(&self) -> String {
        self.method.clone()
    }
    async fn initialize(&mut self) -> std::result::Result<(), AuthenticationError> {
        self.inner.lock().await.initialize().await
    }
    async fn auth_data(&mut self) -> std::result::Result<Vec<u8>, AuthenticationError> {
        self.inner.lock().await.auth_data().await
    }
}

pub(super) struct Lookup {
    base: Url,
    client: reqwest::Client,
    auth: Option<SharedAuth>,
    timeout: Option<Duration>,
    tls: bool,
}

fn query_error(error: ServerError, message: &str) -> ServiceDiscoveryError {
    ServiceDiscoveryError::Query(Some(error), Some(message.into()))
}

fn transport_error(timeout: bool) -> ServiceDiscoveryError {
    ConnectionError::Io(std::io::Error::new(
        if timeout {
            std::io::ErrorKind::TimedOut
        } else {
            std::io::ErrorKind::ConnectionAborted
        },
        if timeout {
            "Pulsar HTTP lookup timed out"
        } else {
            "Pulsar HTTP lookup connection failed"
        },
    ))
    .into()
}

impl Lookup {
    pub(super) fn new(spec: &Spec, auth: Option<SharedAuth>) -> Result<Self> {
        let base = Url::parse(&spec.broker)?;
        ensure!(
            matches!(base.scheme(), "http" | "https"),
            "invalid Pulsar HTTP service URL"
        );
        let mut builder = reqwest::Client::builder();
        if spec.native_options.is_some() {
            builder = builder.use_rustls_tls();
        }
        if let Some(tls) = &spec.tls {
            builder = builder.use_preconfigured_tls(tls.client_config()?);
        }
        // TiCDC's HTTP lookup uses http.DefaultTransport, independently of the binary
        // broker dial option. Its request timeout retains the signed HTTP semantics.
        builder = if spec.native_options.is_some() {
            builder.rustls_phase_timeouts(Duration::from_secs(30), Duration::from_secs(10))
        } else {
            builder.connect_timeout(Duration::from_secs(30))
        };
        let timeout = spec.native_options.as_ref().map_or_else(
            || Some(spec.timeout()),
            |options| (options.operation_timeout_ns >= 0).then(|| options.operation_timeout()),
        );
        if let Some(timeout) = timeout {
            builder = builder.timeout(timeout);
        }
        Ok(Self {
            tls: base.scheme() == "https" || spec.tls.is_some(),
            base,
            client: builder.build()?,
            auth,
            timeout,
        })
    }

    async fn get<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, &str)],
    ) -> std::result::Result<T, ServiceDiscoveryError> {
        let mut url = self.base.clone();
        // TiCDC's HTTP client parses the endpoint, joins its decoded Path, then serializes
        // the resulting URL. A literal percent must therefore be escaped again here.
        let mut segments = Vec::new();
        for segment in path.split('/') {
            match segment {
                "" | "." => {}
                ".." => {
                    segments.pop();
                }
                value => segments.push(value),
            }
        }
        url.set_path(&format!("/{}", segments.join("/").replace('%', "%25")));
        url.set_query(None);
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query.iter().copied());
        }
        let mut backoff = Duration::from_millis(100);
        let mut retry_started = None;
        loop {
            let mut request = self
                .client
                .get(url.clone())
                .header(header::ACCEPT, "application/json");
            if let Some(mut auth) = self.auth.clone() {
                if auth.method != "tls" {
                    let data = auth
                        .auth_data()
                        .await
                        .map_err(ConnectionError::Authentication)?;
                    let value = match auth.method.as_str() {
                        "basic" => format!("Basic {}", STANDARD.encode(data)),
                        "token" => format!(
                            "Bearer {}",
                            String::from_utf8(data).map_err(|_| {
                                query_error(
                                    ServerError::AuthenticationError,
                                    "invalid Pulsar HTTP token encoding",
                                )
                            })?
                        ),
                        _ => {
                            return Err(query_error(
                                ServerError::AuthenticationError,
                                "unsupported Pulsar HTTP authentication",
                            ))
                        }
                    };
                    let mut value = header::HeaderValue::from_str(&value).map_err(|_| {
                        query_error(
                            ServerError::AuthenticationError,
                            "invalid Pulsar HTTP authentication header",
                        )
                    })?;
                    value.set_sensitive(true);
                    request = request.header(header::AUTHORIZATION, value);
                }
            }
            let response = match request.send().await {
                Ok(response) => response,
                Err(error) if error.is_connect() || error.is_request() || error.is_timeout() => {
                    let failure = transport_error(error.is_timeout());
                    // The upstream retry window starts after the initial URL error. It is
                    // checked before sleeping, while each retried request owns a full
                    // request timeout. A negative HTTP timeout has no retry window.
                    let started = *retry_started.get_or_insert_with(std::time::Instant::now);
                    if self
                        .timeout
                        .is_none_or(|timeout| started.elapsed() >= timeout)
                    {
                        return Err(failure);
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(60));
                    let delay = backoff.mul_f64(1.0 + rand::random::<f64>() * 0.2);
                    tokio::time::sleep(delay).await;
                    continue;
                }
                Err(_) => return Err(transport_error(false)),
            };
            if !response.status().is_success() {
                return Err(match response.status().as_u16() {
                    401 => query_error(
                        ServerError::AuthenticationError,
                        "Pulsar HTTP authentication failed",
                    ),
                    403 => query_error(
                        ServerError::AuthorizationError,
                        "Pulsar HTTP authorization failed",
                    ),
                    404 => query_error(
                        ServerError::TopicNotFound,
                        "Pulsar HTTP topic was not found",
                    ),
                    429 | 500..=599 => query_error(
                        ServerError::ServiceNotReady,
                        "Pulsar HTTP lookup is unavailable",
                    ),
                    _ => query_error(
                        ServerError::MetadataError,
                        "Pulsar HTTP lookup was rejected",
                    ),
                });
            }
            return response.json().await.map_err(|error| {
                if error.is_timeout() {
                    transport_error(true)
                } else if error.is_body() {
                    transport_error(false)
                } else {
                    query_error(
                        ServerError::MetadataError,
                        "invalid Pulsar HTTP lookup response",
                    )
                }
            });
        }
    }
}

// The pinned client treats four or more path components as a legacy cluster namespace.
fn topic_path(topic: &str) -> std::result::Result<(bool, String), ServiceDiscoveryError> {
    let (domain, rest) = topic
        .split_once("://")
        .ok_or(ServiceDiscoveryError::NotFound)?;
    if !matches!(domain, "persistent" | "non-persistent") {
        return Err(ServiceDiscoveryError::NotFound);
    }
    let parts: Vec<_> = rest.splitn(4, '/').collect();
    if parts.len() < 3 {
        return Err(ServiceDiscoveryError::NotFound);
    }
    let v2 = parts.len() == 3;
    let (namespace, local) = if v2 {
        (parts[..2].join("/"), parts[2])
    } else {
        (parts[..3].join("/"), parts[3])
    };
    // GetTopicRestPath QueryEscapes the local name. newRequest then uses the decoded
    // URL Path, so escaped slashes are path separators while spaces remain '+'.
    Ok((
        v2,
        format!("{domain}/{namespace}/{}", local.replace(' ', "+")),
    ))
}

#[async_trait::async_trait]
impl TopicLookup for Lookup {
    async fn lookup_topic(
        &self,
        topic: &str,
    ) -> std::result::Result<BrokerAddress, ServiceDiscoveryError> {
        #[derive(Deserialize)]
        struct Response {
            #[serde(rename = "brokerUrl", default)]
            broker: String,
            #[serde(rename = "brokerUrlTls", default)]
            tls: String,
        }
        let (v2, path) = topic_path(topic)?;
        let kind = if v2 { "topic" } else { "destination" };
        let response: Response = self.get(&format!("/lookup/v2/{kind}/{path}"), &[]).await?;
        let url = Url::parse(if self.tls {
            &response.tls
        } else {
            &response.broker
        })
        .map_err(|_| ServiceDiscoveryError::NotFound)?;
        if !matches!(url.scheme(), "pulsar" | "pulsar+ssl") || url.host_str().is_none() {
            return Err(ServiceDiscoveryError::NotFound);
        }
        let broker_url = format!(
            "{}:{}",
            url.host().unwrap(),
            url.port().unwrap_or(if url.scheme() == "pulsar+ssl" {
                6651
            } else {
                6650
            })
        );
        Ok(BrokerAddress {
            url,
            broker_url,
            proxy: false,
        })
    }

    async fn lookup_partitioned_topic_number(
        &self,
        topic: &str,
    ) -> std::result::Result<u32, ServiceDiscoveryError> {
        #[derive(Deserialize)]
        struct Metadata {
            #[serde(default)]
            partitions: u32,
        }
        let (v2, path) = topic_path(topic)?;
        let base = if v2 { "/admin/v2" } else { "/admin" };
        let metadata: Metadata = self
            .get(
                &format!("{base}/{path}/partitions"),
                &[("checkAllowAutoCreation", "true")],
            )
            .await?;
        Ok(metadata.partitions)
    }

    async fn get_topics_of_namespace(
        &self,
        namespace: String,
        _mode: Mode,
    ) -> std::result::Result<Vec<String>, ServiceDiscoveryError> {
        let path = match namespace.split('/').count() {
            2 => format!("/admin/v2/namespaces/{namespace}/topics"),
            3 => format!("/admin/namespaces/{namespace}/destinations"),
            _ => return Err(ServiceDiscoveryError::NotFound),
        };
        // The pinned HTTP client's newRequest retains the endpoint Path and drops its
        // inline query, including the mode appended by GetTopicsOfNamespace.
        self.get(&path, &[]).await
    }
}
