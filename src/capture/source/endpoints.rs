//! PD member discovery for reconnects. The connector never replays an RPC:
//! callers retain responsibility for fencing uncertain writes.
use super::{check, pdpb, PdClient};
use anyhow::{ensure, Context, Result};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tonic::transport::{Channel, Uri};

#[derive(Clone)]
pub(crate) struct Connections {
    tls: crate::tls::Transport,
    cluster: u64,
    members: Arc<Mutex<Members>>,
}
struct Members {
    urls: Vec<String>,
    next: usize,
    #[cfg(test)]
    connected: Option<String>,
}

pub(crate) fn parse(value: &str, tls: bool) -> Result<Vec<String>> {
    let mut urls = Vec::new();
    for value in value.split(',') {
        let url = reqwest::Url::parse(value)?;
        ensure!(
            url.host_str().is_some() && url.scheme() == if tls { "https" } else { "http" },
            "PD endpoint scheme does not match TLS credentials"
        );
        let value = url.to_string();
        if !urls.contains(&value) {
            urls.push(value);
        }
    }
    Ok(urls)
}

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const MEMBER_TIMEOUT: Duration = Duration::from_millis(500);

// Before registration a single seed has no alternative to rotate to. Let
// discovery and the initial channel handshake use the connection deadline.
// Keep failed members from consuming the ownership RPC budget on reconnect.
fn member_timeout(initial: bool, count: usize) -> Duration {
    if initial && count == 1 {
        CONNECT_TIMEOUT
    } else {
        MEMBER_TIMEOUT
    }
}

async fn probe(
    tls: &crate::tls::Transport,
    url: &str,
    timeout: Duration,
) -> Result<pdpb::GetMembersResponse> {
    tokio::time::timeout(timeout, async {
        let mut client = PdClient::new(tls.channel(url).await?);
        Ok::<_, anyhow::Error>(
            client
                .get_members(pdpb::GetMembersRequest::default())
                .await?
                .into_inner(),
        )
    })
    .await
    .context("PD member probe timed out")?
}

impl Connections {
    pub(crate) async fn connect(value: &str, tls: crate::tls::Transport) -> Result<Self> {
        let urls = parse(value, tls.active())?;
        let timeout = member_timeout(true, urls.len());
        let mut last = None;
        for (index, url) in urls.iter().enumerate() {
            match probe(&tls, url, timeout).await {
                Ok(response) => {
                    let cluster = check(response.header.clone())?;
                    let result = Self {
                        tls,
                        cluster,
                        members: Arc::new(Mutex::new(Members {
                            urls: urls.clone(),
                            next: index,
                            #[cfg(test)]
                            connected: None,
                        })),
                    };
                    result.learn(response)?;
                    return Ok(result);
                }
                Err(error) => last = Some(error),
            }
        }
        Err(last.context("no PD endpoint")?)
    }

    pub(crate) fn cluster(&self) -> u64 {
        self.cluster
    }

    fn learn(&self, response: pdpb::GetMembersResponse) -> Result<()> {
        ensure!(
            check(response.header)? == self.cluster,
            "PD cluster mismatch during reconnect"
        );
        let mut members = self.members.lock().unwrap();
        for member in response.members {
            for url in member.client_urls {
                // Discovery cannot silently change the configured TLS policy.
                if let Ok(urls) = parse(&url, self.tls.active()) {
                    for url in urls {
                        if !members.urls.contains(&url) {
                            members.urls.push(url);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn candidates(&self) -> Vec<String> {
        let members = self.members.lock().unwrap();
        (0..members.urls.len())
            .map(|offset| members.urls[(members.next + offset) % members.urls.len()].clone())
            .collect()
    }

    fn position(&self, url: &str, failed: bool) {
        let mut members = self.members.lock().unwrap();
        if let Some(index) = members.urls.iter().position(|value| value == url) {
            members.next = (index + usize::from(failed)) % members.urls.len();
        }
    }

    pub(crate) async fn verified_url(&self) -> Result<String> {
        let mut last = None;
        for url in self.candidates() {
            let result = async { self.learn(probe(&self.tls, &url, MEMBER_TIMEOUT).await?) }.await;
            match result {
                Ok(()) => {
                    self.position(&url, false);
                    return Ok(url);
                }
                Err(error) => {
                    self.position(&url, true);
                    last = Some(error);
                }
            }
        }
        Err(last.context("no matching live PD member")?)
    }

    async fn stream(&self, initial: bool) -> Result<crate::tls::GrpcStream> {
        let mut last = None;
        let candidates = self.candidates();
        let timeout = member_timeout(initial, candidates.len());
        for url in candidates {
            let result = tokio::time::timeout(timeout, async {
                self.learn(probe(&self.tls, &url, timeout).await?)?;
                self.tls.grpc_stream(&url.parse()?).await
            })
            .await
            .context("PD reconnect timed out")
            .and_then(|result| result);
            match result {
                Ok(stream) => {
                    self.position(&url, false);
                    #[cfg(test)]
                    {
                        self.members.lock().unwrap().connected = Some(url.clone());
                    }
                    log::debug!("connected PD member {url} cluster={}", self.cluster);
                    return Ok(stream);
                }
                Err(error) => {
                    self.position(&url, true);
                    last = Some(error);
                }
            }
        }
        Err(last.context("no matching live PD member")?)
    }

    pub(crate) async fn channel(&self) -> Result<Channel> {
        let origin = self
            .candidates()
            .into_iter()
            .next()
            .context("no PD member")?;
        let connections = self.clone();
        let mut initial = true;
        Ok(self
            .tls
            .grpc_endpoint(&origin)?
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(Duration::from_secs(5))
            .connect_with_connector(tower::service_fn(move |_: Uri| {
                let connections = connections.clone();
                let first = std::mem::take(&mut initial);
                async move { connections.stream(first).await }
            }))
            .await?)
    }
}

#[cfg(test)]
impl Connections {
    pub(crate) fn unconnected_test(cluster: u64, url: &str) -> Self {
        Self {
            tls: Default::default(),
            cluster,
            members: Arc::new(Mutex::new(Members {
                urls: vec![url.into()],
                next: 0,
                connected: None,
            })),
        }
    }

    pub(crate) fn connected(&self) -> Option<String> {
        self.members.lock().unwrap().connected.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pd_endpoint_lists_validate_every_member_and_preserve_order() {
        assert_eq!(
            parse("http://a:2379,http://b:2379,http://a:2379", false).unwrap(),
            ["http://a:2379/", "http://b:2379/"]
        );
        for invalid in [
            "",
            "http://a:2379,",
            "http://a:2379,https://b:2379",
            "http://a:2379,not-a-url",
        ] {
            assert!(parse(invalid, false).is_err(), "{invalid}");
        }
        assert!(parse("https://a:2379,https://b:2379", true).is_ok());
        assert!(parse("http://a:2379", true).is_err());
    }

    #[test]
    fn discovery_rejects_foreign_clusters_before_learning_their_endpoints() {
        let connections = Connections::unconnected_test(42, "http://seed:2379/");
        let response = |cluster_id| pdpb::GetMembersResponse {
            header: Some(pdpb::ResponseHeader {
                cluster_id,
                ..Default::default()
            }),
            members: vec![pdpb::Member {
                client_urls: vec![
                    "http://member:2379".into(),
                    "https://different-policy:2379".into(),
                ],
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(connections.learn(response(43)).is_err());
        assert_eq!(connections.candidates(), ["http://seed:2379/"]);
        connections.learn(response(42)).unwrap();
        connections.learn(response(42)).unwrap();
        assert_eq!(
            connections.candidates(),
            ["http://seed:2379/", "http://member:2379/"]
        );
    }
}
