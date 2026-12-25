//! Native API user authentication against the live upstream TiDB topology.
use crate::{
    etcdserverpb::{kv_client::KvClient, RangeRequest},
    mvccpb::KeyValue,
};
use anyhow::{ensure, Result};
use axum::http::{HeaderMap, Method};
use base64::{
    alphabet,
    engine::{general_purpose::GeneralPurposeConfig, GeneralPurpose},
    Engine,
};
use sqlx::{
    mysql::{MySqlConnectOptions, MySqlSslMode},
    Connection, MySqlConnection,
};
use std::{
    collections::BTreeSet,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tonic::transport::Channel;

#[derive(Clone, Default)]
pub(crate) struct Policy {
    pub required: bool,
    pub allowed: Vec<String>,
    pub legacy_metadata_reads: bool,
}

pub(crate) fn node_protected(method: &Method, path: &str, kind: crate::kernel::Kind) -> bool {
    if let Some(tail) = path.strip_prefix("/api/v2/unsafe/") {
        return matches!(
            (method.as_str(), tail),
            ("GET", "metadata") | ("POST", "resolve_lock") | ("DELETE", "service_gc_safepoint")
        );
    }
    if path == "/api/v1/captures/drain" {
        return method == Method::PUT;
    }
    let Some((version, tail)) = ["v1", "v2", "rust"].into_iter().find_map(|v| {
        path.strip_prefix(&format!("/api/{v}/changefeeds"))
            .map(|t| (v, t))
    }) else {
        return false;
    };
    if tail.is_empty() {
        return method == Method::POST;
    }
    let parts = tail
        .strip_prefix('/')
        .unwrap_or_default()
        .split('/')
        .collect::<Vec<_>>();
    if parts.first().is_none_or(|id| id.is_empty()) {
        return false;
    }
    // The owner router protects native reads and authorizes NextGen pause
    // and delete against the stored feed identity.
    let scoped = !kind.classic() && version != "v1";
    match parts.as_slice() {
        [_] => method == Method::PUT || (method == Method::DELETE && !scoped),
        [_, "pause"] => !scoped && method == Method::POST,
        [_, "resume"] => method == Method::POST,
        [_, "synced"] => version != "v1" && method == Method::GET,
        [_, "move_table" | "move_split_table" | "split_table_by_region_count" | "merge_table"] => {
            version == "v2" && method == Method::POST
        }
        [_, "tables", "rebalance_table" | "move_table"] => {
            version == "v1" && method == Method::POST
        }
        _ => version == "rust" && !matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS),
    }
}

// Match Go Request.BasicAuth's padding and CR/LF handling. Keep username
// bytes for exact allowlist comparisons even for an invalid UTF-8 header.
fn basic(raw: &[u8]) -> Option<(Vec<u8>, Vec<u8>)> {
    if raw.len() < 6 || !raw[..6].eq_ignore_ascii_case(b"Basic ") {
        return None;
    }
    let input = raw[6..]
        .iter()
        .copied()
        .filter(|b| !matches!(b, b'\r' | b'\n'))
        .collect::<Vec<_>>();
    let data = GeneralPurpose::new(
        &alphabet::STANDARD,
        GeneralPurposeConfig::new().with_decode_allow_trailing_bits(true),
    )
    .decode(input)
    .ok()?;
    let split = data.iter().position(|b| *b == b':')?;
    Some((data[..split].to_vec(), data[split + 1..].to_vec()))
}
fn denied(user: &[u8], reason: &str) -> String {
    format!(
        "[CDC:ErrUnauthorized]user {} unauthorized, error: {reason}",
        String::from_utf8_lossy(user)
    )
}

pub(crate) fn topology(values: &[KeyValue], now: u128) -> Vec<(String, u16)> {
    topology_at(values, now, "/topology/tidb")
}

fn topology_at(values: &[KeyValue], now: u128, prefix: &str) -> Vec<(String, u16)> {
    let mut info = BTreeSet::new();
    let mut alive = BTreeSet::new();
    for kv in values {
        let Ok(key) = std::str::from_utf8(&kv.key) else {
            continue;
        };
        let Some(tail) = key.strip_prefix(prefix) else {
            continue;
        };
        let parts = tail.trim_start_matches('/').split('/').collect::<Vec<_>>();
        let [address, kind] = parts.as_slice() else {
            continue;
        };
        match *kind {
            "info" => {
                // Match net.SplitHostPort without URL normalization: topology
                // addresses are trusted TCP addresses, not URLs with userinfo.
                if let Some((host, port)) = address.rsplit_once(':') {
                    let host = if host.starts_with('[') && host.ends_with(']') {
                        Some(&host[1..host.len() - 1])
                    } else if !host.contains([':', '[', ']']) {
                        Some(host)
                    } else {
                        None
                    };
                    if let (Some(host), Ok(port)) = (host, port.parse::<u16>()) {
                        info.insert((
                            address.to_string(),
                            if host.is_empty() {
                                "localhost".into()
                            } else {
                                host.to_owned()
                            },
                            port,
                        ));
                    }
                }
            }
            "ttl" => {
                if let Some(value) = std::str::from_utf8(&kv.value)
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                {
                    if now.saturating_sub(value as u128) <= 45_000_000_000 {
                        alive.insert(address.to_string());
                    }
                }
            }
            _ => (),
        }
    }
    info.into_iter()
        .filter(|(address, _, _)| alive.contains(address))
        .map(|(_, host, port)| (host, port))
        .collect()
}

pub(crate) enum Topology<'a> {
    Classic,
    Bound(&'a crate::source::Pd),
    Stored(u32),
    // Used only for an idempotent response to a delete that found no feed.
    Absent {
        pd: &'a crate::source::Pd,
        name: &'a str,
    },
}

impl Policy {
    pub(crate) fn permits_metadata_read(
        &self,
        kind: crate::kernel::Kind,
        method: &Method,
        path: &str,
        headers: &HeaderMap,
    ) -> bool {
        if !self.required
            || !self.legacy_metadata_reads
            || !kind.classic()
            || !matches!(*method, Method::GET | Method::HEAD)
        {
            return false;
        }
        let Some(tail) = path.strip_prefix("/api/v2/changefeeds") else {
            return false;
        };
        if !tail.is_empty()
            && !tail
                .strip_prefix('/')
                .is_some_and(crate::native_create::valid_id)
        {
            return false;
        }
        let authorization = headers.get_all(axum::http::header::AUTHORIZATION);
        let mut credentials = authorization.iter();
        match credentials.next() {
            None => true,
            Some(header) => {
                credentials.next().is_none()
                    && basic(header.as_bytes())
                        .is_some_and(|(user, password)| user.is_empty() && password.is_empty())
            }
        }
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(!self.required || !self.allowed.is_empty(),"[CDC:ErrInvalidServerOption]client-allowed-user should not be empty when client-user-required is true");
        Ok(())
    }
    pub(crate) async fn authenticate(
        &self,
        client: &mut KvClient<Channel>,
        headers: &HeaderMap,
        scope: Topology<'_>,
    ) -> std::result::Result<(), String> {
        let (user,password)=headers.get("authorization").and_then(|h| basic(h.as_bytes())).ok_or_else(|| "[CDC:ErrCredentialNotFound]credential not found: please specify the user and password via authorization header".to_owned())?;
        if !self.allowed.iter().any(|a| a.as_bytes() == user) {
            return Err(denied(
                &user,
                if user.is_empty() {
                    "Empty username is not allowed."
                } else {
                    "The user is not allowed."
                },
            ));
        }
        let name =
            std::str::from_utf8(&user).map_err(|_| denied(&user, "Invalid username encoding."))?;
        let password = std::str::from_utf8(&password)
            .map_err(|_| denied(&user, "Invalid password encoding."))?;
        let keyspace = match &scope {
            Topology::Stored(id) => Some(*id),
            Topology::Absent { pd, name } => {
                let id =
                    match pd.named_keyspace(name).await
                    {
                        Ok(bound) if bound.cluster_id == pd.cluster_id => {
                            bound.keyspace_meta().map_or(0, |meta| meta.id)
                        }
                        Ok(_) => {
                            return Err("[CDC:ErrPDEtcdAPIError]source PD cluster changed".into())
                        }
                        Err(error)
                            if error
                                .downcast_ref::<crate::source::KeyspaceLoadError>()
                                .is_some_and(|error| error.code == 9) =>
                        {
                            // Native idempotent deletes fall back to NextGen ID 0
                            // when PD cannot find the requested keyspace name.
                            0
                        }
                        Err(error) => return Err(format!("[CDC:ErrPDEtcdAPIError]{error}")),
                    };
                Some(id)
            }
            Topology::Classic | Topology::Bound(_) => None,
        };
        let prefix = keyspace.map_or_else(
            || "/topology/tidb".into(),
            |id| format!("/keyspaces/tidb/{id}/topology/tidb/"),
        );
        let response = if let Topology::Bound(pd) = scope {
            pd.metadata_range(b"/topology/tidb/", true)
                .await
                .map_err(|e| format!("[CDC:ErrPDEtcdAPIError]{e}"))?
        } else {
            let key = prefix.as_bytes();
            let mut request = tonic::Request::new(RangeRequest {
                key: key.to_vec(),
                range_end: crate::discovery::prefix_end(key),
                ..Default::default()
            });
            request.set_timeout(Duration::from_secs(2));
            client
                .range(request)
                .await
                .map_err(|e| format!("[CDC:ErrPDEtcdAPIError]{e}"))?
                .into_inner()
        };
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_nanos();
        let nodes = topology_at(&response.kvs, now, &prefix);
        if nodes.is_empty() {
            return Err(
                "tidb instance not found in topology, please check if the tidb is running".into(),
            );
        }
        let mut last = String::new();
        for (host, port) in nodes {
            let options = MySqlConnectOptions::new()
                .host(&host)
                .port(port)
                .username(name)
                .password(password)
                .ssl_mode(MySqlSslMode::Preferred);
            let attempt = tokio::time::timeout(Duration::from_secs(5), async {
                let mut connection = MySqlConnection::connect_with(&options).await?;
                let result = sqlx::query("SHOW STATUS LIKE '%Ssl_cipher';")
                    .fetch_optional(&mut connection)
                    .await;
                let _ = connection.close().await;
                result.map(|_| ())
            })
            .await;
            match attempt {
                Ok(Ok(())) => return Ok(()),
                Ok(Err(error)) => {
                    let access_denied = error
                        .as_database_error()
                        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                        .is_some_and(|e| e.number() == 1045);
                    last = error.to_string();
                    if access_denied {
                        return Err(denied(&user, &last));
                    }
                }
                Err(_) => last = "upstream TiDB credential verification timed out".into(),
            }
        }
        Err(denied(&user, &last))
    }
}

pub(crate) struct Credentials {
    user: String,
    password: String,
}
impl Credentials {
    pub fn from_options(options: &mut std::collections::BTreeMap<String, String>) -> Self {
        Self {
            user: options
                .remove("--user")
                .unwrap_or_else(|| std::env::var("TICDC_RS_USER").unwrap_or_default()),
            password: options
                .remove("--password")
                .unwrap_or_else(|| std::env::var("TICDC_RS_PASSWORD").unwrap_or_default()),
        }
    }
    pub fn apply(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        request.basic_auth(&self.user, Some(&self.password))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::STANDARD;
    use serde_json::Value;

    #[test]
    fn native_basic_auth_and_configuration_contract() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/api-auth-native.json"))
                .unwrap();
        let cases = fixture["basic"].as_array().unwrap();
        assert_eq!(cases.len(), 112);
        for case in cases {
            let raw = STANDARD.decode(case["header"].as_str().unwrap()).unwrap();
            let parsed = basic(&raw);
            assert_eq!(parsed.is_some(), case["ok"].as_bool().unwrap(), "{case}");
            if let Some((user, password)) = parsed {
                assert_eq!(
                    user,
                    STANDARD.decode(case["user"].as_str().unwrap()).unwrap(),
                    "{case}"
                );
                assert_eq!(
                    password,
                    STANDARD.decode(case["password"].as_str().unwrap()).unwrap(),
                    "{case}"
                );
            }
        }
        for case in fixture["validation"].as_array().unwrap() {
            let policy = Policy {
                required: case["required"].as_bool().unwrap(),
                allowed: serde_json::from_value(case["allowed"].clone()).unwrap_or_default(),
                ..Default::default()
            };
            assert_eq!(
                policy.validate().is_ok(),
                case["valid"].as_bool().unwrap(),
                "{case}"
            );
        }
        assert_eq!(
            denied(b"alice", "The user is not allowed."),
            fixture["disallowed"]["error_msg"].as_str().unwrap()
        );
        assert_eq!(
            denied(b"", "Empty username is not allowed."),
            fixture["empty"]["error_msg"].as_str().unwrap()
        );
    }

    #[test]
    fn legacy_metadata_reads_require_the_classic_profile_and_an_exact_read_route() {
        use crate::kernel::Kind::{Classic, Nextgen};
        let mut policy = Policy {
            required: true,
            ..Default::default()
        };
        let mut headers = HeaderMap::new();
        let detail = "/api/v2/changefeeds/example";
        assert!(!policy.permits_metadata_read(Classic, &Method::GET, detail, &headers));
        policy.legacy_metadata_reads = true;
        assert!(policy.permits_metadata_read(
            Classic,
            &Method::GET,
            "/api/v2/changefeeds",
            &headers
        ));
        assert!(policy.permits_metadata_read(Classic, &Method::HEAD, detail, &headers));
        assert!(!policy.permits_metadata_read(Nextgen, &Method::GET, detail, &headers));
        for (method, path) in [
            (Method::POST, "/api/v2/changefeeds"),
            (Method::PUT, detail),
            (Method::DELETE, detail),
            (Method::GET, "/api/v2/changefeeds/example/status"),
            (Method::GET, "/api/v2/changefeeds/example/synced"),
            (Method::GET, "/api/rust/changefeeds/example"),
            (Method::GET, "/api/v2/changefeedsx"),
            (Method::GET, "/api/v2/changefeeds/"),
        ] {
            assert!(
                !policy.permits_metadata_read(Classic, &method, path, &headers),
                "{method} {path}"
            );
        }
        headers.insert("authorization", "Basic Og==".parse().unwrap());
        assert!(policy.permits_metadata_read(Classic, &Method::GET, detail, &headers));
        headers.append("authorization", "Basic Og==".parse().unwrap());
        assert!(!policy.permits_metadata_read(Classic, &Method::GET, detail, &headers));
        for header in ["Basic", "Basic dGVzdDo=", "Basic OnBhc3M=", "Bearer token"] {
            headers.insert("authorization", header.parse().unwrap());
            assert!(!policy.permits_metadata_read(Classic, &Method::GET, detail, &headers));
        }
    }

    #[test]
    fn native_api_authentication_route_boundaries() {
        let classic = crate::kernel::Kind::Classic;
        let writes = [
            ("POST", "/api/v2/changefeeds"),
            ("PUT", "/api/v2/changefeeds/f"),
            ("DELETE", "/api/v2/changefeeds/f"),
            ("POST", "/api/v2/changefeeds/f/pause"),
            ("POST", "/api/v2/changefeeds/f/resume"),
            ("GET", "/api/v2/changefeeds/f/synced"),
            ("POST", "/api/v2/changefeeds/f/move_table"),
            ("POST", "/api/v2/changefeeds/f/move_split_table"),
            ("POST", "/api/v2/changefeeds/f/split_table_by_region_count"),
            ("POST", "/api/v2/changefeeds/f/merge_table"),
            ("GET", "/api/v2/unsafe/metadata"),
            ("POST", "/api/v2/unsafe/resolve_lock"),
            ("DELETE", "/api/v2/unsafe/service_gc_safepoint"),
            ("PUT", "/api/v1/captures/drain"),
            ("POST", "/api/v1/changefeeds/f/tables/move_table"),
            ("POST", "/api/v1/changefeeds/f/tables/rebalance_table"),
            ("POST", "/api/rust/changefeeds"),
            ("PUT", "/api/rust/changefeeds/f/source-spans"),
        ];
        for (method, path) in writes {
            assert!(
                node_protected(&method.parse().unwrap(), path, classic),
                "{method} {path}"
            );
        }
        for version in ["v1", "v2", "rust"] {
            for (method, path) in [
                ("POST", ""),
                ("PUT", "/f"),
                ("DELETE", "/f"),
                ("POST", "/f/pause"),
                ("POST", "/f/resume"),
            ] {
                assert!(node_protected(
                    &method.parse().unwrap(),
                    &format!("/api/{version}/changefeeds{path}"),
                    classic,
                ));
            }
        }
        for path in [
            "/api/v2/status",
            "/status",
            "/api/v2/health",
            "/api/v2/captures",
            "/api/v2/changefeeds",
            "/api/v2/changefeeds/f",
            "/api/v2/changefeeds/f/tables",
            "/api/v2/changefeeds/f/get_dispatcher_count",
            "/api/v2/processors",
            "/api/v1/changefeeds/f/status",
            "/api/v2/unsafe/unknown",
            "/api/v2/changefeedsx/f",
        ] {
            assert!(!node_protected(&Method::GET, path, classic), "{path}");
        }
        assert!(!node_protected(
            &Method::POST,
            "/api/v2/owner/resign",
            classic
        ));
        assert!(!node_protected(&Method::POST, "/api/v2/tso", classic));
    }

    #[test]
    fn nextgen_delegates_stored_identity_routes_to_the_owner_router() {
        let nextgen = crate::kernel::Kind::Nextgen;
        for version in ["v2", "rust"] {
            let feed = format!("/api/{version}/changefeeds/f");
            assert!(!node_protected(&Method::DELETE, &feed, nextgen));
            assert!(!node_protected(
                &Method::POST,
                &format!("{feed}/pause"),
                nextgen
            ));
            assert!(node_protected(&Method::PUT, &feed, nextgen));
            assert!(node_protected(
                &Method::POST,
                &format!("{feed}/resume"),
                nextgen
            ));
        }
        assert!(!node_protected(
            &Method::GET,
            "/api/v2/changefeeds/f/status",
            nextgen
        ));
        assert!(!node_protected(
            &Method::GET,
            "/api/v2/changefeeds/f",
            nextgen
        ));
        assert!(node_protected(
            &Method::GET,
            "/api/v2/changefeeds/f/synced",
            nextgen
        ));
        assert!(node_protected(
            &Method::DELETE,
            "/api/v1/changefeeds/f",
            nextgen
        ));
    }

    #[test]
    fn persisted_topology_uses_only_the_exact_numeric_scope() {
        let now = 100_000_000_000_u128;
        let rows = [
            ("/keyspaces/tidb/1/topology/tidb/", "scope:4000"),
            ("/keyspaces/tidb/12/topology/tidb/", "namesake:4001"),
            ("/keyspaces/tidb/0/topology/tidb/", "zero:4002"),
            ("/topology/tidb/", "classic:4003"),
        ]
        .into_iter()
        .flat_map(|(prefix, address)| {
            [("info", "{}".to_owned()), ("ttl", now.to_string())].map(move |(kind, value)| {
                KeyValue {
                    key: format!("{prefix}{address}/{kind}").into_bytes(),
                    value: value.into_bytes(),
                    ..Default::default()
                }
            })
        })
        .collect::<Vec<_>>();
        assert_eq!(
            topology_at(&rows, now, "/keyspaces/tidb/1/topology/tidb/"),
            vec![("scope".into(), 4000)]
        );
        assert_eq!(
            topology_at(&rows, now, "/keyspaces/tidb/0/topology/tidb/"),
            vec![("zero".into(), 4002)]
        );
        assert!(topology_at(&rows, now, "/keyspaces/tidb/16777214/topology/tidb/").is_empty());
    }

    #[test]
    fn topology_requires_live_ttl_and_preserves_tcp_addresses() {
        let now = 100_000_000_000_u128;
        let kv = |key: &str, value: &str| KeyValue {
            key: key.as_bytes().to_vec(),
            value: value.as_bytes().to_vec(),
            ..Default::default()
        };
        let rows = vec![
            kv("/topology/tidb/127.0.0.1:4000/info", "{}"),
            kv("/topology/tidb/127.0.0.1:4000/ttl", "55000000000"),
            kv("/topology/tidb/HOST:80/info", "{}"),
            kv("/topology/tidb/HOST:80/ttl", "110000000000"),
            kv("/topology/tidb/[::1]:4001/info", "{}"),
            kv("/topology/tidb/[::1]:4001/ttl", "100000000000"),
            kv("/topology/tidb/stale:4002/info", "{}"),
            kv("/topology/tidb/stale:4002/ttl", "54999999999"),
            kv("/topology/tidb/missing:4003/info", "{}"),
            kv("/topology/tidb/ghost:4004/ttl", "100000000000"),
            kv("/topology/tidb/bad:70000/info", "{}"),
            kv("/topology/tidb/bad:70000/ttl", "100000000000"),
            kv("/topology/tidb/invalid:4005/info", "{}"),
            kv("/topology/tidb/invalid:4005/ttl", "not-a-time"),
            kv("/other/127.0.0.1:4006/info", "{}"),
            kv("/other/127.0.0.1:4006/ttl", "100000000000"),
        ];
        assert_eq!(
            topology(&rows, now),
            vec![
                ("127.0.0.1".into(), 4000),
                ("HOST".into(), 80),
                ("::1".into(), 4001)
            ]
        );
    }
}
