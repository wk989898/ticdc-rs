use crate::config_binding;
use crate::etcdserverpb::{kv_client::KvClient, RangeRequest};
use anyhow::{ensure, Context, Result};
#[cfg(test)]
use serde_json::Value;
use tonic::transport::Channel;
const BASE: &[u8] = b"/tidb/cdc/";
#[cfg(test)]
const OWNER: &[u8] = b"/tidb/cdc/default/__cdc_meta__/owner";
#[cfg(test)]
const CAPTURES: &[u8] = b"/tidb/cdc/default/__cdc_meta__/capture";
pub(crate) fn prefix_end(key: &[u8]) -> Vec<u8> {
    let mut end = key.to_vec();
    while let Some(last) = end.pop() {
        if last != 255 {
            end.push(last + 1);
            return end;
        }
    }
    vec![0]
}
fn prefix(key: &[u8]) -> RangeRequest {
    RangeRequest {
        key: key.to_vec(),
        range_end: prefix_end(key),
        ..Default::default()
    }
}
fn allowed_cluster(key: &[u8]) -> bool {
    [
        "default",
        "__backup__",
        "owner",
        "capture",
        "task",
        "changefeed",
        "job",
        "meta",
    ]
    .into_iter()
    .any(|cluster| {
        let mut path = BASE.to_vec();
        path.extend_from_slice(cluster.as_bytes());
        key == path
            || key
                .strip_prefix(path.as_slice())
                .is_some_and(|tail| tail.starts_with(b"/"))
    })
}
async fn discover(client: &mut KvClient<Channel>) -> Result<String> {
    let mut request = prefix(BASE);
    request.keys_only = true;
    let clusters = client.range(request).await?.into_inner();
    ensure!(
        clusters.kvs.iter().all(|kv| allowed_cluster(&kv.key)),
        "[CDC:ErrMultipleCDCClustersExist]multiple TiCDC clusters exist; specify --server"
    );
    let (owner, captures) = members(client, "default").await?;
    captures
        .into_iter()
        .find(|info| info["id"].as_str().unwrap().as_bytes() == owner)
        .map(|info| info["address"].as_str().unwrap().to_owned())
        .context("no capture is found")
}
pub(crate) async fn members(
    client: &mut KvClient<Channel>,
    cluster: &str,
) -> Result<(Vec<u8>, Vec<serde_json::Value>)> {
    let mut request = prefix(format!("/tidb/cdc/{cluster}/__cdc_meta__/owner").as_bytes());
    request.sort_order = 1;
    request.sort_target = 2;
    request.limit = 1;
    let owner = client
        .range(request)
        .await?
        .into_inner()
        .kvs
        .into_iter()
        .next()
        .context("election: no leader")?
        .value;
    let captures = client
        .range(prefix(
            format!("/tidb/cdc/{cluster}/__cdc_meta__/capture").as_bytes(),
        ))
        .await?
        .into_inner();
    // TiCDC decodes the complete capture list before selecting its owner.
    let captures = captures
        .kvs
        .into_iter()
        .map(|kv| -> Result<_> {
            let value = config_binding::bind_capture(&kv.value)?;
            Ok(value)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((owner, captures))
}
// Native CLI factories validate the supplied URLs before creating PD clients.
// Internal discovery also accepts bare addresses and keeps that separate policy.
pub(crate) fn validate_cli_pd(pd: &str, tls_enabled: bool) -> Result<()> {
    const INVALID: &str = "[CDC:ErrInvalidServerOption]invalid server option: ";
    ensure!(
        !pd.is_empty(),
        "{INVALID}Empty PD address. Please use --pd to specify PD cluster addresses"
    );
    for endpoint in pd.split(',') {
        let uri = crate::compat::uri::Uri::parse(endpoint)
            .map_err(|error| anyhow::anyhow!("{INVALID}parse PD endpoint: {error}"))?;
        ensure!(
            matches!(uri.scheme.as_str(), "http" | "https") && !uri.host.is_empty(),
            "{INVALID}PD endpoint should be a valid http or https URL"
        );
        if tls_enabled {
            ensure!(
                uri.scheme == "https",
                "{INVALID}PD endpoint scheme should be https"
            );
        } else {
            ensure!(
                uri.scheme != "https",
                "{INVALID}PD endpoint scheme is https, please provide certificate"
            );
        }
    }
    Ok(())
}

pub(crate) fn endpoints(pd: &str, tls: &crate::tls::Transport) -> Result<Vec<String>> {
    ensure!(!pd.is_empty(), "[CDC:ErrInvalidServerOption]Empty PD address. Please use --pd to specify PD cluster addresses");
    let values = pd
        .split(',')
        .map(|value| {
            if value.contains("://") {
                value.to_owned()
            } else {
                tls.uri(value, "")
            }
        })
        .collect::<Vec<_>>();
    for value in &values {
        let endpoint = reqwest::Url::parse(value)?;
        ensure!(
            matches!(endpoint.scheme(), "http" | "https") && endpoint.host_str().is_some(),
            "PD discovery requires an http or https endpoint"
        );
    }
    Ok(values)
}
pub(crate) async fn connect_with(
    pd: &str,
    tls: crate::tls::Transport,
) -> Result<(crate::source::Pd, KvClient<Channel>)> {
    let mut last = None;
    for endpoint in endpoints(pd, &tls)? {
        let result: Result<_> = async {
            let pd = crate::source::Pd::connect_with(&endpoint, tls.clone()).await?;
            let channel = pd.etcd_channel();
            Ok((
                pd,
                KvClient::new(channel).max_decoding_message_size(64 << 20),
            ))
        }
        .await;
        match result {
            Ok(value) => return Ok(value),
            Err(error) => last = Some(error),
        }
    }
    Err(last.context("no PD endpoint")?)
}
pub(crate) async fn server_with(pd: &str, tls: crate::tls::Transport) -> Result<String> {
    let (_, mut client) = connect_with(pd, tls).await?;
    // A semantic discovery failure must not be hidden by trying another PD.
    discover(&mut client).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::etcdserverpb::{
        kv_server::{Kv, KvServer},
        RangeResponse,
    };
    use crate::mvccpb::KeyValue;
    use std::sync::{Arc, Mutex};
    use tokio::{net::TcpListener, sync::mpsc, task::JoinHandle};
    use tokio_stream::wrappers::ReceiverStream;
    use tonic::{Request, Response, Status};
    #[test]
    fn bare_pd_addresses_infer_transport_without_rewriting_explicit_proxy_urls() {
        let plain = crate::tls::Transport::default();
        assert_eq!(
            endpoints(
                "127.0.0.1:2379,pd.local:2379,[::1]:2379,https://pd.local:443/proxy",
                &plain
            )
            .unwrap(),
            [
                "http://127.0.0.1:2379",
                "http://pd.local:2379",
                "http://[::1]:2379",
                "https://pd.local:443/proxy"
            ]
        );
        let certs = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/integration_tests/_certificates");
        let secure = crate::tls::Transport::new(
            crate::tls::Spec {
                ca: certs.join("ca.pem").display().to_string(),
                cert: certs.join("client.pem").display().to_string(),
                key: certs.join("client-key.pem").display().to_string(),
                ..Default::default()
            },
            false,
        )
        .unwrap();
        assert_eq!(
            endpoints("pd.local:2379,https://pd.local:443/proxy", &secure).unwrap(),
            ["https://pd.local:2379", "https://pd.local:443/proxy"]
        );
        for input in ["", "pd.local:2379,", "ftp://pd.local:2379", "http://"] {
            assert!(endpoints(input, &plain).is_err(), "{input}");
        }
    }
    #[derive(Clone)]
    struct Node {
        values: Arc<Vec<Vec<KeyValue>>>,
        requests: Arc<Mutex<Vec<RangeRequest>>>,
    }
    #[tonic::async_trait]
    impl Kv for Node {
        async fn txn(
            &self,
            _: tonic::Request<crate::etcdserverpb::TxnRequest>,
        ) -> std::result::Result<tonic::Response<crate::etcdserverpb::TxnResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("read-only fixture"))
        }

        async fn range(
            &self,
            request: Request<RangeRequest>,
        ) -> std::result::Result<Response<RangeResponse>, Status> {
            let mut requests = self.requests.lock().unwrap();
            let step = requests.len();
            requests.push(request.into_inner());
            Ok(Response::new(RangeResponse {
                header: None,
                kvs: self.values.get(step).cloned().unwrap_or_default(),
            }))
        }
    }
    struct Fixture {
        node: Node,
        client: KvClient<Channel>,
        tasks: Vec<JoinHandle<()>>,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            for task in &self.tasks {
                task.abort();
            }
        }
    }
    async fn fixture(values: Vec<Vec<KeyValue>>) -> Fixture {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let node = Node {
            values: Arc::new(values),
            requests: Arc::new(Mutex::new(vec![])),
        };
        let (sender, receiver) = mpsc::channel(8);
        let accept = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                if sender.send(Ok::<_, std::io::Error>(stream)).await.is_err() {
                    break;
                }
            }
        });
        let service = node.clone();
        let rpc = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(KvServer::new(service))
                .serve_with_incoming(ReceiverStream::new(receiver))
                .await
                .unwrap()
        });
        let client = KvClient::connect(format!("http://{address}"))
            .await
            .unwrap();
        Fixture {
            node,
            client,
            tasks: vec![accept, rpc],
        }
    }
    fn kv(key: &[u8], value: &[u8]) -> KeyValue {
        KeyValue {
            key: key.to_vec(),
            value: value.to_vec(),
            ..Default::default()
        }
    }
    fn captures() -> Vec<KeyValue> {
        vec![
            kv(b"a", br#"{"id":"a","address":"127.0.0.1:8300"}"#),
            kv(b"b", br#"{"id":"b","address":"127.0.0.1:8301"}"#),
        ]
    }
    #[test]
    fn native_capture_binding_fixture() {
        let cases: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/capture-binding-native.json"
        ))
        .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 317);
        for case in cases.as_array().unwrap() {
            let raw = if let Some(hex) = case["raw_hex"].as_str() {
                (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                    .collect::<Vec<_>>()
            } else {
                case["raw"].as_str().unwrap().as_bytes().to_vec()
            };
            let value = config_binding::bind_capture(&raw);
            if case["error"].is_string() {
                assert!(value.is_err(), "{case}: {value:?}");
            } else {
                assert_eq!(value.unwrap(), case["bound"], "{case}");
            }
        }
    }
    #[test]
    fn native_cluster_prefix_fixture() {
        let values: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/discovery-prefix-native.json"
        ))
        .unwrap();
        assert_eq!(values.as_array().unwrap().len(), 70);
        for case in values.as_array().unwrap() {
            let accepted = case["keys"]
                .as_array()
                .unwrap()
                .iter()
                .all(|key| allowed_cluster(key.as_str().unwrap().as_bytes()));
            assert_eq!(accepted, case["accepted"].as_bool().unwrap(), "{case}");
        }
    }
    #[test]
    fn prefix_boundaries() {
        for root in [
            "default",
            "__backup__",
            "owner",
            "capture",
            "task",
            "changefeed",
            "job",
            "meta",
        ] {
            assert!(allowed_cluster(format!("/tidb/cdc/{root}").as_bytes()));
            assert!(allowed_cluster(
                format!("/tidb/cdc/{root}/child").as_bytes()
            ));
            assert!(!allowed_cluster(
                format!("/tidb/cdc/{root}-index/child").as_bytes()
            ));
        }
        assert_eq!(prefix_end(b"/foo"), b"/fop");
        assert_eq!(prefix_end(&[1, 255]), [2]);
        assert_eq!(prefix_end(&[255]), [0]);
    }
    #[tokio::test]
    async fn native_owner_range_contract_and_capture_lookup() {
        let mut f = fixture(vec![
            vec![kv(b"/tidb/cdc/default/foo", b"")],
            vec![kv(b"owner/z", b"b")],
            captures(),
        ])
        .await;
        assert_eq!(discover(&mut f.client).await.unwrap(), "127.0.0.1:8301");
        let requests = f.node.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert!(requests[0].keys_only && !requests[0].serializable);
        assert_eq!(
            (
                requests[1].sort_order,
                requests[1].sort_target,
                requests[1].limit
            ),
            (1, 2, 1)
        );
        for (request, key) in requests.iter().zip([BASE, OWNER, CAPTURES]) {
            assert_eq!(request.key, key);
            assert_eq!(request.range_end, prefix_end(key));
        }
    }
    #[tokio::test]
    async fn missing_owner_and_ambiguous_cluster_stop_before_capture_lookup() {
        let mut f = fixture(vec![vec![], vec![]]).await;
        assert!(discover(&mut f.client)
            .await
            .unwrap_err()
            .to_string()
            .contains("no leader"));
        assert_eq!(f.node.requests.lock().unwrap().len(), 2);
        let mut f = fixture(vec![vec![kv(b"/tidb/cdc/default-index/x", b"")]]).await;
        assert!(discover(&mut f.client)
            .await
            .unwrap_err()
            .to_string()
            .contains("ErrMultipleCDCClustersExist"));
        assert_eq!(f.node.requests.lock().unwrap().len(), 1);
    }
    #[tokio::test]
    async fn capture_errors_are_not_hidden_by_an_earlier_owner_match() {
        let mut values = captures();
        values.push(kv(b"corrupt", b"{"));
        let mut f = fixture(vec![vec![], vec![kv(b"owner", b"a")], values]).await;
        assert!(discover(&mut f.client).await.is_err());
        let mut f = fixture(vec![vec![], vec![kv(b"owner", b"missing")], captures()]).await;
        assert!(discover(&mut f.client)
            .await
            .unwrap_err()
            .to_string()
            .contains("no capture"));
    }
}

#[cfg(test)]
mod cli_pd_test {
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
    fn native_pd_url_and_tls_policy_matches_reference() {
        let rows: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/pd-endpoint-native.json"
        ))
        .unwrap();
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
}
