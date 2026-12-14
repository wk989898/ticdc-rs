use crate::config_binding;
use crate::etcdserverpb::{kv_client::KvClient, RangeRequest};
use anyhow::{ensure, Context, Result};
#[cfg(test)]
include!("inline_tests.rs");
use tonic::transport::Channel;
const BASE: &[u8] = b"/tidb/cdc/";
#[cfg(test)]
include!("inline_tests_2.rs");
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
    // Go decodes the complete capture list before selecting its owner.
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
        let uri = crate::go_uri::Uri::parse(endpoint)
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
mod tests;

#[cfg(test)]
mod cli_pd_test;
