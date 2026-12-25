//! Native unsafe management commands. Reset also invalidates Rust's local
//! manifest cache without deleting the retained data-directory evidence.
use super::*;
use crate::etcdserverpb::{
    kv_client::KvClient, lease_client::LeaseClient, request_op, DeleteRangeRequest,
    LeaseRevokeRequest, PutRequest, RangeRequest, RequestOp, TxnRequest,
};
use tonic::transport::Channel;

fn prefix(key: &[u8]) -> RangeRequest {
    RangeRequest {
        key: key.to_vec(),
        range_end: crate::discovery::prefix_end(key),
        ..Default::default()
    }
}
fn reset_key(cluster: &str, source: u64) -> Vec<u8> {
    format!("/tidb/ticdc-rs-reset/{cluster}/{source}").into_bytes()
}
pub(super) async fn was_reset(
    client: &mut KvClient<Channel>,
    cluster: &str,
    source: u64,
) -> Result<bool> {
    Ok(!client
        .range(RangeRequest {
            key: reset_key(cluster, source),
            ..Default::default()
        })
        .await?
        .into_inner()
        .kvs
        .is_empty())
}
pub(super) fn router(state: Observation) -> Router<Shared> {
    Router::new()
        .route("/api/v2/unsafe/metadata", get(metadata))
        .route("/api/v2/unsafe/resolve_lock", post(resolve_lock))
        .route(
            "/api/v2/unsafe/service_gc_safepoint",
            axum::routing::delete(delete_gc),
        )
        .with_state(state)
}
async fn metadata(
    State(state): State<Observation>,
    selected: api_scope::Selected,
) -> std::result::Result<Json<Value>, ApiError> {
    let mut state = selected.bind_observation(state);
    state.check()?;
    let values = state
        .etcd
        .range(prefix(
            format!("/tidb/cdc/{}/", state.cluster_id).as_bytes(),
        ))
        .await
        .map_err(anyhow::Error::from)?
        .into_inner()
        .kvs;
    Ok(Json(json!(values
        .into_iter()
        .map(|kv| metadata_entry(&kv.key, &kv.value))
        .collect::<Vec<_>>())))
}
fn metadata_entry(key: &[u8], value: &[u8]) -> Value {
    fn decode_lossy(mut raw: &[u8]) -> String {
        let mut result = String::new();
        loop {
            match std::str::from_utf8(raw) {
                Ok(valid) => {
                    result.push_str(valid);
                    break;
                }
                Err(error) => {
                    let valid = error.valid_up_to();
                    result.push_str(std::str::from_utf8(&raw[..valid]).unwrap());
                    result.push('\u{fffd}');
                    raw = &raw[valid + 1..];
                }
            }
        }
        result
    }
    let mut fields = serde_json::Map::new();
    if !key.is_empty() {
        fields.insert("key".into(), json!(decode_lossy(key)));
    }
    if !value.is_empty() {
        let text = if key
            .windows(b"/changefeed/info/".len())
            .any(|w| w == b"/changefeed/info/")
        {
            match serde_json::from_slice::<Value>(value) {
                Ok(mut info) if info.is_object() => {
                    if let Some(uri) = info["sink-uri"].as_str() {
                        info["sink-uri"] = json!(crate::native_create::mask(uri));
                    }
                    if let Some(config) = info.get_mut("config") {
                        crate::native_create::redact_config(config, true);
                    }
                    info.to_string()
                }
                _ => "******".to_owned(),
            }
        } else {
            decode_lossy(value)
        };
        fields.insert("value".into(), json!(text));
    }
    Value::Object(fields)
}
async fn scopes(
    client: &mut KvClient<Channel>,
    cluster: &str,
    source: u64,
) -> Result<(u64, BTreeSet<String>)> {
    let response = client
        .range(prefix(
            format!("/tidb/ticdc-rs/{cluster}/manifest/").as_bytes(),
        ))
        .await?
        .into_inner();
    let group = response.header.context("missing etcd header")?.cluster_id;
    let mut controllers = BTreeSet::new();
    for kv in response.kvs {
        let manifest: Manifest = serde_json::from_slice(&kv.value)
            .context("invalid stored manifest during unsafe GC cleanup")?;
        ensure!(
            manifest.binding.cdc_cluster_id == cluster && manifest.binding.cluster_id == source,
            "unsafe GC scope does not match source cluster"
        );
        validate_id(&manifest.controller_id)?;
        controllers.insert(manifest.controller_id);
    }
    Ok((group, controllers))
}
fn selected_service(
    service: &str,
    source: u64,
    group: u64,
    controllers: &BTreeSet<String>,
) -> bool {
    let Some((feed, fence)) = crate::gc_scope::Fence::parse(service) else {
        return false;
    };
    fence.group == group
        && controllers.iter().any(|controller| {
            feed.starts_with(&format!("{source}:managed:{controller}:"))
                || feed.starts_with(&format!("{source}:creating:{controller}:"))
        })
}
async fn cleanup_gc(
    pd: &mut Pd,
    cluster: &str,
    group: u64,
    controllers: &BTreeSet<String>,
) -> Result<()> {
    if let Some(id) = pd.codec().id() {
        return pd
            .delete_service(&format!(
                "{}:keyspace:{id}",
                crate::source::gc_compat::service(cluster, group)
            ))
            .await;
    }
    let endpoint = pd.http_url("/pd/api/v1/gc/safepoint").await?;
    let points: Value = pd
        .tls
        .http()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()?
        .get(endpoint)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let points = points["service_gc_safe_points"]
        .as_array()
        .context("missing PD service GC points")?;
    for point in points {
        let service = point["service_id"]
            .as_str()
            .context("missing PD service ID")?;
        if selected_service(service, pd.cluster_id, group, controllers) {
            pd.delete_service(service).await?;
        }
    }
    pd.delete_service(&format!("ticdc-{cluster}-{group}")).await
}
async fn delete_gc(
    State(state): State<Observation>,
    selected: api_scope::Selected,
    input: Bytes,
) -> std::result::Result<Json<Value>, ApiError> {
    let mut state = selected.bind_observation(state);
    state.check()?;
    crate::config_binding::bind_upstream(&input).map_err(|error| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("[CDC:ErrAPIInvalidParam]{error}"),
        )
    })?;
    let (group, controllers) =
        scopes(&mut state.etcd, &state.cluster_id, state.pd.cluster_id).await?;
    cleanup_gc(&mut state.pd, &state.cluster_id, group, &controllers).await?;
    Ok(Json(json!({})))
}
async fn resolve_lock(
    State(state): State<Observation>,
    selected: api_scope::Selected,
    input: Bytes,
) -> std::result::Result<Json<Value>, ApiError> {
    let state = selected.bind_observation(state);
    state.check()?;
    let value = crate::config_binding::bind_unsafe_lock(&input).map_err(|e| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("[CDC:ErrAPIInvalidParam]{e}"),
        )
    })?;
    crate::source::locks::resolve(
        state.pd,
        value["region_id"].as_u64().unwrap_or(0),
        value["ts"].as_u64().unwrap_or(0),
    )
    .await?;
    Ok(Json(json!({})))
}
async fn reset(pd_endpoints: &str, cluster: &str, tls: crate::tls::Transport) -> Result<()> {
    ensure!(
        crate::server_options::cluster_id_valid(cluster),
        "[CDC:ErrInvalidServerOption]bad cluster-id"
    );
    crate::discovery::validate_cli_pd(pd_endpoints, tls.cli_tls_enabled())?;
    let (mut pd, mut client) = crate::discovery::connect_with(pd_endpoints, tls).await?;
    let (group, controllers) = scopes(&mut client, cluster, pd.cluster_id).await?;
    let captures = client
        .range(prefix(
            format!("/tidb/cdc/{cluster}/__cdc_meta__/capture/").as_bytes(),
        ))
        .await?
        .into_inner();
    ensure!(
        captures.header.context("missing etcd header")?.cluster_id == group,
        "etcd cluster changed during reset"
    );
    let leases = captures
        .kvs
        .into_iter()
        .filter_map(|kv| (kv.lease != 0).then_some(kv.lease))
        .collect::<BTreeSet<_>>();
    let mut operations = vec![];
    for key in [
        format!("/tidb/cdc/{cluster}/"),
        format!("/tidb/ticdc-rs/{cluster}/"),
    ] {
        operations.push(RequestOp {
            request: Some(request_op::Request::RequestDeleteRange(
                DeleteRangeRequest {
                    key: key.as_bytes().to_vec(),
                    range_end: crate::discovery::prefix_end(key.as_bytes()),
                    ..Default::default()
                },
            )),
        });
    }
    operations.push(RequestOp {
        request: Some(request_op::Request::RequestPut(PutRequest {
            key: reset_key(cluster, pd.cluster_id),
            value: crate::redo::managed::unique_id()?.into_bytes(),
            ..Default::default()
        })),
    });
    let response = client
        .txn(TxnRequest {
            success: operations,
            ..Default::default()
        })
        .await?
        .into_inner();
    ensure!(
        response.succeeded
            && response
                .header
                .context("missing reset transaction header")?
                .cluster_id
                == group,
        "reset transaction failed"
    );
    // Revocation wakes capture fencing even when a watcher has not yet seen
    // the deleted keys. Never replay an uncertain reset transaction.
    let mut lease = LeaseClient::new(pd.etcd_channel());
    for id in leases {
        if let Err(error) = lease.lease_revoke(LeaseRevokeRequest { id }).await {
            if error.code() != tonic::Code::NotFound {
                return Err(error.into());
            }
        }
    }
    cleanup_gc(&mut pd, cluster, group, &controllers).await
}

pub(super) async fn command(args: &[String]) -> Result<()> {
    let action = args.first().context("missing unsafe command")?.as_str();
    ensure!(
        matches!(
            action,
            "reset" | "show-metadata" | "delete-service-gc-safepoint" | "resolve-lock"
        ),
        "unsupported unsafe command {action}"
    );
    let mut options = BTreeMap::new();
    let mut pending = args[1..].iter();
    while let Some(argument) = pending.next() {
        let (key, value) = argument
            .split_once('=')
            .map_or((argument.as_str(), None), |(key, value)| (key, Some(value)));
        let key = if key == "-k" { "--keyspace" } else { key };
        let allowed = matches!(
            key,
            "--server"
                | "--pd"
                | "--user"
                | "--password"
                | "--no-confirm"
                | "--ca"
                | "--cert"
                | "--key"
        ) || (action == "reset" && key == "--cluster-id")
            || (matches!(action, "delete-service-gc-safepoint" | "resolve-lock")
                && matches!(
                    key,
                    "--keyspace"
                        | "--upstream-pd"
                        | "--upstream-ca"
                        | "--upstream-cert"
                        | "--upstream-key"
                ))
            || (action == "resolve-lock" && matches!(key, "--region" | "--ts"));
        ensure!(allowed, "unsupported option {key} for {action}");
        let value = match value {
            Some(value) => value,
            None if key == "--no-confirm" => "true",
            None => pending.next().context("missing unsafe option value")?,
        };
        options.insert(key.to_owned(), value.to_owned());
    }
    if matches!(action, "reset" | "delete-service-gc-safepoint")
        && !cli_bool(options.get("--no-confirm").map_or("false", String::as_str))?
    {
        println!(
            "Confirm that you know what this command will do and use it at your own risk [Y/N]"
        );
        let mut input = String::new();
        std::io::stdin().read_line(&mut input)?;
        ensure!(input.trim().eq_ignore_ascii_case("y"), "abort meta command");
    }
    options.remove("--no-confirm");
    let tls = crate::tls::Transport::new(crate::tls::Spec::cli(&mut options), false)?;
    let credentials = crate::api_auth::Credentials::from_options(&mut options);
    let server = options.remove("--server").unwrap_or_default();
    let pd = options.remove("--pd").unwrap_or_default();
    ensure!(server.is_empty()||pd.is_empty(),"Parameter --pd is deprecated, please use parameter --server instead. These two parameters cannot be specified at the same time.");
    if action == "reset" {
        let cluster = options
            .remove("--cluster-id")
            .unwrap_or_else(|| "default".into());
        ensure!(options.is_empty(), "unsupported reset options");
        reset(&pd, &cluster, tls).await?;
        println!("reset and all metadata truncated in PD!");
        return Ok(());
    }
    let keyspace = options.remove("--keyspace").unwrap_or_default();
    let mut upstream = json!({"pd_addrs":options.remove("--upstream-pd").filter(|s|!s.is_empty()).map(|s|s.split(',').map(str::to_owned).collect::<Vec<_>>()),
        "ca_path":options.remove("--upstream-ca").unwrap_or_default(),"cert_path":options.remove("--upstream-cert").unwrap_or_default(),"key_path":options.remove("--upstream-key").unwrap_or_default()});
    let region = options.remove("--region");
    let ts = options.remove("--ts");
    ensure!(options.is_empty(), "unsupported unsafe options");
    let server = if !pd.is_empty() {
        crate::discovery::validate_cli_pd(&pd, tls.cli_tls_enabled())?;
        crate::discovery::server_with(&pd, tls.clone()).await?
    } else if server.is_empty() {
        "127.0.0.1:8300".into()
    } else {
        server
    };
    let mut endpoint = reqwest::Url::parse(&tls.uri(&server, ""))?;
    endpoint.set_query(None);
    let client = tls.http().timeout(Duration::from_secs(60)).build()?;
    let request = match action {
        "show-metadata" => {
            ensure!(
                region.is_none() && ts.is_none(),
                "region/ts require resolve-lock"
            );
            endpoint.set_path("/api/v2/unsafe/metadata");
            client.get(endpoint)
        }
        "delete-service-gc-safepoint" => {
            ensure!(
                region.is_none() && ts.is_none(),
                "region/ts require resolve-lock"
            );
            endpoint.set_path("/api/v2/unsafe/service_gc_safepoint");
            endpoint
                .query_pairs_mut()
                .append_pair("keyspace", &keyspace);
            client.delete(endpoint).json(&upstream)
        }
        "resolve-lock" => {
            let region = region
                .context("required flag region is not set")?
                .parse::<u64>()?;
            let mut ts = ts.map(|s| s.parse::<u64>()).transpose()?.unwrap_or(0);
            if ts == 0 {
                let mut clock = endpoint.clone();
                clock.set_path("/api/v2/tso");
                clock.set_query(None);
                let response = credentials
                    .apply(client.post(clock).json(&upstream))
                    .send()
                    .await?;
                let status = response.status();
                let value: Value = response.json().await?;
                ensure!(status.is_success(), "{value}");
                ts = value["timestamp"]
                    .as_u64()
                    .context("missing PD physical timestamp")?
                    .saturating_sub(60_000)
                    << 18;
            }
            upstream["region_id"] = json!(region);
            upstream["ts"] = json!(ts);
            endpoint.set_path("/api/v2/unsafe/resolve_lock");
            endpoint
                .query_pairs_mut()
                .append_pair("keyspace", &keyspace);
            client.post(endpoint).json(&upstream)
        }
        _ => unreachable!(),
    };
    let response = credentials.apply(request).send().await?;
    let status = response.status();
    let value: Value = response.json().await?;
    ensure!(
        status.is_success(),
        "{}",
        value["error_msg"]
            .as_str()
            .unwrap_or("unsafe request failed")
    );
    if action == "show-metadata" {
        let values = value.as_array().context("invalid metadata response")?;
        for kv in values {
            println!(
                "Key: {}, Value: {}",
                kv["key"].as_str().unwrap_or_default(),
                kv["value"].as_str().unwrap_or_default()
            );
        }
        println!("Show {} KVs", values.len());
    } else if action == "delete-service-gc-safepoint" {
        println!("CDC service GC safepoint truncated in PD!");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_metadata_omits_empty_fields_and_replaces_invalid_bytes() {
        use base64::{engine::general_purpose::STANDARD, Engine};
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/unsafe-native.json"))
                .unwrap();
        let cases = fixture["metadata"].as_array().unwrap();
        assert_eq!(cases.len(), 6);
        for case in cases {
            let key = STANDARD
                .decode(case["key_bytes"].as_str().unwrap())
                .unwrap();
            let value = STANDARD
                .decode(case["value_bytes"].as_str().unwrap())
                .unwrap();
            assert_eq!(metadata_entry(&key, &value), case["value"], "{case}");
        }
    }
    #[test]
    fn unsafe_gc_cleanup_does_not_cross_controller_source_or_etcd_group() {
        let controllers = BTreeSet::from(["controller".into()]);
        let fence = crate::gc_scope::Fence {
            group: 11,
            owner: 20,
            revision: 30,
        };
        for feed in [
            "1:managed:controller:feed",
            "1:managed:controller:feed/table/42",
            "1:managed:controller:feed:resuming:attempt",
            "1:creating:controller:feed:attempt",
        ] {
            assert!(selected_service(&fence.service(feed), 1, 11, &controllers));
        }
        for feed in [
            "2:managed:controller:feed",
            "1:managed:controller2:feed",
            "1:managed:other:feed",
            "1:creating:other:feed:attempt",
            "standalone",
        ] {
            assert!(!selected_service(&fence.service(feed), 1, 11, &controllers));
        }
        assert!(!selected_service(
            &fence.service("1:managed:controller:feed"),
            1,
            12,
            &controllers
        ));
        assert!(!selected_service(
            "ticdc-rs:1:managed:controller:feed",
            1,
            11,
            &controllers
        ));
    }
}
