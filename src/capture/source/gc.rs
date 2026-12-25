//! Scoped GC contracts from PD client 6f57b959b168. Classic RPCs stay unchanged.
use super::{check, pdpb, PdClient};
use anyhow::{ensure, Context, Result};
use prost::Message;
use tonic::{transport::Channel, Request};

#[derive(Clone)]
pub(super) struct Client {
    inner: tonic::client::Grpc<Channel>,
    discovery: PdClient<Channel>,
}
pub(super) fn scope(id: u32) -> Option<pdpb::KeyspaceScope> {
    Some(pdpb::KeyspaceScope {
        keyspace: Some(pdpb::keyspace_scope::Keyspace::KeyspaceId(id)),
    })
}
fn header(cluster: u64) -> Option<pdpb::RequestHeader> {
    Some(pdpb::RequestHeader {
        cluster_id: cluster,
    })
}
impl Client {
    pub(super) fn new(channel: Channel) -> Self {
        Self {
            discovery: PdClient::new(channel.clone()),
            inner: tonic::client::Grpc::new(channel).max_decoding_message_size(64 << 20),
        }
    }
    // The existing PD projection deliberately exposes only its old service
    // methods. Typed unary calls add GC APIs without changing every Classic
    // server fixture or the legacy service's streaming trait contracts.
    async fn call<Q, S>(&mut self, cluster: u64, value: Q, path: &'static str) -> Result<S>
    where
        Q: Message + Default + Send + Sync + 'static,
        S: Message + Default + Send + Sync + 'static,
    {
        let members = self
            .discovery
            .get_members(pdpb::GetMembersRequest {
                header: header(cluster),
            })
            .await?
            .into_inner();
        ensure!(
            check(members.header)? == cluster,
            "PD GC discovery cluster mismatch"
        );
        let leader = members.leader.context("PD GC has no leader")?;
        let leader = leader
            .client_urls
            .first()
            .context("PD GC leader has no URL")?;
        let mut request = Request::new(value);
        request
            .metadata_mut()
            .insert("pd-forwarded-host", leader.parse()?);
        self.inner.ready().await?;
        Ok(self
            .inner
            .unary(
                request,
                tonic::codegen::http::uri::PathAndQuery::from_static(path),
                tonic::codec::ProstCodec::default(),
            )
            .await?
            .into_inner())
    }
    pub(super) async fn state(
        &mut self,
        cluster: u64,
        id: u32,
        barriers: bool,
    ) -> Result<pdpb::GcState> {
        let response: pdpb::GetGcStateResponse = self
            .call(
                cluster,
                pdpb::GetGcStateRequest {
                    header: header(cluster),
                    keyspace_scope: scope(id),
                    exclude_gc_barriers: !barriers,
                },
                "/pdpb.PD/GetGCState",
            )
            .await?;
        ensure!(
            check(response.header)? == cluster,
            "PD GC state cluster mismatch"
        );
        let state = response.gc_state.context("missing PD GC state")?;
        let actual = state
            .keyspace_scope
            .as_ref()
            .and_then(|scope| scope.keyspace.as_ref());
        ensure!(
            matches!(actual, Some(pdpb::keyspace_scope::Keyspace::KeyspaceId(actual)) if *actual==id || (!state.is_keyspace_level_gc && *actual==u32::MAX)),
            "PD GC state belongs to another keyspace"
        );
        Ok(state)
    }
    pub(super) async fn set(
        &mut self,
        cluster: u64,
        id: u32,
        service: &str,
        ttl: i64,
        point: u64,
    ) -> Result<()> {
        let response: pdpb::SetGcBarrierResponse = self
            .call(
                cluster,
                pdpb::SetGcBarrierRequest {
                    header: header(cluster),
                    keyspace_scope: scope(id),
                    barrier_id: service.into(),
                    barrier_ts: point,
                    ttl_seconds: ttl,
                },
                "/pdpb.PD/SetGCBarrier",
            )
            .await?;
        ensure!(
            check(response.header)? == cluster,
            "PD GC set cluster mismatch"
        );
        let barrier = response
            .new_barrier_info
            .context("missing PD GC barrier result")?;
        ensure!(
            barrier.barrier_id == service && barrier.barrier_ts == point,
            "PD GC returned another barrier"
        );
        Ok(())
    }
    pub(super) async fn delete(&mut self, cluster: u64, id: u32, service: &str) -> Result<()> {
        let response: pdpb::DeleteGcBarrierResponse = self
            .call(
                cluster,
                pdpb::DeleteGcBarrierRequest {
                    header: header(cluster),
                    keyspace_scope: scope(id),
                    barrier_id: service.into(),
                },
                "/pdpb.PD/DeleteGCBarrier",
            )
            .await?;
        ensure!(
            check(response.header)? == cluster,
            "PD GC delete cluster mismatch"
        );
        ensure!(
            response
                .deleted_barrier_info
                .is_none_or(|barrier| barrier.barrier_id == service),
            "PD GC deleted another barrier"
        );
        Ok(())
    }
    pub(super) async fn legacy(
        &mut self,
        cluster: u64,
        id: u32,
        service: &str,
        ttl: i64,
        point: u64,
    ) -> Result<u64> {
        let response: pdpb::UpdateServiceSafePointV2Response = self
            .call(
                cluster,
                pdpb::UpdateServiceSafePointV2Request {
                    header: header(cluster),
                    keyspace: Some(
                        pdpb::update_service_safe_point_v2_request::Keyspace::KeyspaceId(id),
                    ),
                    service_id: service.as_bytes().to_vec(),
                    safe_point: point,
                    ttl,
                },
                "/pdpb.PD/UpdateServiceSafePointV2",
            )
            .await?;
        ensure!(
            check(response.header)? == cluster,
            "PD GC legacy cluster mismatch"
        );
        Ok(response.min_safe_point)
    }
}

impl super::Pd {
    pub(super) fn gc_feed(&self, feed: &str) -> String {
        self.codec()
            .id()
            .map_or_else(|| feed.into(), |id| format!("keyspace:{id}:{feed}"))
    }
    pub(super) async fn service_point(
        &mut self,
        service: &str,
        ttl: i64,
        point: u64,
    ) -> Result<u64> {
        if let Some(id) = self.codec().id() {
            if self.gc_legacy {
                return self
                    .gc_client
                    .legacy(
                        self.cluster_id,
                        id,
                        service,
                        if ttl > 0 { ttl } else { -1 },
                        if ttl > 0 { point } else { 0 },
                    )
                    .await;
            }
            if ttl > 0 {
                self.gc_client
                    .set(self.cluster_id, id, service, ttl, point)
                    .await?;
            } else {
                self.gc_client.delete(self.cluster_id, id, service).await?;
            }
            return Ok(self
                .gc_client
                .state(self.cluster_id, id, false)
                .await?
                .txn_safe_point);
        }
        let request = self
            .forward(pdpb::UpdateServiceGcSafePointRequest {
                header: self.header(),
                service_id: service.as_bytes().to_vec(),
                ttl,
                safe_point: point,
            })
            .await?;
        let response = self
            .client
            .update_service_gc_safe_point(request)
            .await?
            .into_inner();
        ensure!(
            check(response.header)? == self.cluster_id,
            "PD GC cluster mismatch"
        );
        Ok(response.min_safe_point)
    }
    pub(super) async fn service_points(&mut self) -> Result<Vec<String>> {
        if let Some(id) = self.codec().id() {
            return Ok(self
                .gc_client
                .state(self.cluster_id, id, true)
                .await?
                .gc_barriers
                .into_iter()
                .map(|barrier| barrier.barrier_id)
                .collect());
        }
        let mut endpoint = reqwest::Url::parse(&self.url)?;
        endpoint.set_path("/pd/api/v1/gc/safepoint");
        endpoint.set_query(None);
        #[derive(serde::Deserialize)]
        struct Point {
            service_id: String,
        }
        #[derive(serde::Deserialize)]
        struct Points {
            service_gc_safe_points: Vec<Point>,
        }
        let points: Points = self
            .tls
            .http()
            .timeout(std::time::Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .build()?
            .get(endpoint)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(points
            .service_gc_safe_points
            .into_iter()
            .map(|point| point.service_id)
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn actual_go_gc_wire_projection_matches_modern_and_legacy_requests() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/keyspace-gc-native.json"
        ))
        .unwrap();
        let rows = fixture["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 42);
        for row in rows {
            let id = row["id"].as_u64().unwrap() as u32;
            let bytes = match row["kind"].as_str().unwrap() {
                "get_state" | "list_barriers" => pdpb::GetGcStateRequest {
                    header: header(42),
                    keyspace_scope: scope(id),
                    exclude_gc_barriers: row["kind"] == "get_state",
                }
                .encode_to_vec(),
                "set_barrier" => pdpb::SetGcBarrierRequest {
                    header: header(42),
                    keyspace_scope: scope(id),
                    barrier_id: "owned".into(),
                    barrier_ts: 99,
                    ttl_seconds: 3600,
                }
                .encode_to_vec(),
                "delete_barrier" => pdpb::DeleteGcBarrierRequest {
                    header: header(42),
                    keyspace_scope: scope(id),
                    barrier_id: "owned".into(),
                }
                .encode_to_vec(),
                "legacy_set" => pdpb::UpdateServiceSafePointV2Request {
                    header: header(42),
                    keyspace: Some(
                        pdpb::update_service_safe_point_v2_request::Keyspace::KeyspaceId(id),
                    ),
                    service_id: b"owned".to_vec(),
                    safe_point: 99,
                    ttl: 3600,
                }
                .encode_to_vec(),
                "legacy_min" => pdpb::UpdateServiceSafePointV2Request {
                    header: header(42),
                    keyspace: Some(
                        pdpb::update_service_safe_point_v2_request::Keyspace::KeyspaceId(id),
                    ),
                    service_id: b"_reserved_get_min_ssp".to_vec(),
                    safe_point: 0,
                    ttl: 1,
                }
                .encode_to_vec(),
                "legacy_delete" => pdpb::UpdateServiceSafePointV2Request {
                    header: header(42),
                    keyspace: Some(
                        pdpb::update_service_safe_point_v2_request::Keyspace::KeyspaceId(id),
                    ),
                    service_id: b"owned".to_vec(),
                    safe_point: 0,
                    ttl: -1,
                }
                .encode_to_vec(),
                other => panic!("unknown GC oracle row {other}"),
            };
            let hex = row["bytes"].as_str().unwrap();
            let expected = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect::<Vec<_>>();
            // Field order is not part of the protobuf wire contract. Go's
            // gogo generator emits the oneof last; Prost sorts by tag.
            // Decode the actual Go bytes, preserving every projected field
            // and oneof presence, before comparing canonical encodings.
            let expected = match row["kind"].as_str().unwrap() {
                "get_state" | "list_barriers" => {
                    pdpb::GetGcStateRequest::decode(expected.as_slice())
                        .unwrap()
                        .encode_to_vec()
                }
                "set_barrier" => pdpb::SetGcBarrierRequest::decode(expected.as_slice())
                    .unwrap()
                    .encode_to_vec(),
                "delete_barrier" => pdpb::DeleteGcBarrierRequest::decode(expected.as_slice())
                    .unwrap()
                    .encode_to_vec(),
                _ => pdpb::UpdateServiceSafePointV2Request::decode(expected.as_slice())
                    .unwrap()
                    .encode_to_vec(),
            };
            assert_eq!(bytes, expected, "{row}");
        }
    }
}
