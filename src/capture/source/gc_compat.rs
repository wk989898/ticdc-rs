//! Native aggregate service point, in addition to revision-fenced feed leases.
//! A durable ownership marker prevents adopting or deleting an unknown legacy
//! point. This fixed-name compatibility point never replaces the feed fences.
use super::*;
use serde::{Deserialize, Serialize};

pub(crate) const TTL: i64 = 24 * 60 * 60;
const TICK: Duration = Duration::from_secs(60);

pub(crate) fn service(cluster: &str, group: u64) -> String {
    format!("ticdc-{cluster}-{group}")
}

pub(crate) async fn interval() -> Duration {
    let name = "ticdc-rs/coordinator/InjectUpdateGCTickerInterval";
    match crate::failpoints::value(name).await {
        Some(value) => match value.as_u64().filter(|value| *value > 0) {
            Some(seconds) => {
                log::warn!("inject InjectUpdateGCTickerInterval seconds={seconds}");
                Duration::from_secs(seconds)
            }
            None => {
                log::warn!("invalid InjectUpdateGCTickerInterval; retain native 60s interval");
                TICK
            }
        },
        None => TICK,
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Binding {
    version: u32,
    source: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    keyspace: Option<super::keyspace::Identity>,
    group: u64,
    cluster: String,
    service: String,
}
pub(crate) struct Aggregate {
    binding: Binding,
    marker: crate::presence::ManifestStore,
    loaded: bool,
    owned: bool,
    published: bool,
    last: Option<tokio::time::Instant>,
    observed: Option<(u64, bool)>,
}
fn request(
    service: &str,
    checkpoint: Option<u64>,
    ttl: i64,
) -> Result<pdpb::UpdateServiceGcSafePointRequest> {
    Ok(pdpb::UpdateServiceGcSafePointRequest {
        service_id: service.as_bytes().to_vec(),
        ttl: if checkpoint.is_some() { ttl } else { 0 },
        safe_point: match checkpoint {
            Some(point) => point.checked_sub(1).context("zero aggregate checkpoint")?,
            None => u64::MAX,
        },
        ..Default::default()
    })
}
impl Aggregate {
    pub(crate) fn new(pd: &Pd) -> Result<Self> {
        let scope = pd
            .gc_scope
            .as_ref()
            .context("aggregate GC requires a coordinator")?;
        let cluster = scope.authority.cdc_cluster.clone();
        let mut service = service(&cluster, scope.fence.group);
        if let Some(id) = pd.codec().id() {
            service.push_str(&format!(":keyspace:{id}"));
        }
        Ok(Self {
            marker: scope
                .authority
                .checkpoint_store(&format!("native-gc-compat-v1:{}:{service}", pd.cluster_id)),
            binding: Binding {
                version: 1,
                source: pd.cluster_id,
                keyspace: pd.keyspace_identity(),
                group: scope.fence.group,
                cluster,
                service,
            },
            loaded: false,
            owned: false,
            published: false,
            last: None,
            observed: None,
        })
    }
    pub(crate) fn due(&self, period: Duration) -> bool {
        self.last.is_none_or(|last| last.elapsed() >= period)
    }
    async fn check(&self, pd: &Pd) -> Result<()> {
        let scope = pd
            .gc_scope
            .as_ref()
            .context("aggregate GC requires ownership")?;
        ensure!(
            pd.cluster_id == self.binding.source
                && pd.keyspace_identity() == self.binding.keyspace
                && scope.fence.group == self.binding.group
                && scope.authority.cdc_cluster == self.binding.cluster,
            "aggregate GC binding changed"
        );
        scope.authority.check().await
    }
    async fn load(&mut self, pd: &Pd) -> Result<()> {
        self.check(pd).await?;
        if !self.loaded {
            if let Some(bytes) = self.marker.load().await? {
                let saved: Binding =
                    serde_json::from_slice(&bytes).context("invalid aggregate GC marker")?;
                ensure!(
                    saved == self.binding,
                    "aggregate GC marker belongs to another source/group"
                );
                self.owned = true;
                // An inherited point may still be present after a crash.
                self.published = true;
            }
            self.loaded = true;
        }
        Ok(())
    }
    async fn claim(&mut self, pd: &mut Pd) -> Result<()> {
        self.load(pd).await?;
        if self.owned {
            return Ok(());
        }
        let points = pd.service_points().await?;
        ensure!(
            !points.contains(&self.binding.service),
            "native GC service exists without a Rust ownership marker; retain its protection"
        );
        self.check(pd).await?;
        self.marker
            .commit(serde_json::to_vec(&self.binding)?)
            .await?;
        self.owned = true;
        Ok(())
    }
    async fn send(&self, pd: &mut Pd, checkpoint: Option<u64>) -> Result<u64> {
        self.check(pd).await?;
        let value = request(&self.binding.service, checkpoint, pd.gc_ttl)?;
        let mut minimum = pd
            .service_point(&self.binding.service, value.ttl, value.safe_point)
            .await?;
        self.check(pd).await?;
        if checkpoint.is_some() {
            if let Some(value) =
                crate::failpoints::value("ticdc-rs/gc/InjectActualGCSafePoint").await
            {
                minimum = value
                    .as_u64()
                    .context("GC safepoint failpoint requires a nonnegative integer")?;
            }
        }
        Ok(minimum)
    }
    pub(crate) async fn publish(
        &mut self,
        pd: &mut Pd,
        checkpoint: u64,
        feeds: usize,
    ) -> Result<()> {
        self.claim(pd).await?;
        let minimum = self.send(pd, Some(checkpoint)).await?;
        self.observed = Some((minimum, minimum == checkpoint - 1));
        self.published = true;
        self.last = Some(tokio::time::Instant::now());
        log::info!("native aggregate GC point updated service={} checkpoint={checkpoint} safe_point={} ttl={} feeds={feeds}",self.binding.service,checkpoint-1,pd.gc_ttl);
        Ok(())
    }
    pub(crate) async fn clear(&mut self, pd: &mut Pd) -> Result<()> {
        self.load(pd).await?;
        if self.owned && self.published {
            self.send(pd, None).await?;
            self.published = false;
            self.observed = None;
            log::info!(
                "native aggregate GC point removed service={}",
                self.binding.service
            );
        }
        self.last = Some(tokio::time::Instant::now());
        Ok(())
    }

    pub(crate) async fn check_checkpoints(
        &self,
        pd: &mut Pd,
        checkpoints: &[(String, u64)],
    ) -> Result<Vec<(String, anyhow::Error)>> {
        let Some((minimum, blocking)) = self.observed else {
            return Ok(Vec::new());
        };
        self.check(pd).await?;
        // A single PD sample serves the whole round; never use the host clock
        // or issue a new TSO request for each table/feed.
        let now_ms = if blocking { pd.tso().await?.0 } else { 0 };
        let failures = checkpoints
            .iter()
            .filter_map(|(id, checkpoint)| {
                super::gc_ttl::check(*checkpoint, now_ms, blocking, minimum, pd.gc_ttl)
                    .err()
                    .map(|error| (id.clone(), error))
            })
            .collect();
        self.check(pd).await?;
        Ok(failures)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_service_names_ttl_and_delete_request_match_reference() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/gc-service-native.json"
        ))
        .unwrap();
        assert_eq!(TTL, fixture["default_ttl"].as_i64().unwrap());
        for row in fixture["services"].as_array().unwrap() {
            assert_eq!(
                service(
                    row["cluster"].as_str().unwrap(),
                    row["etcd_cluster"].as_u64().unwrap()
                ),
                row["service"].as_str().unwrap()
            );
        }
        for row in fixture["rpc"].as_array().unwrap() {
            let point = row["point"].as_u64().unwrap();
            let checkpoint =
                (row["ttl"].as_i64().unwrap() != 0).then(|| point.checked_add(1).unwrap());
            let value = request(row["service"].as_str().unwrap(), checkpoint, TTL).unwrap();
            assert_eq!(value.ttl, row["ttl"].as_i64().unwrap());
            assert_eq!(value.safe_point, point);
            assert_eq!(
                value.service_id,
                row["service"].as_str().unwrap().as_bytes()
            );
        }
        assert!(request("ticdc-default-1", Some(0), TTL).is_err());
    }

    #[test]
    fn scoped_gc_compat_markers_keep_legacy_encoding_and_bind_scope() {
        let legacy = serde_json::json!({"version":1,"source":42,"group":9,"cluster":"c","service":"ticdc-c-9"});
        let binding: Binding = serde_json::from_value(legacy.clone()).unwrap();
        assert!(binding.keyspace.is_none());
        assert_eq!(serde_json::to_value(&binding).unwrap(), legacy);
        let mut scoped = binding.clone();
        scoped.keyspace = Some(super::super::keyspace::Identity {
            name: "zero".into(),
            id: 0,
        });
        assert_ne!(binding, scoped);
        assert_eq!(
            serde_json::from_value::<Binding>(serde_json::to_value(&scoped).unwrap()).unwrap(),
            scoped
        );
    }
}
