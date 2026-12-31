//! Classic TiKV client a2b634d170d9 lazy saved-point visibility, plus scoped
//! TiKV client c8df6cb58d57 initialized transaction-safe-point visibility.
//! A metadata cache is separate from changefeed protection leases.
use crate::compat::collections::BTreeMap;
use crate::etcdserverpb::{kv_client::KvClient, RangeRequest};
use anyhow::{ensure, Context, Result};
use std::{
    fmt,
    sync::{Arc, Mutex, OnceLock, Weak},
    time::Duration,
};
use tokio::time::Instant;
use tonic::transport::Channel;

const SAVED_POINT: &[u8] = b"/tidb/store/gcworker/saved_safe_point";
const REFRESH: Duration = Duration::from_secs(10);
const RETRY: Duration = Duration::from_secs(1);
const MAX_AGE: Duration = Duration::from_secs(99);

/// Classic stores retain the old lazy etcd cache. Scoped stores are shared by
/// authoritative name/ID/config and publish a cache only after its first load.
pub(crate) struct Store {
    channel: Channel,
    loader: Option<Arc<crate::source::visibility::Loader>>,
    cache: OnceLock<Arc<Cache>>,
    initializing: tokio::sync::Mutex<()>,
}
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct StoreKey {
    cluster: u64,
    scope: Option<ScopeKey>,
}
type ScopeKey = (String, u32, BTreeMap<String, String>);
impl Store {
    pub(crate) fn shared(cluster: u64, channel: Channel) -> Arc<Self> {
        Self::share(
            StoreKey {
                cluster,
                scope: None,
            },
            channel,
            None,
        )
    }

    pub(crate) fn scoped(
        cluster: u64,
        channel: Channel,
        meta: &crate::keyspacepb::KeyspaceMeta,
        loader: crate::source::visibility::Loader,
    ) -> Arc<Self> {
        let key = StoreKey {
            cluster,
            scope: Some((
                meta.name.clone(),
                meta.id,
                meta.config
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            )),
        };
        Self::share(key, channel, Some(Arc::new(loader)))
    }

    fn share(
        key: StoreKey,
        channel: Channel,
        loader: Option<Arc<crate::source::visibility::Loader>>,
    ) -> Arc<Self> {
        type Stores = BTreeMap<StoreKey, Weak<Store>>;
        static STORES: OnceLock<Mutex<Stores>> = OnceLock::new();
        let mut stores = STORES
            .get_or_init(|| Mutex::new(BTreeMap::new()))
            .lock()
            .unwrap();
        stores.retain(|_, store| store.strong_count() != 0);
        if let Some(store) = stores.get(&key).and_then(Weak::upgrade) {
            return store;
        }
        let store = Arc::new(Self {
            channel,
            loader,
            cache: OnceLock::new(),
            initializing: tokio::sync::Mutex::new(()),
        });
        stores.insert(key, Arc::downgrade(&store));
        store
    }

    pub(crate) fn channel(&self) -> Channel {
        self.channel.clone()
    }

    pub(crate) async fn range(
        &self,
        key: &[u8],
        prefix: bool,
    ) -> Result<crate::etcdserverpb::RangeResponse> {
        if let Some(loader) = &self.loader {
            return loader.range(key, prefix).await;
        }
        let mut client = crate::etcdserverpb::kv_client::KvClient::new(self.channel());
        Ok(client
            .range(crate::etcdserverpb::RangeRequest {
                key: key.to_vec(),
                range_end: if prefix {
                    crate::discovery::prefix_end(key)
                } else {
                    Vec::new()
                },
                ..Default::default()
            })
            .await?
            .into_inner())
    }

    pub(crate) fn open(&self) -> Arc<Cache> {
        assert!(
            self.loader.is_none(),
            "scoped visibility requires initialized open"
        );
        self.cache
            .get_or_init(|| Cache::start(KvClient::new(self.channel.clone())))
            .clone()
    }

    pub(crate) async fn open_initialized(&self) -> Result<Arc<Cache>> {
        let Some(loader) = &self.loader else {
            return Ok(self.open());
        };
        if let Some(cache) = self.cache.get() {
            return Ok(cache.clone());
        }
        let _initializing = self.initializing.lock().await;
        if let Some(cache) = self.cache.get() {
            return Ok(cache.clone());
        }
        let point = loader.load().await?;
        // Modern NewKVStore samples the initial cache time after loading;
        // subsequent background refreshes retain their RPC-start timestamp.
        let cache = Cache::start_with(
            KvClient::new(self.channel.clone()),
            Some(loader.clone()),
            point,
        );
        assert!(self.cache.set(cache.clone()).is_ok());
        Ok(cache)
    }
}

pub(crate) struct Cache {
    client: KvClient<Channel>,
    loader: Option<Arc<crate::source::visibility::Loader>>,
    state: Mutex<State>,
}
struct State {
    point: u64,
    updated: Instant,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum VisibilityError {
    Expired,
    TooEarly { requested: u64, point: u64 },
}
impl fmt::Display for VisibilityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Expired => f.write_str("metadata safepoint cache expired; start timestamp may fall behind safe point"),
            Self::TooEarly { requested, point } => write!(f, "metadata snapshot has been garbage collected: requested {requested}, cached safepoint {point}"),
        }
    }
}
impl std::error::Error for VisibilityError {}

impl State {
    fn check(&self, ts: u64, now: Instant) -> std::result::Result<(), VisibilityError> {
        // Native expiry takes precedence over the comparison, including the
        // latest-version sentinel. Equality with the cached GC point is valid.
        if now.saturating_duration_since(self.updated) > MAX_AGE {
            return Err(VisibilityError::Expired);
        }
        if ts < self.point {
            return Err(VisibilityError::TooEarly {
                requested: ts,
                point: self.point,
            });
        }
        Ok(())
    }
}

fn parse_point(value: &[u8]) -> Result<u64> {
    if value.is_empty() {
        return Ok(0);
    }
    // strconv.ParseUint(value, 10, 64) forbids signs and whitespace. Rust's
    // unsigned parser alone would additionally accept a leading '+'.
    ensure!(
        value.iter().all(u8::is_ascii_digit),
        "invalid saved GC safepoint"
    );
    std::str::from_utf8(value)?
        .parse()
        .context("saved GC safepoint exceeds uint64")
}

impl Cache {
    fn start(client: KvClient<Channel>) -> Arc<Self> {
        Self::start_with(client, None, 0)
    }
    fn start_with(
        client: KvClient<Channel>,
        loader: Option<Arc<crate::source::visibility::Loader>>,
        point: u64,
    ) -> Arc<Self> {
        let cache = Arc::new(Self {
            client,
            loader,
            state: Mutex::new(State {
                point,
                updated: Instant::now(),
            }),
        });
        let weak = Arc::downgrade(&cache);
        tokio::spawn(async move {
            let mut delay = REFRESH;
            loop {
                tokio::time::sleep(delay).await;
                let Some(cache) = weak.upgrade() else { break };
                delay = match cache.refresh().await {
                    Ok(()) => REFRESH,
                    Err(error) => {
                        log::warn!("metadata saved GC safepoint refresh: {error:#}");
                        RETRY
                    }
                };
                // No strong cache reference is held during the next sleep.
            }
        });
        cache
    }

    pub(crate) async fn refresh(&self) -> Result<()> {
        // Native spCachedTime is sampled before the RPC, not after it returns.
        let sampled = Instant::now();
        let point = match &self.loader {
            Some(loader) => loader.load().await?,
            None => load_saved_point(std::slice::from_ref(&self.client), SAVED_POINT).await?,
        };
        *self.state.lock().unwrap() = State {
            point,
            updated: sampled,
        };
        Ok(())
    }

    pub(crate) fn check(&self, ts: u64) -> std::result::Result<(), VisibilityError> {
        self.state.lock().unwrap().check(ts, Instant::now())
    }
}

pub(crate) async fn load_saved_point(clients: &[KvClient<Channel>], key: &[u8]) -> Result<u64> {
    ensure!(!clients.is_empty(), "no saved GC safepoint clients");
    let response = tokio::time::timeout(Duration::from_secs(5), async {
        // etcd client/v3 v3.5.15 retries immutable Range RPCs up to 100
        // attempts within the original five-second context. A single
        // endpoint backs off 25 ms with 10% jitter between attempts.
        for attempt in 0..100 {
            if attempt != 0 {
                tokio::time::sleep(Duration::from_secs_f64(
                    0.025 * (0.9 + rand::random::<f64>() * 0.2),
                ))
                .await;
            }
            let mut client = clients[attempt % clients.len()].clone();
            let result = client
                .range(RangeRequest {
                    key: key.to_vec(),
                    ..Default::default()
                })
                .await;
            match result {
                Err(ref status)
                    if attempt != 99
                        && matches!(
                            status.code(),
                            tonic::Code::Unavailable
                                | tonic::Code::Cancelled
                                | tonic::Code::DeadlineExceeded
                        ) =>
                {
                    continue
                }
                result => return result.map(tonic::Response::into_inner),
            }
        }
        unreachable!("the last Range attempt returns")
    })
    .await
    .context("etcd saved GC safepoint request timed out")??;
    parse_point(
        response
            .kvs
            .first()
            .map(|kv| kv.value.as_slice())
            .unwrap_or_default(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        etcdserverpb::{
            kv_server::{Kv, KvServer},
            RangeResponse,
        },
        mvccpb::KeyValue,
    };
    use serde_json::Value;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::{net::TcpListener, sync::mpsc, task::JoinHandle};
    use tokio_stream::wrappers::ReceiverStream;
    use tonic::{
        transport::{Endpoint, Server},
        Request, Response, Status,
    };

    #[test]
    fn native_saved_point_parser_and_visibility_outcomes() {
        let cases: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/gc-visibility-native.json"
        ))
        .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 663);
        for case in cases.as_array().unwrap() {
            let input = &case["case"];
            if input["kind"] == "parse" {
                let hex = input["hex"].as_str().unwrap();
                let bytes: Vec<u8> = (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                    .collect();
                let parsed = parse_point(&bytes);
                assert_eq!(
                    parsed.is_ok(),
                    case["stage"] == "valid",
                    "{}: {parsed:?}",
                    input["name"]
                );
                if let Ok(value) = parsed {
                    assert_eq!(value, case["value"].as_u64().unwrap(), "{}", input["name"]);
                }
                continue;
            }
            let now = Instant::now();
            let state = State {
                point: input["point"].as_u64().unwrap(),
                updated: now - Duration::from_millis(input["age_ms"].as_u64().unwrap()),
            };
            let stage = match state.check(input["ts"].as_u64().unwrap(), now) {
                Ok(()) => "visible",
                Err(VisibilityError::Expired) => "expired",
                Err(VisibilityError::TooEarly { .. }) => "gc",
            };
            assert_eq!(stage, case["stage"].as_str().unwrap(), "{}", input["name"]);
        }
    }

    #[test]
    fn expiry_is_strict_and_precedes_gc_including_the_latest_sentinel() {
        let now = Instant::now();
        let state = State {
            point: 42,
            updated: now,
        };
        assert!(state.check(42, now + MAX_AGE).is_ok());
        let stale = now + MAX_AGE + Duration::from_nanos(1);
        assert_eq!(state.check(0, stale), Err(VisibilityError::Expired));
        assert_eq!(state.check(u64::MAX, stale), Err(VisibilityError::Expired));
    }

    #[derive(Clone)]
    struct Node {
        result: Arc<Mutex<std::result::Result<Option<Vec<u8>>, Status>>>,
        delay: Duration,
        calls: Arc<AtomicUsize>,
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
            assert_eq!(request.into_inner().key, SAVED_POINT);
            self.calls.fetch_add(1, Ordering::SeqCst);
            let value = self.result.lock().unwrap().clone();
            tokio::time::sleep(self.delay).await;
            Ok(Response::new(RangeResponse {
                header: None,
                kvs: value?
                    .into_iter()
                    .map(|value| KeyValue {
                        key: SAVED_POINT.to_vec(),
                        value,
                        ..Default::default()
                    })
                    .collect(),
            }))
        }
    }
    struct Fixture {
        node: Node,
        cluster: u64,
        channel: Channel,
        tasks: Vec<JoinHandle<()>>,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            for task in &self.tasks {
                task.abort();
            }
        }
    }
    async fn fixture() -> Fixture {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let node = Node {
            result: Arc::new(Mutex::new(Ok(Some(b"42".to_vec())))),
            delay: Duration::from_millis(10),
            calls: Arc::new(AtomicUsize::new(0)),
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
            Server::builder()
                .add_service(KvServer::new(service))
                .serve_with_incoming(ReceiverStream::new(receiver))
                .await
                .unwrap();
        });
        let channel = Endpoint::from_shared(endpoint.clone())
            .unwrap()
            .connect()
            .await
            .unwrap();
        static NEXT_CLUSTER: std::sync::atomic::AtomicU64 =
            std::sync::atomic::AtomicU64::new(1 << 60);
        Fixture {
            node,
            cluster: NEXT_CLUSTER.fetch_add(2, Ordering::SeqCst),
            channel,
            tasks: vec![accept, rpc],
        }
    }

    #[tokio::test]
    async fn etcd_refresh_preserves_cache_on_error_and_uses_rpc_start_time() {
        let fixture = fixture().await;
        let store = Store::shared(fixture.cluster, fixture.channel.clone());
        let cache = store.open();
        assert!(cache.check(0).is_ok());
        assert_eq!(fixture.node.calls.load(Ordering::SeqCst), 0);
        let before = Instant::now();
        cache.refresh().await.unwrap();
        let updated = cache.state.lock().unwrap().updated;
        assert!(updated >= before && updated < Instant::now() - fixture.node.delay);
        assert!(cache.check(42).is_ok());
        assert!(matches!(
            cache.check(41),
            Err(VisibilityError::TooEarly { .. })
        ));
        for failure in [
            Ok(Some(b"+42".to_vec())),
            Ok(Some(b"18446744073709551616".to_vec())),
            Err(Status::unavailable("owned fixture outage")),
        ] {
            *fixture.node.result.lock().unwrap() = failure;
            assert!(cache.refresh().await.is_err());
            let state = cache.state.lock().unwrap();
            assert_eq!((state.point, state.updated), (42, updated));
        }
        *fixture.node.result.lock().unwrap() = Ok(None);
        cache.refresh().await.unwrap();
        assert!(cache.check(0).is_ok());
    }

    #[tokio::test]
    async fn stores_share_a_lazy_cache_without_cross_cluster_or_lifetime_leaks() {
        let fixture = fixture().await;
        let a = Store::shared(fixture.cluster, fixture.channel.clone());
        let b = Store::shared(fixture.cluster, fixture.channel.clone());
        assert!(Arc::ptr_eq(&a, &b));
        let other = Store::shared(fixture.cluster + 1, fixture.channel.clone());
        assert!(!Arc::ptr_eq(&a, &other));
        assert!(a.cache.get().is_none());
        let ca = a.open();
        let cb = b.open();
        assert!(Arc::ptr_eq(&ca, &cb));
        ca.refresh().await.unwrap();
        assert!(cb.check(0).is_err());
        assert!(other.open().check(0).is_ok());
        let weak = Arc::downgrade(&ca);
        drop((a, b, ca, cb));
        assert!(weak.upgrade().is_none());
        let reopened = Store::shared(fixture.cluster, fixture.channel.clone());
        assert!(reopened.open().check(0).is_ok());
    }
}
