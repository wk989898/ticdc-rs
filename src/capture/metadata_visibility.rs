//! Classic client-go a2b634d170d9 lazy saved-point visibility, plus scoped
//! client-go c8df6cb58d57 initialized transaction-safe-point visibility.
//! A metadata cache is separate from changefeed protection leases.
use crate::etcdserverpb::{kv_client::KvClient, RangeRequest};
use anyhow::{ensure, Context, Result};
use std::{
    collections::BTreeMap,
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
#[path = "metadata_visibility/tests.rs"]
mod tests;
