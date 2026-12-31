//! Fixed puller spans share a table checkpoint, but use independent TiKV
//! request IDs, Region discovery bounds and lock-resolution progress.
use super::{puller_options::Split, ActiveSubscription, Pipeline, Span, Subscription, Table};
use crate::compat::collections::BTreeMap;
use axum::{extract::Query, Json};
use futures_util::{stream::FuturesUnordered, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        LazyLock, Mutex,
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

fn id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

struct Child {
    id: u64,
    parent: Option<u64>,
    span: Span,
}

// The PD lookup may return Regions in ID order. Only an adjacent cover in
// key order supplies safe split points. Keep a short final span if needed.
fn divide(span: Span, regions: &[&Subscription], config: Split) -> Vec<Child> {
    let parent = id();
    if !config.may_split(regions.len())
        || regions[0].start > span.start
        || regions.last().unwrap().end < span.end
        || !regions.windows(2).all(|r| r[0].end == r[1].start)
    {
        return vec![Child {
            id: parent,
            parent: None,
            span,
        }];
    }
    let mut start = span.start;
    regions
        .chunks(config.region_count_per_span)
        .map(|chunk| {
            let end = chunk.last().unwrap().end.clone().min(span.end.clone());
            Child {
                id: id(),
                parent: Some(parent),
                span: Span {
                    table_id: span.table_id,
                    start: std::mem::replace(&mut start, end.clone()),
                    end,
                },
            }
        })
        .collect()
}

struct Inspect {
    limit: usize,
    response: oneshot::Sender<Vec<Value>>,
}

type Registry = BTreeMap<u64, (String, mpsc::Sender<Inspect>)>;
static ACTIVE: LazyLock<Mutex<Registry>> = LazyLock::new(Mutex::default);

pub(super) struct Subscriptions {
    key: u64,
    children: Vec<Child>,
    requests: mpsc::Receiver<Inspect>,
}

impl Drop for Subscriptions {
    fn drop(&mut self) {
        ACTIVE.lock().unwrap().remove(&self.key);
    }
}

impl Subscriptions {
    pub(super) fn new(
        tables: &[&Table],
        bounded: Option<&Span>,
        regions: &[Subscription],
        keyspace: Option<super::keyspace::Identity>,
        config: Split,
    ) -> Option<Self> {
        let mut children = Vec::new();
        let mut ordered: Vec<&Subscription> = Vec::new();
        if config.may_split(regions.len()) {
            ordered.extend(regions);
            ordered.sort_unstable_by_key(|r| &r.start);
        }
        let mut register = |span: Span| {
            let first = ordered.partition_point(|r| r.end <= span.start);
            let last = ordered.partition_point(|r| r.start < span.end);
            children.extend(divide(span, &ordered[first..last], config));
        };
        if let Some(span) = bounded {
            register(span.clone());
        } else {
            for table in tables {
                for (&table_id, (start, end)) in table.physical.iter().zip(table.spans()) {
                    register(Span {
                        table_id,
                        start,
                        end,
                    });
                }
            }
        }
        if children.is_empty() {
            return None;
        }
        children.sort_unstable_by(|a, b| a.span.start.cmp(&b.span.start));
        let key = children[0].id;
        let (send, requests) = mpsc::channel(4);
        let name = keyspace.map_or_else(|| "default".to_owned(), |k| k.name);
        ACTIVE.lock().unwrap().insert(key, (name, send));
        Some(Self {
            key,
            children,
            requests,
        })
    }

    pub(super) fn split(&self) -> bool {
        self.children.iter().any(|child| child.parent.is_some())
    }

    pub(super) fn extend<'a>(
        &mut self,
        tables: impl Iterator<Item = &'a Table>,
        added: &[(Vec<u8>, Vec<u8>)],
    ) {
        let added = added.iter().collect::<std::collections::HashSet<_>>();
        for table in tables {
            for (&table_id, range) in table.physical.iter().zip(table.spans()) {
                if added.contains(&range) {
                    let (start, end) = range;
                    self.children.push(Child {
                        id: id(),
                        parent: None,
                        span: Span {
                            table_id,
                            start,
                            end,
                        },
                    });
                }
            }
        }
        self.children
            .sort_unstable_by(|a, b| a.span.start.cmp(&b.span.start));
    }

    pub(super) fn bounds(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.children
            .iter()
            .map(|child| (child.span.start.clone(), child.span.end.clone()))
            .collect()
    }

    pub(super) fn child_request(&self, start: &[u8]) -> Option<u64> {
        let index = self
            .children
            .partition_point(|c| c.span.end.as_slice() <= start);
        let child = self.children.get(index)?;
        child.parent.map(|_| child.id)
    }

    // Read actual request generations and initialization markers on demand.
    // A retrying Region is neither initialized nor eligible for progress.
    pub(super) fn inspect(
        &mut self,
        active: &BTreeMap<u64, ActiveSubscription>,
        pipeline: &Pipeline,
    ) {
        while let Ok(request) = self.requests.try_recv() {
            if request.response.is_closed() {
                continue;
            }
            let mut regions = active.values().collect::<Vec<_>>();
            regions.sort_unstable_by_key(|s| &s.request.start_key);
            let mut items = Vec::new();
            for child in &self.children {
                let span = &child.span;
                let first = regions.partition_point(|s| s.request.end_key <= span.start);
                let last = regions.partition_point(|s| s.request.start_key < span.end);
                let mut next = &span.start;
                let mut gaps = 0;
                let mut ready = 0;
                let mut slow = Vec::new();
                for sub in &regions[first..last] {
                    let r = &sub.request;
                    gaps += usize::from(&r.start_key > next);
                    next = &r.end_key;
                    let initialized = !sub.reload
                        && sub.retry_at.is_none()
                        && pipeline.region_initialized(r.region_id);
                    ready += usize::from(initialized);
                    slow.push((
                        pipeline.region_resolved(r.region_id).unwrap_or(0),
                        r.region_id,
                        initialized,
                        r.request_id,
                    ));
                }
                gaps += usize::from(next < &span.end);
                slow.sort_unstable();
                items.push(json!({
                    "table_id": span.table_id.to_string(),
                    "subscription_id": child.id.to_string(),
                    "parent_subscription_id": child.parent.map(|p| p.to_string()),
                    "initialized": gaps == 0 && ready == slow.len(),
                    "locked_regions": slow.len(),
                    "initialized_regions": ready,
                    "uncovered_ranges": gaps,
                    "resolved_ts": slow.first().map_or(0, |r| r.0),
                    "slow_regions": slow.iter().take(request.limit).map(|(ts, region, initialized, generation)| {
                        json!({"region_id": region.to_string(), "request_id": generation.to_string(),
                            "resolved_ts": ts, "initialized": initialized})
                    }).collect::<Vec<_>>(),
                }));
            }
            let _ = request.response.send(items);
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct Options {
    keyspace: Option<String>,
    region_limit: Option<usize>,
    subscription_limit: Option<usize>,
}

pub(crate) async fn debug(Query(query): Query<Options>) -> Json<Value> {
    let keyspace = query.keyspace.as_deref().unwrap_or("default");
    let limit = query.region_limit.unwrap_or(10).min(100);
    let mut responses = FuturesUnordered::new();
    for (name, send) in ACTIVE.lock().unwrap().values() {
        if name == keyspace {
            let (response, recv) = oneshot::channel();
            if send.try_send(Inspect { limit, response }).is_ok() {
                responses.push(recv);
            }
        }
    }
    let mut items = Vec::new();
    let collect = async {
        while let Some(response) = responses.next().await {
            if let Ok(batch) = response {
                items.extend(batch);
            }
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(2), collect).await;
    items.sort_unstable_by_key(|s| s["resolved_ts"].as_u64());
    items.truncate(query.subscription_limit.unwrap_or(10).min(1000));
    Json(json!({"slow_subscriptions": items}))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn regions(count: u8) -> Vec<Subscription> {
        (0..count)
            .map(|i| Subscription {
                region: Default::default(),
                store_id: 0,
                address: String::new(),
                start: vec![i * 2],
                end: vec![i * 2 + 2],
            })
            .collect()
    }

    fn split(regions: &[Subscription], config: Split) -> Vec<Child> {
        let span = Span {
            table_id: 3,
            start: vec![1],
            end: vec![9],
        };
        divide(span, &regions.iter().collect::<Vec<_>>(), config)
    }

    #[test]
    fn split_clips_outer_bounds_and_preserves_the_last_short_span() {
        let config = Split {
            enabled: true,
            region_threshold: 4,
            region_count_per_span: 2,
        };
        let parts = split(&regions(5), config);
        let ranges = parts
            .iter()
            .map(|c| (c.span.start[0], c.span.end[0]))
            .collect::<Vec<_>>();
        assert_eq!(ranges, [(1, 4), (4, 8), (8, 9)]);
        let parent = parts[0].parent.unwrap();
        assert!(parts
            .iter()
            .all(|c| c.parent == Some(parent) && c.id != parent && c.span.table_id == 3));
        assert_ne!(parts[0].id, parts[1].id);
    }

    #[test]
    fn incomplete_or_small_region_covers_stay_unsplit() {
        let config = Split {
            enabled: true,
            region_threshold: 4,
            region_count_per_span: 2,
        };
        let mut r = regions(5);
        for other in [
            Split {
                enabled: false,
                ..config
            },
            Split {
                region_threshold: 5,
                ..config
            },
            Split {
                region_count_per_span: 5,
                ..config
            },
        ] {
            assert!(split(&r, other)[0].parent.is_none());
        }
        assert!(!config.may_split(0));
        assert!(!config.may_split(4));
        assert!(config.may_split(5));
        r[2].start[0] += 1;
        assert!(split(&r, config)[0].parent.is_none());
        r[2].start[0] -= 2;
        assert!(split(&r, config)[0].parent.is_none());
        assert!(split(&[], config)[0].parent.is_none());
    }
}
