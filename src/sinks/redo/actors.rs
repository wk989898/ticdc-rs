//! Capture-local redo execution objects, shared by native log writers and SQL
//! replay. Installed assignments own a serial execution queue even while idle.
use super::{archive::Meta, ranges::Shape};
use crate::{presence::Authority, source::layout};
use anyhow::{ensure, Context, Result};
use axum::{
    extract::State,
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use tokio::sync::{watch, Mutex as AsyncMutex, OwnedMutexGuard};
mod closing;
mod lifecycle;
mod retiring;
use lifecycle::{Assigned, Physical, State as Actors};

#[derive(Clone, Copy, Default, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    Writer,
    #[default]
    Replay,
}

fn parent(owner: &str) -> Result<&str> {
    owner
        .rsplit_once("/redo/")
        .filter(|(_, epoch)| !epoch.is_empty())
        .map(|(parent, _)| parent)
        .context("redo owner has no feed epoch")
}

fn maintainer_record(
    bytes: &[u8],
    revision: u64,
    expected: u64,
    source: u64,
    coordinator: &str,
    coordinator_epoch: u64,
) -> Result<String> {
    let work: Value = serde_json::from_slice(bytes)?;
    ensure!(
        revision == expected
            && expected > coordinator_epoch
            && work["run"] == true
            && work["coordinator"] == coordinator
            && work["coordinator_epoch"].as_u64() == Some(coordinator_epoch)
            && work["binding"]["cluster_id"].as_u64() == Some(source),
        "redo maintainer assignment changed"
    );
    work["target"]
        .as_str()
        .filter(|capture| !capture.is_empty())
        .map(str::to_owned)
        .context("redo maintainer target is absent")
}

/// The coordinator and the feed maintainer may run on different captures.
/// Read the exact parent assignment rather than treating either caller's
/// registration or the coordinator identity as the table-trigger placement.
pub(crate) async fn maintainer(
    authority: &Authority,
    meta: &Meta,
    expected: u64,
) -> Result<String> {
    let (bytes, revision) = authority
        .assignment(parent(super::apply::session_feed(meta)?)?)
        .await?
        .context("redo maintainer assignment absent")?;
    maintainer_record(
        &bytes,
        revision,
        expected,
        super::apply::source_cluster(meta)?,
        &authority.capture_id,
        authority.coordinator_epoch,
    )
}

fn role_for(kind: Kind, owner: &str, shape: &Shape) -> Result<String> {
    let prefix = match kind {
        Kind::Writer => format!("{owner}/redo-span/"),
        Kind::Replay => super::ranges::role_prefix(owner),
    };
    Ok(format!("{prefix}{}", shape.id()?))
}

/// Native GetAllTasks includes accepted tasks that do not yet have a
/// dispatcher. Keep their geometry visible while actors are being replaced.
/// An empty capture denotes an absent task, not its intended destination.
pub(crate) fn include_scheduled_ranges(
    meta: &Meta,
    plan: &layout::Plan,
    kind: Kind,
    roles: &mut BTreeMap<String, (String, i64)>,
) -> Result<()> {
    let owner = super::apply::session_feed(meta)?;
    let mut scheduled = std::collections::BTreeSet::new();
    let mut include = |shape: Shape, physical: i64| -> Result<()> {
        let role = role_for(kind, owner, &shape)?;
        ensure!(
            scheduled.insert(role.clone()),
            "duplicate scheduled redo dispatcher"
        );
        let entry = roles
            .entry(role)
            .or_insert_with(|| (String::new(), physical));
        ensure!(
            entry.1 == physical,
            "scheduled redo dispatcher table changed"
        );
        Ok(())
    };
    for (&table, layout) in &plan.tables {
        ensure!(
            table > 0 && !layout.spans.is_empty(),
            "invalid accepted redo layout"
        );
        for replica in &layout.spans {
            let span = &replica.span;
            ensure!(
                !replica.id.is_empty()
                    && span.table_id > 0
                    && layout.physical.contains(&span.table_id)
                    && span.start < span.end,
                "invalid accepted redo span"
            );
            include(
                Shape {
                    table,
                    replica: replica.id.clone(),
                    span: Some(span.clone()),
                },
                span.table_id,
            )?;
        }
    }
    if kind == Kind::Writer {
        include(
            Shape {
                table: 0,
                replica: "trigger".into(),
                span: None,
            },
            0,
        )?;
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Work {
    #[serde(default)]
    pub kind: Kind,
    pub archive: String,
    pub owner: String,
    pub source: u64,
    pub parent: String,
    pub parent_epoch: u64,
    pub coordinator: String,
    pub coordinator_epoch: u64,
    pub capture: String,
    pub address: String,
    pub downstream: String,
    pub shape: Shape,
    pub layout_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discovery: Option<super::discovery::Stage>,
}
impl Work {
    pub fn role(&self) -> Result<String> {
        role_for(self.kind, &self.owner, &self.shape)
    }
    pub fn namespace(&self) -> String {
        match self.kind {
            Kind::Writer => format!("{}:redo:{}", self.source, self.archive),
            Kind::Replay => super::ranges::feed(&self.owner, &self.archive),
        }
    }
    pub fn meta(&self, root: u64, ts: u64) -> Meta {
        Meta {
            version: 1,
            id: self.archive.clone(),
            base: root,
            checkpoint: root,
            resolved: ts,
            retained_from: None,
            capture: json!({"owner":self.owner,"cluster_id":self.source}),
        }
    }
    pub async fn new(
        authority: &Authority,
        meta: &Meta,
        capture: &str,
        shape: Shape,
        revision: u64,
        downstream: &str,
        kind: Kind,
    ) -> Result<Self> {
        let address = authority
            .captures()
            .await?
            .into_iter()
            .find(|(id, _)| id == capture)
            .context("redo target capture disappeared")?
            .1;
        Self::new_at(
            authority,
            meta,
            (capture, address),
            shape,
            revision,
            downstream,
            kind,
        )
    }

    fn new_at(
        authority: &Authority,
        meta: &Meta,
        (capture, address): (&str, String),
        shape: Shape,
        revision: u64,
        downstream: &str,
        kind: Kind,
    ) -> Result<Self> {
        let owner = super::apply::session_feed(meta)?.to_owned();
        let parent = parent(&owner)?.to_owned();
        Ok(Self {
            kind,
            archive: meta.id.clone(),
            owner,
            source: super::apply::source_cluster(meta)?,
            parent,
            parent_epoch: authority.epoch,
            coordinator: authority.capture_id.clone(),
            coordinator_epoch: authority.coordinator_epoch,
            capture: capture.to_owned(),
            address,
            downstream: downstream.into(),
            shape,
            layout_revision: revision,
            discovery: None,
        })
    }
}

// Each table has an independent discovery/activation marker. Activate
// different logical tables concurrently, but retain serial admission for
// split siblings of the same table. Bound concurrency independently of the
// number of tables and keep the deterministic layout order for callers.
const WRITER_TABLE_CONCURRENCY: usize = 8;

async fn ordered_writer_groups<R, T, F, Fut>(tables: Vec<(i64, Vec<R>)>, bind: F) -> Result<Vec<T>>
where
    R: Send + 'static,
    T: Send + 'static,
    F: Fn(i64, Vec<R>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<Vec<T>>> + Send + 'static,
{
    let mut tables = tables.into_iter();
    let mut running = tokio::task::JoinSet::new();
    let mut results = BTreeMap::new();
    loop {
        while running.len() < WRITER_TABLE_CONCURRENCY {
            let Some((table, replicas)) = tables.next() else {
                break;
            };
            let bind = bind(table, replicas);
            running.spawn(async move { Ok::<_, anyhow::Error>((table, bind.await?)) });
        }
        let Some(group) = running.join_next().await else {
            break;
        };
        let (table, bound) = group??;
        ensure!(
            results.insert(table, bound).is_none(),
            "duplicate redo Writer table"
        );
    }
    Ok(results.into_values().flatten().collect())
}

pub(super) async fn bind_writer_layout(
    authority: &Authority,
    meta: &Meta,
    plan: &layout::Plan,
    revision: u64,
    client: &reqwest::Client,
    skip_missing: bool,
) -> Result<Vec<(Work, u64)>> {
    let captures = Arc::new(
        authority
            .captures()
            .await?
            .into_iter()
            .collect::<BTreeMap<_, _>>(),
    );
    if !skip_missing {
        ensure!(
            plan.tables
                .values()
                .flat_map(|table| &table.spans)
                .all(|replica| captures.contains_key(&replica.capture)),
            "redo target capture disappeared"
        );
    }
    // Whole-table CREATE bursts change the shared layout revision, not
    // every existing physical writer. Bind the exact new revision once
    // and atomically refresh independent roles on each leased capture.
    // Split layouts keep the per-table ordered activation path.
    if plan.tables.values().all(|layout| layout.spans.len() == 1) && !plan.tables.is_empty() {
        let mut works = Vec::with_capacity(plan.tables.len());
        for (&table, layout) in &plan.tables {
            let replica = &layout.spans[0];
            let Some(address) = captures.get(&replica.capture) else {
                ensure!(skip_missing, "redo target capture disappeared");
                continue;
            };
            works.push(Work::new_at(
                authority,
                meta,
                (&replica.capture, address.clone()),
                Shape {
                    table,
                    replica: replica.id.clone(),
                    span: Some(replica.span.clone()),
                },
                revision,
                "",
                Kind::Writer,
            )?);
        }
        return bind_whole_writer_cohorts(authority, works, client).await;
    }
    let meta = Arc::new(meta.clone());
    let parent = authority.clone();
    let client = client.clone();
    let tables = plan
        .tables
        .iter()
        .map(|(&table, layout)| (table, layout.spans.clone()))
        .collect::<Vec<_>>();
    let bound = ordered_writer_groups(tables, move |table, replicas| {
        let authority = parent.clone();
        let meta = meta.clone();
        let captures = captures.clone();
        let client = client.clone();
        async move {
            let mut bound = Vec::new();
            for replica in replicas {
                let Some(address) = captures.get(&replica.capture) else {
                    ensure!(skip_missing, "redo target capture disappeared");
                    continue;
                };
                let work = Work::new_at(
                    &authority,
                    &meta,
                    (&replica.capture, address.clone()),
                    Shape {
                        table,
                        replica: replica.id,
                        span: Some(replica.span),
                    },
                    revision,
                    "",
                    Kind::Writer,
                )?;
                let assigned = assign_with_client(&authority, &work, &client).await?;
                bound.push((work, assigned));
            }
            Ok(bound)
        }
    })
    .await?;
    authority.check().await?;
    Ok(bound)
}

async fn bind_whole_writer_cohorts(
    authority: &Authority,
    works: Vec<Work>,
    client: &reqwest::Client,
) -> Result<Vec<(Work, u64)>> {
    let Some(first) = works.first() else {
        return Ok(Vec::new());
    };
    let bound = authority
        .bind_assignment(&layout::key(&first.namespace()), first.layout_revision)
        .await?;
    ensure!(
        works.iter().all(|w| w.namespace() == first.namespace()
            && w.layout_revision == first.layout_revision
            && w.discovery.is_none()),
        "mixed redo writer cohort"
    );
    let mut by_capture = BTreeMap::<String, Vec<Work>>::new();
    for work in works {
        by_capture
            .entry(work.capture.clone())
            .or_default()
            .push(work);
    }
    let mut assigned = BTreeMap::new();
    for (capture, group) in by_capture {
        for chunk in group.chunks(crate::presence::MAX_AUTHORITY_COHORT) {
            super::discovery::activate_whole_tables(&bound, chunk).await?;
            let members = chunk
                .iter()
                .map(|work| Ok((bound.clone(), work.role()?, serde_json::to_vec(work)?)))
                .collect::<Result<Vec<_>>>()?;
            let children = Authority::assign_many(&members, &capture).await?;
            ensure!(
                children.len() == chunk.len(),
                "redo writer cohort assignment count changed"
            );
            let cohort = chunk
                .iter()
                .cloned()
                .zip(children.into_iter().map(|child| child.epoch))
                .collect::<Vec<_>>();
            activate_cohort(authority, &capture, client, &cohort).await?;
            for (work, revision) in cohort {
                ensure!(
                    assigned
                        .insert(work.shape.table, (work, revision))
                        .is_none(),
                    "duplicate whole redo writer"
                );
            }
        }
    }
    authority.check().await?;
    Ok(assigned.into_values().collect())
}

#[derive(Clone, Serialize, Deserialize)]
struct Request {
    role: String,
    revision: u64,
}
pub(super) async fn assign(authority: &Authority, work: &Work) -> Result<u64> {
    assign_with_client(authority, work, &client(&authority.tls)?).await
}

pub(super) fn client(tls: &crate::tls::Transport) -> Result<reqwest::Client> {
    Ok(tls
        .http()
        .connect_timeout(Duration::from_secs(3))
        .redirect(reqwest::redirect::Policy::none())
        .build()?)
}

pub(super) async fn assign_with_client(
    authority: &Authority,
    work: &Work,
    client: &reqwest::Client,
) -> Result<u64> {
    let role = work.role()?;
    let bound = if work.discovery.is_some() {
        super::discovery::proof(authority, work).await?
    } else {
        authority
            .bind_assignment(&layout::key(&work.namespace()), work.layout_revision)
            .await?
    };
    let bytes = serde_json::to_vec(work)?;
    let revision = match authority.assignment(&role).await? {
        Some((saved, revision)) if saved == bytes => revision,
        _ => {
            super::discovery::activate(&bound, work).await?;
            bound.assign(&role, bytes, &work.capture).await?.epoch
        }
    };
    activate_assigned(authority, work, client, revision).await?;
    Ok(revision)
}

async fn activate_assigned(
    authority: &Authority,
    work: &Work,
    client: &reqwest::Client,
    revision: u64,
) -> Result<()> {
    let role = work.role()?;
    let response = crate::messaging::command_small(
        client
            .post(
                authority
                    .tls
                    .uri(&work.address, "/api/rust/redo/dispatchers/activate"),
            )
            .timeout(Duration::from_secs(10))
            .json(&Request { role, revision }),
        authority,
        &work.capture,
        "redo/activate",
    )
    .await?;
    ensure!(
        response.status().is_success(),
        "redo actor activation failed: {}",
        response.text()
    );
    Ok(())
}

const ACTIVATE_COHORT_PATH: &str = "/api/rust/redo/dispatchers/activate-cohort";

async fn activate_cohort(
    authority: &Authority,
    capture: &str,
    client: &reqwest::Client,
    cohort: &[(Work, u64)],
) -> Result<()> {
    let (first, _) = cohort.first().context("empty redo writer cohort")?;
    let requests = cohort
        .iter()
        .map(|(work, revision)| {
            Ok(Request {
                role: work.role()?,
                revision: *revision,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let response = crate::messaging::command_small(
        client
            .post(authority.tls.uri(&first.address, ACTIVATE_COHORT_PATH))
            .timeout(Duration::from_secs(10))
            .json(&requests),
        authority,
        capture,
        "redo/activate-cohort",
    )
    .await?;
    if response.status() == StatusCode::NOT_FOUND {
        // A capture running an earlier Rust release accepts individual roles.
        let tables = cohort
            .iter()
            .map(|(work, revision)| (work.shape.table, vec![(work.clone(), *revision)]))
            .collect();
        let parent = authority.clone();
        let client = client.clone();
        ordered_writer_groups(tables, move |_table, jobs| {
            let authority = parent.clone();
            let client = client.clone();
            async move {
                for (work, revision) in &jobs {
                    activate_assigned(&authority, work, &client, *revision).await?;
                }
                Ok(jobs)
            }
        })
        .await?;
        return Ok(());
    }
    ensure!(
        response.status().is_success(),
        "redo writer cohort activation failed: {}",
        response.text()
    );
    log::debug!(
        "redo writer cohort activated capture={capture} roles={}",
        cohort.len()
    );
    Ok(())
}

struct Actor {
    work: Work,
    revision: u64,
    authority: Authority,
    physical: Arc<Physical>,
}
const SQL_CACHE_LIMIT: usize = 64;
const SQL_CACHE_IDLE: Duration = Duration::from_secs(10);
struct CachedSql {
    revision: u64,
    used: Instant,
    connection: sqlx::MySqlConnection,
}
type SqlCache = Arc<Mutex<BTreeMap<(String, String), CachedSql>>>;

pub(super) struct Guard {
    pub work: Work,
    pub authority: Authority,
    _serial: OwnedMutexGuard<()>,
    actor: Arc<Actor>,
    sql: SqlCache,
}
impl Guard {
    pub fn validation(&self, root: &str) -> (std::collections::HashSet<String>, Instant) {
        self.actor.physical.validation.lock().unwrap().begin(root)
    }
    pub fn validated(
        &self,
        root: &str,
        schemas: std::collections::HashSet<String>,
        since: Instant,
    ) {
        self.actor
            .physical
            .validation
            .lock()
            .unwrap()
            .finish(root, schemas, since);
    }
    pub fn take_sql(&self) -> Option<sqlx::MySqlConnection> {
        let key = (
            self.work.namespace(),
            self.work.role().expect("validated redo actor role"),
        );
        let mut cache = self.sql.lock().unwrap();
        cache.retain(|_, entry| entry.used.elapsed() <= SQL_CACHE_IDLE);
        cache
            .remove(&key)
            .filter(|entry| entry.revision == self.actor.revision)
            .map(|entry| entry.connection)
    }
    pub fn remember_sql(&self, connection: sqlx::MySqlConnection, reused: bool) {
        if reused {
            self.actor
                .physical
                .sql_reuses
                .fetch_add(1, Ordering::Relaxed);
        }
        // Exact actor/revision sockets remain independently owned. The capture
        // keeps at most64 idle sockets across all feeds; reuse requires age<=10s.
        let key = (
            self.work.namespace(),
            self.work.role().expect("validated redo actor role"),
        );
        let mut cache = self.sql.lock().unwrap();
        cache.retain(|_, entry| entry.used.elapsed() <= SQL_CACHE_IDLE);
        cache.remove(&key);
        if cache.len() >= SQL_CACHE_LIMIT {
            let oldest = cache
                .iter()
                .min_by_key(|(_, entry)| entry.used)
                .map(|(key, _)| key.clone())
                .expect("nonempty SQL cache");
            cache.remove(&oldest);
        }
        cache.insert(
            key,
            CachedSql {
                revision: self.actor.revision,
                used: Instant::now(),
                connection,
            },
        );
    }
    pub fn committed(&self, ts: u64, bytes: u64) {
        if self
            .actor
            .physical
            .checkpoint
            .fetch_max(ts, Ordering::Relaxed)
            < ts
        {
            self.actor
                .physical
                .bytes
                .fetch_add(bytes, Ordering::Relaxed);
        }
    }
}
#[derive(Clone)]
pub(crate) struct Registry {
    base: crate::worker::Config,
    authority: Authority,
    source: u64,
    stopped: watch::Receiver<bool>,
    failed: watch::Receiver<bool>,
    actors: Arc<Mutex<Actors>>,
    sql: SqlCache,
    drains: Arc<tokio::sync::Semaphore>,
    drain: crate::presence::drain::Local,
}
impl Registry {
    pub fn new(
        base: crate::worker::Config,
        authority: Authority,
        source: u64,
        stopped: watch::Receiver<bool>,
        failed: watch::Receiver<bool>,
    ) -> Self {
        let registry = Self {
            drain: crate::presence::drain::Local::new(&authority),
            base,
            authority,
            source,
            stopped,
            failed,
            actors: Arc::default(),
            sql: Arc::default(),
            drains: Arc::new(tokio::sync::Semaphore::new(1)),
        };
        let monitor = registry.clone();
        tokio::spawn(async move {
            let mut stopped = monitor.stopped.clone();
            let mut failed = monitor.failed.clone();
            let mut timer = tokio::time::interval(Duration::from_secs(2));
            loop {
                tokio::select! {_=stopped.changed()=>break,_=failed.changed()=>break,_=timer.tick()=>{monitor.prune().await;}}
            }
            *monitor.actors.lock().unwrap() = Actors::default();
            monitor.sql.lock().unwrap().clear();
        });
        registry
    }
    pub(crate) fn with_drain(mut self, drain: crate::presence::drain::Local) -> Self {
        self.drain = drain;
        self
    }
    async fn refresh_drain(&self) -> Result<()> {
        self.drain
            .observe(&self.authority.drain_target(self.source).await?)?;
        Ok(())
    }
    pub fn router(self) -> Router {
        let local = self.authority.local_capture_id.clone();
        Router::new()
            .route("/api/rust/redo/dispatchers/activate", post(activate))
            .route(ACTIVATE_COHORT_PATH, post(activate_writer_cohort))
            .route("/api/rust/redo/dispatchers", get(list))
            .route(super::topology::PATH, post(closing::serve))
            .route(super::retirement::PATH, post(retiring::serve))
            .with_state(self)
            .layer(axum::middleware::from_fn_with_state(
                local,
                crate::messaging::reply,
            ))
    }
    async fn validate(&self, request: &Request) -> Result<Assigned> {
        ensure!(
            !*self.stopped.borrow() && !*self.failed.borrow(),
            "redo capture is stopping"
        );
        let (bytes, revision) = self
            .authority
            .assignment(&request.role)
            .await?
            .context("redo assignment absent")?;
        ensure!(revision == request.revision, "redo assignment changed");
        let work: Work = serde_json::from_slice(&bytes)?;
        ensure!(
            work.role()? == request.role
                && work.source == self.source
                && work.capture == self.authority.capture_id
                && work.parent_epoch > work.coordinator_epoch
                && parent(&work.owner)? == work.parent,
            "invalid redo actor assignment"
        );
        let authority = self
            .authority
            .assigned(
                &request.role,
                revision,
                &work.coordinator,
                work.coordinator_epoch,
            )
            .await?
            .bind_assignment(&work.parent, work.parent_epoch)
            .await?;
        if work.discovery.is_some() {
            let authority = super::discovery::proof(&authority, &work).await?;
            return Ok(Assigned {
                work,
                revision: request.revision,
                authority,
            });
        }
        let authority = authority
            .bind_assignment(&layout::key(&work.namespace()), work.layout_revision)
            .await?;
        let (plan, revision) = layout::Plan::load(&authority, &work.namespace()).await?;
        ensure!(
            revision == work.layout_revision,
            "redo actor layout changed"
        );
        if work.shape.table == 0 && work.shape.span.is_none() {
            ensure!(
                work.kind == Kind::Writer
                    && work.shape.replica == "trigger"
                    && parent(&work.owner)? == work.parent
                    && maintainer(&authority, &work.meta(0, 0), work.parent_epoch).await?
                        == work.capture,
                "invalid redo table trigger assignment"
            );
        } else {
            plan.verify(
                &layout::Assignment {
                    table: work.shape.table,
                    replica: work.shape.replica.clone(),
                    revision,
                },
                work.shape.span.as_ref(),
                &work.capture,
            )?;
        }
        Ok(Assigned {
            work,
            revision: request.revision,
            authority,
        })
    }
    pub(super) async fn acquire(&self, role: &str, revision: u64, kind: Kind) -> Result<Guard> {
        ensure!(
            !*self.stopped.borrow() && !*self.failed.borrow(),
            "redo capture is stopping"
        );
        let actor = self.wait(role, revision).await?;
        ensure!(
            actor.work.discovery.is_none(),
            "discovered redo Writer has no data delivery authority"
        );
        ensure!(actor.work.kind == kind, "redo dispatcher kind changed");
        ensure!(
            !actor.physical.closing.load(Ordering::Acquire),
            "redo dispatcher is closing"
        );
        let serial = actor.physical.queue.clone().lock_owned().await;
        ensure!(
            !actor.physical.closing.load(Ordering::Acquire),
            "redo dispatcher is closing"
        );
        actor.authority.check().await?;
        Ok(Guard {
            work: actor.work.clone(),
            authority: actor.authority.clone(),
            _serial: serial,
            actor,
            sql: self.sql.clone(),
        })
    }
}
async fn activate(
    State(registry): State<Registry>,
    Json(request): Json<Request>,
) -> Result<Json<Value>, (StatusCode, String)> {
    let state = registry
        .install(&request)
        .await
        .map_err(|e| (StatusCode::CONFLICT, format!("{e:#}")))?;
    Ok(Json(json!({"revision":request.revision,"state":state})))
}

async fn activate_writer_cohort(
    State(registry): State<Registry>,
    Json(requests): Json<Vec<Request>>,
) -> Result<Json<Value>, (StatusCode, String)> {
    let unique_roles = requests
        .iter()
        .map(|request| request.role.as_str())
        .collect::<std::collections::BTreeSet<_>>()
        .len();
    if requests.is_empty()
        || requests.len() > crate::presence::MAX_AUTHORITY_COHORT
        || unique_roles != requests.len()
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "invalid redo activation cohort".into(),
        ));
    }

    // The cohort shares one acknowledgement. Individual roles still validate
    // their assigned revision and own their physical writer lifecycle.
    let count = requests.len();
    let mut tasks = tokio::task::JoinSet::new();
    for request in requests {
        let registry = registry.clone();
        tasks.spawn(async move { registry.install(&request).await });
    }
    while let Some(result) = tasks.join_next().await {
        result
            .map_err(anyhow::Error::from)
            .and_then(|installed| installed)
            .map_err(|error| (StatusCode::CONFLICT, format!("{error:#}")))?;
    }
    Ok(Json(json!({"activated": count})))
}
async fn list(State(registry): State<Registry>) -> Json<Value> {
    let (items, operators) = registry.reports().await;
    let (preparing, removing, closures) = registry.topology_reports().await;
    let retiring = registry.retirement_reports().await;
    let items = items.into_iter().chain(preparing).collect::<Vec<_>>();
    let operators = operators
        .into_iter()
        .chain(removing)
        .chain(retiring)
        .collect::<Vec<_>>();
    Json(
        json!({"capture_id":registry.authority.capture_id,"items":items,"operators":operators,"closures":closures}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Deserialize)]
    struct ScheduledRecording {
        before: layout::Plan,
        after: layout::Plan,
        work: Work,
        assignment_key: String,
    }

    fn scheduled_recording() -> ScheduledRecording {
        serde_json::from_str(include_str!(
            "actors/scheduled_inventory_native_recording.json"
        ))
        .unwrap()
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_whole_redo_writer_cohort_rebinds_exact_roles_and_keeps_physical_instances() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let token = uuid::Uuid::new_v4().to_string();
        let (failed, failure) = watch::channel(false);
        let (stop, stopped) = watch::channel(false);
        let mut presence = crate::presence::Presence::register(
            &endpoint,
            &format!("redo-writer-cohort-{token}"),
            &address,
            failed,
        )
        .await
        .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        let pd = crate::source::Pd::connect(&endpoint).await.unwrap();
        let feed = format!("{}:managed:{token}:cohort", pd.cluster_id);
        let owner = format!("{feed}/redo/generation");
        let parent=root.assign(&feed,serde_json::to_vec(&json!({"run":true,"coordinator":root.capture_id,"coordinator_epoch":root.coordinator_epoch,"capture":root.local_capture_id,"binding":{"cluster_id":pd.cluster_id},"entry":{"state":"normal","generation":"generation","redo":{"level":"eventual"}}})).unwrap(),&root.local_capture_id).await.unwrap();
        let meta = Meta {
            version: 1,
            id: token,
            base: 10,
            checkpoint: 10,
            resolved: 10,
            retained_from: None,
            capture: json!({"owner":owner,"cluster_id":pd.cluster_id}),
        };
        let namespace = format!("{}:redo:{}", pd.cluster_id, meta.id);
        let registry = Registry::new(
            crate::worker::Config::from_env().unwrap(),
            presence.registration(),
            pd.cluster_id,
            stopped,
            failure,
        );
        let served = registry.clone();
        let server =
            tokio::spawn(async move { axum::serve(listener, served.router()).await.unwrap() });
        let job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let layout_for = |id: i64| {
            let mut info = job["binlog"]["TableInfo"].clone();
            info["id"] = id.into();
            let table = crate::codec::Table::from_value(&info, "test", "cohort").unwrap();
            let (start, end) = table.spans()[0].clone();
            layout::Layout {
                physical: vec![id],
                spans: vec![layout::Replica {
                    id: format!("replica-{id}"),
                    capture: root.local_capture_id.clone(),
                    span: crate::source::Span {
                        table_id: id,
                        start,
                        end,
                    },
                }],
            }
        };
        let mut plan = layout::Plan::default();
        plan.tables.insert(101, layout_for(101));
        plan.tables.insert(102, layout_for(102));
        let rev = plan.commit(&parent, &namespace, 0).await.unwrap();
        let http = client(&parent.tls).unwrap();
        let first = bind_writer_layout(&parent, &meta, &plan, rev, &http, false)
            .await
            .unwrap();
        assert_eq!(first.len(), 2);
        assert_eq!(first[0].1, first[1].1);
        let mut prior = Vec::new();
        for (work, revision) in first {
            let role = work.role().unwrap();
            let guard = tokio::time::timeout(
                Duration::from_secs(5),
                registry.acquire(&role, revision, Kind::Writer),
            )
            .await
            .unwrap()
            .unwrap();
            prior.push((
                work,
                revision,
                guard.actor.physical.instance,
                guard.authority.clone(),
            ));
        }
        // A transient ownership check failure fences only this delivery handle.
        // A fresh activation must revalidate the unchanged assignment in PD.
        let (work, revision, _, fenced) = &prior[0];
        let role = work.role().unwrap();
        let physical = registry
            .wait(&role, *revision)
            .await
            .unwrap()
            .physical
            .clone();
        fenced.fail();
        assert!(registry
            .acquire(&role, *revision, Kind::Writer)
            .await
            .is_err());
        registry.prune().await;
        registry
            .install(&Request {
                role: role.clone(),
                revision: *revision,
            })
            .await
            .unwrap();
        {
            let guard = registry
                .acquire(&role, *revision, Kind::Writer)
                .await
                .unwrap();
            assert!(Arc::ptr_eq(&physical, &guard.actor.physical));
            assert!(fenced.is_fenced());
            guard.authority.check().await.unwrap();
        }
        plan.tables.insert(103, layout_for(103));
        let next = plan.commit(&parent, &namespace, rev).await.unwrap();
        let second = bind_writer_layout(&parent, &meta, &plan, next, &http, false)
            .await
            .unwrap();
        assert_eq!(second.len(), 3);
        assert!(second
            .iter()
            .all(|(_, r)| *r == second[0].1 && *r > prior[0].1));
        for (work, revision) in second {
            let role = work.role().unwrap();
            let guard = tokio::time::timeout(
                Duration::from_secs(5),
                registry.acquire(&role, revision, Kind::Writer),
            )
            .await
            .unwrap()
            .unwrap();
            if let Some((old, old_revision, instance, old_authority)) =
                prior.iter().find(|x| x.0.shape.table == work.shape.table)
            {
                assert_eq!(old.shape, work.shape);
                assert_eq!(*instance, guard.actor.physical.instance);
                assert!(old_authority.check().await.is_err());
                assert!(registry
                    .install(&Request {
                        role: role.clone(),
                        revision: *old_revision
                    })
                    .await
                    .is_err());
            }
            assert_eq!(guard.work.layout_revision, next);
            guard.authority.check().await.unwrap();
        }
        let stale = Request {
            role: prior[0].0.role().unwrap(),
            revision: prior[0].1,
        };
        let url = format!("http://{address}{ACTIVATE_COHORT_PATH}");
        let rejected = http.post(&url).json(&[&stale]).send().await.unwrap();
        assert_eq!(rejected.status(), StatusCode::CONFLICT);
        let duplicate = http
            .post(&url)
            .json(&[&stale, &stale])
            .send()
            .await
            .unwrap();
        assert_eq!(duplicate.status(), StatusCode::BAD_REQUEST);
        stop.send_replace(true);
        presence.close().await;
        server.abort();
        let _ = server.await;
        println!("REDO_WHOLE_WRITER_COHORT_NATIVE exact_revision=true stale_role_rejected=true physical_instances_retained=true duplicate_batch_rejected=true");
    }
    #[tokio::test]
    async fn writer_activation_parallelizes_distinct_tables_and_keeps_layout_order() {
        use std::sync::atomic::AtomicUsize;
        let recording = scheduled_recording();
        let groups = recording
            .before
            .tables
            .into_iter()
            .map(|(table, layout)| (table, layout.spans))
            .collect::<Vec<_>>();
        assert!(groups.len() > WRITER_TABLE_CONCURRENCY);
        let expected = groups
            .iter()
            .flat_map(|(table, replicas)| {
                replicas
                    .iter()
                    .map(move |replica| (*table, replica.id.clone()))
            })
            .collect::<Vec<_>>();
        let first = groups
            .iter()
            .take(WRITER_TABLE_CONCURRENCY)
            .map(|(table, _)| *table)
            .collect::<std::collections::BTreeSet<_>>();
        let first = Arc::new(first);
        let barrier = Arc::new(tokio::sync::Barrier::new(WRITER_TABLE_CONCURRENCY));
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let task_active = active.clone();
        let task_peak = peak.clone();
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            ordered_writer_groups(groups, move |table, replicas| {
                let first = first.clone();
                let barrier = barrier.clone();
                let active = task_active.clone();
                let peak = task_peak.clone();
                async move {
                    let current = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(current, Ordering::SeqCst);
                    if first.contains(&table) {
                        barrier.wait().await;
                    }
                    // Distinct table completions can arrive out of order.
                    tokio::task::yield_now().await;
                    let result = replicas
                        .into_iter()
                        .map(|replica| (table, replica.id))
                        .collect();
                    active.fetch_sub(1, Ordering::SeqCst);
                    Ok(result)
                }
            }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result, expected);
        assert_eq!(peak.load(Ordering::SeqCst), WRITER_TABLE_CONCURRENCY);
        assert_eq!(active.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn accepted_redo_inventory_survives_native_topology_reconfiguration() {
        use sha2::{Digest, Sha256};

        let recording = scheduled_recording();
        let work = recording.work;
        let meta = work.meta(1, 2);
        let role = work.role().unwrap();
        assert!(recording
            .assignment_key
            .ends_with(&format!("{:x}", Sha256::digest(role.as_bytes()))));
        let physical = work.shape.span.as_ref().unwrap().table_id;
        for (plan, count) in [(&recording.before, 32), (&recording.after, 22)] {
            assert_eq!(plan.tables.len(), 10);
            let mut absent = BTreeMap::new();
            include_scheduled_ranges(&meta, plan, Kind::Writer, &mut absent).unwrap();
            assert_eq!(absent.len(), count + 1);
            assert!(absent.values().all(|(node, _)| node.is_empty()));
            assert_eq!(absent.values().filter(|(_, table)| *table == 0).count(), 1);
            assert_eq!(absent[&role].1, physical);

            let mut observed = BTreeMap::from([
                (role.clone(), (work.capture.clone(), physical)),
                ("actual-discovery".into(), (work.capture.clone(), 999)),
            ]);
            include_scheduled_ranges(&meta, plan, Kind::Writer, &mut observed).unwrap();
            assert_eq!(observed.len(), count + 2);
            assert_eq!(observed[&role], (work.capture.clone(), physical));
            assert_eq!(observed["actual-discovery"].1, 999);

            let mut replay = BTreeMap::new();
            include_scheduled_ranges(&meta, plan, Kind::Replay, &mut replay).unwrap();
            assert_eq!(replay.len(), count);
            assert!(replay
                .values()
                .all(|(node, table)| node.is_empty() && *table > 0));
            let mut replay_work = work.clone();
            replay_work.kind = Kind::Replay;
            assert_eq!(replay[&replay_work.role().unwrap()].1, physical);
        }
    }

    #[test]
    fn accepted_redo_inventory_rejects_inconsistent_identities() {
        let recording = scheduled_recording();
        let meta = recording.work.meta(1, 2);
        let role = recording.work.role().unwrap();
        let mut roles = BTreeMap::from([(role, ("wrong".into(), -1))]);
        assert!(
            include_scheduled_ranges(&meta, &recording.before, Kind::Writer, &mut roles).is_err()
        );

        let mut duplicate = recording.before;
        let layout = duplicate.tables.values_mut().next().unwrap();
        layout.spans.push(layout.spans[0].clone());
        assert!(
            include_scheduled_ranges(&meta, &duplicate, Kind::Writer, &mut BTreeMap::new())
                .is_err()
        );
        let layout = duplicate.tables.values_mut().next().unwrap();
        layout.spans.pop();
        layout.spans[0].span.table_id = -1;
        assert!(
            include_scheduled_ranges(&meta, &duplicate, Kind::Replay, &mut BTreeMap::new())
                .is_err()
        );
    }

    fn assignment() -> Value {
        json!({"run":true,"target":"remote-maintainer","coordinator":"owner",
            "coordinator_epoch":3,"binding":{"cluster_id":7}})
    }

    #[test]
    fn trigger_follows_the_exact_remote_maintainer_parent() {
        assert_eq!(
            parent("7:managed:c:f/redo/generation").unwrap(),
            "7:managed:c:f"
        );
        assert!(parent("7:managed:c:f/redo/").is_err());
        assert_eq!(
            maintainer_record(
                &serde_json::to_vec(&assignment()).unwrap(),
                10,
                10,
                7,
                "owner",
                3
            )
            .unwrap(),
            "remote-maintainer"
        );
        assert!(maintainer_record(
            &serde_json::to_vec(&assignment()).unwrap(),
            9,
            10,
            7,
            "owner",
            3
        )
        .is_err());
    }

    #[test]
    fn trigger_rejects_stopped_foreign_or_missing_parent_targets() {
        let valid = assignment();
        for (field, value) in [
            ("run", json!(false)),
            ("target", json!("")),
            ("coordinator", json!("other")),
            ("coordinator_epoch", json!(4)),
            ("binding", json!({"cluster_id":8})),
        ] {
            let mut changed = valid.clone();
            changed[field] = value;
            assert!(
                maintainer_record(
                    &serde_json::to_vec(&changed).unwrap(),
                    10,
                    10,
                    7,
                    "owner",
                    3
                )
                .is_err(),
                "{field}"
            );
        }
    }
}
