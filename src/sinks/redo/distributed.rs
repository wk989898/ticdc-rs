//! Range-owned native log writes. Data stays private until the archive
//! publisher has every durable acknowledgement and commits a complete prefix.
use super::{archive, codec, remote::Location, Compression};
use crate::{
    presence::Authority,
    source::{layout, remote::Reconfigure, Span},
};
use anyhow::{ensure, Context, Result};
use axum::{
    extract::State,
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    fs,
    io::{Cursor, Read, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::watch;
pub(super) mod block;

const PATH: &str = "/api/rust/redo/write";

#[derive(Debug)]
pub(super) struct Retry(pub String);
impl std::fmt::Display for Retry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "redo range writer must reconnect: {}", self.0)
    }
}
impl std::error::Error for Retry {}

#[derive(Clone)]
struct Destination {
    work: super::actors::Work,
    assignment: layout::Assignment,
    span: Span,
    actor_revision: u64,
}

pub(super) struct Routing {
    authority: Authority,
    feed: String,
    revision: u64,
    binding_keys: Vec<String>,
    binding_revisions: Vec<u64>,
    retained: super::retirement::index::Snapshot,
    location: Location,
    owner: String,
    destinations: Vec<Destination>,
    trigger: (super::actors::Work, u64),
    client: reqwest::Client,
    control_client: reqwest::Client,
    traffic: Mutex<Vec<u64>>,
    start: u64,
}
impl Routing {
    pub async fn load(
        authority: &Authority,
        feed: &str,
        location: &Location,
        owner: &str,
    ) -> Result<Self> {
        let (plan, revision) = layout::Plan::load(authority, feed).await?;
        let (pending, topology_revision) = super::topology::load(authority, feed).await?;
        ensure!(
            pending.operations.is_empty(),
            Reconfigure("redo source topology is waiting for actual Writer closure")
        );
        let mut destinations = Vec::new();
        let meta = super::managed::meta(location, owner)
            .await?
            .context("redo archive is not published")?;
        let retained = super::retirement::index::Snapshot::load(authority, location, &meta).await?;
        let control_client = super::actors::client(&authority.tls)?;
        for (work, actor_revision) in super::actors::bind_writer_layout(
            authority,
            &meta,
            &plan,
            revision,
            &control_client,
            false,
        )
        .await?
        {
            destinations.push(Destination {
                assignment: layout::Assignment {
                    table: work.shape.table,
                    revision,
                    replica: work.shape.replica.clone(),
                },
                span: work
                    .shape
                    .span
                    .clone()
                    .context("redo Writer span is absent")?,
                work,
                actor_revision,
            });
        }
        let trigger_capture = super::actors::maintainer(authority, &meta, authority.epoch).await?;
        let trigger = super::actors::Work::new(
            authority,
            &meta,
            &trigger_capture,
            super::ranges::Shape {
                table: 0,
                replica: "trigger".into(),
                span: None,
            },
            revision,
            "",
            super::actors::Kind::Writer,
        )
        .await?;
        let trigger_revision =
            super::actors::assign_with_client(authority, &trigger, &control_client).await?;
        let (binding_keys, binding_revisions) = [
            (layout::key(feed), revision),
            (super::topology::key(feed), topology_revision),
        ]
        .into_iter()
        .chain(retained.bindings.iter().cloned())
        .unzip();
        Ok(Self {
            authority: authority.clone(),
            feed: feed.into(),
            revision,
            binding_keys,
            binding_revisions,
            retained,
            location: location.clone(),
            owner: owner.into(),
            traffic: Mutex::new(vec![0; destinations.len()]),
            start: meta.resolved,
            destinations,
            trigger: (trigger, trigger_revision),
            control_client,
            client: authority
                .tls
                .http()
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(30))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
        })
    }
    pub fn destination(&self, table: i64, key: &[u8]) -> Option<usize> {
        self.destinations
            .iter()
            .position(|d| d.assignment.table == table && d.span.contains(key))
    }
    pub(super) fn retained(
        &self,
        record: &codec::Record,
    ) -> Result<Option<super::retirement::index::Matched>> {
        self.retained.matched(record)
    }
    pub(super) fn retirement_target(
        &self,
        target: &super::retirement::protocol::Target,
    ) -> Result<usize> {
        self.destinations
            .iter()
            .position(|destination| {
                destination.work == target.work && destination.actor_revision == target.revision
            })
            .context("retiring redo Writer routing changed")
    }
    pub fn statuses(&self, checkpoint: u64) -> Vec<crate::source::adaptive::Status> {
        let bytes = self.traffic.lock().unwrap();
        self.destinations
            .iter()
            .zip(bytes.iter())
            .map(|(d, bytes)| crate::source::adaptive::Status {
                table: d.assignment.table,
                replica: d.assignment.replica.clone(),
                checkpoint,
                bytes: *bytes,
                working: checkpoint > self.start,
            })
            .collect()
    }
    pub async fn check(&self) -> Result<()> {
        let result = async {
            let bindings = self
                .authority
                .coordinator_assignments(
                    &self.authority.capture_id,
                    self.authority.coordinator_epoch,
                    &self.binding_keys,
                    true,
                )
                .await?;
            ensure!(
                bindings
                    .into_iter()
                    .map(|entry| entry.map_or(0, |(_, r)| r))
                    .eq(self.binding_revisions.iter().copied()),
                Reconfigure("redo source layout changed before publication")
            );
            Ok::<_, anyhow::Error>(())
        }
        .await;
        result.map_err(block::retry)
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn write(
        &self,
        target: Option<usize>,
        name: &str,
        bytes: Vec<u8>,
        compression: Compression,
        remaining: u64,
        concurrency: i64,
        barrier: Option<&block::Barrier>,
    ) -> Result<Written> {
        let (work, actor_revision) = if let Some(barrier) = barrier {
            (&barrier.writer().work, barrier.writer().revision)
        } else {
            let d = &self.destinations[target.context("redo row destination absent")?];
            (&d.work, d.actor_revision)
        };
        let traffic_bytes = bytes.len() as u64;
        let request = Request {
            source: self.feed.split(':').next().unwrap().parse()?,
            feed: self.feed.clone(),
            coordinator: self.authority.capture_id.clone(),
            epoch: self.authority.coordinator_epoch,
            capture: work.capture.clone(),
            assignment: layout::Assignment {
                table: work.shape.table,
                replica: work.shape.replica.clone(),
                revision: self.revision,
            },
            span: work.shape.span.clone(),
            uri: self.location.uri.clone(),
            owner: self.owner.clone(),
            name: name.into(),
            compression,
            remaining,
            concurrency,
            data: STANDARD.encode(bytes),
            actor_revision: Some(actor_revision),
            block: barrier.map(block::Barrier::token),
        };
        let mut acknowledgement = None;
        for attempt in 0..5 {
            self.check().await?;
            let outgoing = self
                .client
                .post(self.authority.tls.uri(&work.address, PATH))
                .json(&request);
            let response =
                crate::messaging::request(outgoing, &self.authority, &work.capture, "redo/write")
                    .await
                    .map_err(|e| Retry(e.to_string()))?
                    .send()
                    .await
                    .map_err(|e| Retry(e.to_string()))?;
            match crate::messaging::Reply::read_redo(response).await {
                Err(error) if error.is::<crate::messaging::LostReply>() && attempt < 4 => {
                    log::info!(
                        "retry redo range acknowledgement feed={} replica={} name={} attempt={}",
                        self.feed,
                        work.shape.replica,
                        name,
                        attempt + 1
                    );
                }
                reply => {
                    acknowledgement = Some(reply.map_err(|e| Retry(e.to_string()))?);
                    break;
                }
            }
        }
        let response = acknowledgement.context("redo range acknowledgement absent")?;
        let status = response.status();
        if status == StatusCode::CONFLICT || status == StatusCode::SERVICE_UNAVAILABLE {
            return Err(Retry(response.text()).into());
        }
        ensure!(
            status.is_success(),
            "redo range writer failed: {}",
            response.text()
        );
        let result: Written = response.json().map_err(|e| Retry(e.to_string()))?;
        ensure!(
            result.capture == work.capture
                && result.name == name
                && result.size > 0
                && result.size <= remaining
                && result.sha.len() == 64,
            "invalid redo writer acknowledgement"
        );
        if let Some(target) = target {
            let mut traffic = self.traffic.lock().unwrap();
            traffic[target] = traffic[target].saturating_add(traffic_bytes);
        }
        Ok(result)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    #[serde(default)]
    actor_revision: Option<u64>,
    source: u64,
    feed: String,
    coordinator: String,
    epoch: u64,
    capture: String,
    assignment: layout::Assignment,
    span: Option<Span>,
    uri: String,
    owner: String,
    name: String,
    compression: Compression,
    remaining: u64,
    concurrency: i64,
    data: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    block: Option<block::Token>,
}
impl Request {
    fn fingerprint(&self) -> Result<String> {
        Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(self)?)))
    }
}

fn completed_write(
    history: &VecDeque<serde_json::Value>,
    fingerprint: &str,
) -> Result<Option<Written>> {
    history
        .iter()
        .find(|entry| entry["request_sha256"] == fingerprint && entry["acknowledged"] == true)
        .map(|entry| serde_json::from_value(entry["segment"].clone()).map_err(Into::into))
        .transpose()
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Written {
    pub capture: String,
    pub name: String,
    pub size: u64,
    pub sha: String,
}

#[derive(Clone)]
pub(crate) struct Service {
    actors: super::actors::Registry,
    authority: Authority,
    source: u64,
    directory: PathBuf,
    stopped: watch::Receiver<bool>,
    failed: watch::Receiver<bool>,
    writes: Arc<Mutex<VecDeque<serde_json::Value>>>,
    locations: Arc<Mutex<VecDeque<Location>>>,
}
impl Service {
    pub fn new(
        actors: super::actors::Registry,
        authority: Authority,
        source: u64,
        directory: PathBuf,
        stopped: watch::Receiver<bool>,
        failed: watch::Receiver<bool>,
    ) -> Self {
        Self {
            actors,
            authority,
            source,
            directory,
            stopped,
            failed,
            writes: Arc::default(),
            locations: Arc::default(),
        }
    }
    pub fn router(self) -> Router {
        let local = self.authority.local_capture_id.clone();
        Router::new()
            .route(PATH, post(write))
            .route("/api/rust/redo/writes", get(writes))
            .route("/api/rust/redo/block", post(block::action))
            .route("/api/rust/redo/blocks", get(block::status))
            .layer(axum::extract::DefaultBodyLimit::max(
                (super::compression::MAX_DECODED as usize * 4 / 3) + (1 << 20),
            ))
            .with_state(self)
            .layer(axum::middleware::from_fn_with_state(
                local,
                crate::messaging::reply,
            ))
    }
    async fn fence(&self, request: &Request, verify_layout: bool) -> Result<()> {
        ensure!(
            !*self.stopped.borrow() && !*self.failed.borrow(),
            "redo writer is stopping"
        );
        let record = self
            .authority
            .coordinator_assignments(
                &request.coordinator,
                request.epoch,
                &[layout::key(&request.feed)],
                !verify_layout,
            )
            .await?
            .pop()
            .context("missing redo layout snapshot response")?;
        ensure!(
            record.as_ref().map_or(0, |(_, revision)| *revision) == request.assignment.revision,
            "redo writer range revision changed"
        );
        // The exact revision was validated before persistence. After the write,
        // the same immutable revision proves the layout is still current.
        if !verify_layout {
            return Ok(());
        }
        let plan: layout::Plan = match record {
            Some((bytes, _)) => serde_json::from_slice(&bytes)?,
            None => Default::default(),
        };
        if request.assignment.table == 0 && request.span.is_none() && request.block.is_some() {
            ensure!(
                request.assignment.replica == "trigger" && request.actor_revision.is_some(),
                "redo trigger has no executing assignment"
            );
            Ok(())
        } else {
            plan.verify(&request.assignment, request.span.as_ref(), &request.capture)
        }
    }
}
async fn writes(State(service): State<Service>) -> Json<serde_json::Value> {
    Json(
        serde_json::json!({"capture_id":service.authority.capture_id,"writes":*service.writes.lock().unwrap()}),
    )
}
type ApiResult<T> = std::result::Result<T, (StatusCode, String)>;
fn persist_error(error: anyhow::Error) -> (StatusCode, String) {
    let status = if error.is::<Retry>()
        || error
            .downcast_ref::<object_store::Error>()
            .is_some_and(|error| matches!(error, object_store::Error::AlreadyExists { .. }))
    {
        StatusCode::CONFLICT
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    };
    (status, format!("{error:#}"))
}
async fn write(
    State(service): State<Service>,
    Json(request): Json<Request>,
) -> ApiResult<Json<Written>> {
    let invalid = |e: anyhow::Error| (StatusCode::UNPROCESSABLE_ENTITY, format!("{e:#}"));
    ensure_request(&service, &request).map_err(invalid)?;
    let actor = if let Some(revision) = request.actor_revision {
        let shape = super::ranges::Shape {
            table: request.assignment.table,
            replica: request.assignment.replica.clone(),
            span: request.span.clone(),
        };
        let role = format!(
            "{}/redo-span/{}",
            request.owner,
            shape.id().map_err(invalid)?
        );
        let actor = service
            .actors
            .acquire(&role, revision, super::actors::Kind::Writer)
            .await
            .map_err(|e| (StatusCode::CONFLICT, format!("{e:#}")))?;
        if actor.work.owner != request.owner
            || actor.work.namespace() != request.feed
            || actor.work.shape != shape
            || actor.work.layout_revision != request.assignment.revision
            || actor.work.coordinator != request.coordinator
            || actor.work.coordinator_epoch != request.epoch
        {
            return Err((
                StatusCode::CONFLICT,
                "redo writer execution assignment changed".into(),
            ));
        }
        Some(actor)
    } else {
        None
    };
    service
        .fence(&request, true)
        .await
        .map_err(|e| (StatusCode::CONFLICT, format!("{e:#}")))?;
    if request.block.is_some() {
        let actor = actor
            .context("redo DDL has no executing actor")
            .map_err(invalid)?;
        return block::segment(&service, &request, &actor)
            .await
            .map(Json)
            .map_err(|error| (StatusCode::CONFLICT, format!("{error:#}")));
    }
    let fingerprint = request.fingerprint().map_err(invalid)?;
    let recovered =
        completed_write(&service.writes.lock().unwrap(), &fingerprint).map_err(invalid)?;
    let recovering = recovered.is_some();
    let result = if let Some(result) = recovered {
        // The receipt is an optimization, not an ownership or durability fence.
        // Its original write completed every fence before the reply was lost.
        owned_archive(&service, &request)
            .await
            .map_err(|e| (StatusCode::CONFLICT, format!("{e:#}")))?;
        result
    } else {
        let result = persist(&service, &request, None)
            .await
            .map_err(persist_error)?;
        log::info!(
            "redo range segment durable capture={} replica={} revision={} name={}",
            request.capture,
            request.assignment.replica,
            request.assignment.revision,
            request.name
        );
        {
            let mut history = service.writes.lock().unwrap();
            if history.len() == 64 {
                history.pop_front();
            }
            history.push_back(serde_json::json!({"feed":request.feed,"assignment":request.assignment,"span":request.span,"segment":result,"request_sha256":fingerprint,"acknowledged":false}));
        }
        result
    };
    let mut stopped = service.stopped.clone();
    let mut failed = service.failed.clone();
    tokio::select! {
        _ = crate::failpoints::value("ticdc-rs/redo/AfterRangePersist") => {},
        _ = stopped.changed() => return Err((StatusCode::CONFLICT, "redo writer stopped before acknowledgement".into())),
        _ = failed.changed() => return Err((StatusCode::CONFLICT, "redo writer fenced before acknowledgement".into())),
    }
    service
        .fence(&request, false)
        .await
        .map_err(|e| (StatusCode::CONFLICT, format!("{e:#}")))?;
    if let Some(actor) = &actor {
        actor
            .authority
            .check()
            .await
            .map_err(|e| (StatusCode::CONFLICT, format!("{e:#}")))?;
    }
    if recovering {
        log::info!(
            "redo range acknowledgement recovered capture={} replica={} revision={} name={}",
            request.capture,
            request.assignment.replica,
            request.assignment.revision,
            request.name
        );
    } else {
        let mut history = service.writes.lock().unwrap();
        if let Some(entry) = history
            .iter_mut()
            .find(|v| v["segment"]["name"] == result.name)
        {
            entry["acknowledged"] = serde_json::json!(true);
        }
    }
    Ok(Json(result))
}
fn ensure_request(service: &Service, request: &Request) -> Result<()> {
    ensure!(
        request.source == service.source && request.capture == service.authority.capture_id,
        "redo write belongs to another source or capture"
    );
    ensure!(
        request.data.len() <= (super::compression::MAX_DECODED as usize * 4 / 3) + 4,
        "redo write exceeds decoded limit"
    );
    Ok(())
}
fn cached_location(locations: &Mutex<VecDeque<Location>>, uri: &str) -> Result<Location> {
    let mut locations = locations.lock().unwrap();
    if let Some(location) = locations.iter().find(|location| location.uri == uri) {
        return Ok(location.clone());
    }
    let location = Location::parse(uri)?;
    // Retain only S3 transport/catalog clients. Every request still loads and
    // verifies current archive metadata below; neither authority nor metadata
    // proofs are cached. Local path and lock checks keep their original path.
    if location.s3 && uri.len() <= 8192 {
        if locations.len() == 8 {
            locations.pop_front();
        }
        locations.push_back(location.clone());
    }
    Ok(location)
}
async fn owned_archive(service: &Service, request: &Request) -> Result<(Location, super::Meta)> {
    let location = cached_location(&service.locations, &request.uri)?;
    let meta = super::managed::meta(&location, &request.owner)
        .await?
        .context("redo archive is not published")?;
    ensure!(
        meta.capture["cluster_id"].as_u64() == Some(request.source)
            && request.feed == format!("{}:redo:{}", request.source, meta.id),
        "redo archive identity changed"
    );
    Ok((location, meta))
}
fn new_private_segment(path: &Path) -> Result<fs::File> {
    archive::secure_file(path).map_err(|error| {
        if error
            .downcast_ref::<std::io::Error>()
            .is_some_and(|error| error.kind() == std::io::ErrorKind::AlreadyExists)
        {
            // A receipt can have left the bounded cache. Never overwrite or
            // acknowledge its private bytes; rewind the unpublished archive.
            Retry("private redo segment already exists; replay from the durable prefix".into())
                .into()
        } else {
            error
        }
    })
}
fn recover_private_segment(path: &Path, bytes: &[u8]) -> Result<fs::File> {
    use std::os::unix::fs::MetadataExt;
    let old = fs::symlink_metadata(path)?;
    ensure!(
        old.is_file() && old.nlink() == 1 && old.len() == bytes.len() as u64,
        "redo DDL recovery requires the original private regular file"
    );
    let mut file = fs::File::open(path)?;
    let opened = file.metadata()?;
    let current = fs::symlink_metadata(path)?;
    ensure!(
        current.is_file()
            && current.nlink() == 1
            && (old.dev(), old.ino()) == (opened.dev(), opened.ino())
            && (current.dev(), current.ino()) == (opened.dev(), opened.ino()),
        "redo DDL private file was replaced"
    );
    let mut actual = Vec::new();
    file.read_to_end(&mut actual)?;
    ensure!(
        actual == bytes,
        "recovered redo DDL segment differs from the original write"
    );
    Ok(file)
}
pub(super) fn validate_range_row(
    record: &codec::Record,
    table_id: i64,
    span: &Span,
    validated_schema: &mut Option<(i64, serde_json::Value)>,
) -> Result<()> {
    let identity = record
        .row_identity()?
        .context("redo range row schema is absent")?;
    let source_key = identity
        .row_key(record)?
        .context("redo range row source identity is absent")?;
    ensure!(
        span.contains(source_key),
        "redo range row is outside its assigned source span"
    );
    let schema = identity.schema.context("redo range row schema is absent")?;
    if !validated_schema
        .as_ref()
        .is_some_and(|(id, saved)| *id == table_id && *saved == schema)
    {
        let table = crate::codec::Table::from_value(&schema, "", "")?;
        ensure!(
            table.id == table_id,
            "redo range row belongs to another table"
        );
        *validated_schema = Some((table_id, schema));
    }
    ensure!(
        record
            .value
            .get("row")
            .get("row")
            .get("table")
            .get("tbl-id")
            .int()?
            == span.table_id,
        "redo range row belongs to another physical table"
    );
    Ok(())
}

async fn persist(
    service: &Service,
    request: &Request,
    block: Option<&block::Intent>,
) -> Result<Written> {
    let (location, meta) = owned_archive(service, request).await?;
    let prefix = format!(
        "ticdc-rs_default_{}_{}_",
        meta.id,
        if block.is_some() { "ddl" } else { "row" }
    );
    let suffix = request
        .name
        .strip_prefix(&prefix)
        .and_then(|s| s.strip_suffix(".log"))
        .context("invalid redo range segment name")?;
    let (max, id) = suffix
        .split_once('_')
        .context("invalid redo range segment name")?;
    let max: u64 = max.parse()?;
    uuid::Uuid::parse_str(id)?;
    ensure!(
        Path::new(&request.name)
            .file_name()
            .and_then(|s| s.to_str())
            == Some(request.name.as_str()),
        "invalid redo segment path"
    );
    let bytes = STANDARD.decode(&request.data)?;
    let mut cursor = Cursor::new(&bytes);
    let mut min = u64::MAX;
    let mut actual_max = 0;
    let mut count = 0;
    let mut validated_schema = None;
    while let Some(record) = codec::read_frame(&mut cursor)? {
        ensure!(
            record.kind()? == if block.is_some() { 2 } else { 1 },
            "redo range record kind differs from its action"
        );
        let ts = record.ts()?;
        ensure!(ts > meta.resolved, "redo range write is already published");
        min = min.min(ts);
        actual_max = actual_max.max(ts);
        count += 1;
        if let Some(block) = block {
            block.check_record(&record)?;
            continue;
        }
        let span = request
            .span
            .as_ref()
            .context("redo row has no source span")?;
        validate_range_row(
            &record,
            request.assignment.table,
            span,
            &mut validated_schema,
        )?;
    }
    ensure!(
        count > 0 && actual_max == max,
        "invalid redo range segment watermark"
    );
    let root = if location.s3 {
        service
            .directory
            .join("redo-writes")
            .join(archive::unique_id()?)
    } else {
        location.root.clone()
    };
    let pending = root.join(format!("{}.pending", request.name));
    let directory = root.clone();
    let compression = request.compression;
    let remaining = request.remaining;
    let recover = block.is_some();
    let (size, sha) = tokio::task::spawn_blocking(move || -> Result<_> {
        fs::create_dir_all(&directory)?;
        let bytes = compression.encode(bytes)?;
        ensure!(
            bytes.len() as u64 <= remaining,
            "redo archive quota exhausted"
        );
        let file = match if recover {
            archive::secure_file(&pending)
        } else {
            new_private_segment(&pending)
        } {
            Ok(mut file) => {
                file.write_all(&bytes)?;
                file
            }
            Err(error)
                if recover
                    && error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::AlreadyExists) =>
            {
                recover_private_segment(&pending, &bytes)?
            }
            Err(error) => return Err(error),
        };
        crate::ticdc_metrics::operations::redo_sync(&file, "segment_fsync")?;
        fs::File::open(directory)?.sync_all()?;
        Ok((bytes.len() as u64, format!("{:x}", Sha256::digest(&bytes))))
    })
    .await??;
    if location.s3 {
        fs::rename(
            root.join(format!("{}.pending", request.name)),
            root.join(&request.name),
        )?;
        location
            .client()
            .await?
            .stage(
                &root,
                &super::remote::Segment {
                    name: request.name.clone(),
                    size,
                    sha: sha.clone(),
                    min_ts: min,
                    max_ts: max,
                    first_seq: 1,
                    last_seq: count,
                },
                request.concurrency,
            )
            .await?;
        fs::remove_file(root.join(&request.name))?;
        fs::remove_dir(&root)?;
    }
    Ok(Written {
        capture: service.authority.capture_id.clone(),
        name: request.name.clone(),
        size,
        sha,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn ddl_private_recovery_requires_identical_bytes_and_an_unshared_regular_file() {
        let root = std::env::temp_dir().join(format!("redo-ddl-recovery-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let path = root.join("segment.pending");
        let mut file = archive::secure_file(&path).unwrap();
        file.write_all(b"durable DDL").unwrap();
        file.sync_all().unwrap();
        drop(file);
        recover_private_segment(&path, b"durable DDL").unwrap();
        assert!(recover_private_segment(&path, b"different!!").is_err());
        let link = root.join("link");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert!(recover_private_segment(&link, b"durable DDL").is_err());
        let hard = root.join("hard");
        fs::hard_link(&path, &hard).unwrap();
        assert!(recover_private_segment(&path, b"durable DDL").is_err());
        assert_eq!(fs::read(&path).unwrap(), b"durable DDL");
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn s3_transport_cache_is_bounded_and_keys_complete_archive_credentials() {
        let cache = Mutex::new(VecDeque::new());
        let uri = "s3://bucket/archive?endpoint=http://127.0.0.1:1&region=us-east-1&provider=minio&access-key=test&secret-access-key=test";
        let first = cached_location(&cache, uri)
            .unwrap()
            .client()
            .await
            .unwrap();
        let second = cached_location(&cache, uri)
            .unwrap()
            .client()
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        let changed = cached_location(&cache, &format!("{uri}&session-token=changed"))
            .unwrap()
            .client()
            .await
            .unwrap();
        assert!(!Arc::ptr_eq(&first, &changed));
        for i in 0..16 {
            let next = uri.replace("/archive?", &format!("/archive_{i}?"));
            cached_location(&cache, &next).unwrap();
            assert!(cache.lock().unwrap().len() <= 8);
        }
        let reopened = cached_location(&cache, uri)
            .unwrap()
            .client()
            .await
            .unwrap();
        assert!(!Arc::ptr_eq(&first, &reopened));
        let count = cache.lock().unwrap().len();
        assert!(
            !cached_location(&cache, "file:///tmp/redo-cache-local-test")
                .unwrap()
                .s3
        );
        assert_eq!(cache.lock().unwrap().len(), count);
    }
    #[test]
    fn an_evicted_receipt_reconnects_without_overwriting_private_segment_bytes() {
        let root = std::env::temp_dir().join(format!("redo-receipt-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let path = root.join("segment.log.pending");
        let bytes = b"a segment persisted before its receipt was evicted";
        let mut file = new_private_segment(&path).unwrap();
        file.write_all(bytes).unwrap();
        file.sync_all().unwrap();
        drop(file);
        let error = new_private_segment(&path).unwrap_err();
        assert!(error.is::<Retry>());
        assert!(!crate::retry::terminal(&error));
        assert_eq!(persist_error(error).0, StatusCode::CONFLICT);
        assert_eq!(fs::read(&path).unwrap(), bytes);
        let error = new_private_segment(&root.join("absent/segment.log.pending")).unwrap_err();
        assert!(!error.is::<Retry>());
        assert_eq!(persist_error(error).0, StatusCode::INTERNAL_SERVER_ERROR);
        let error = object_store::Error::AlreadyExists {
            path: "private/segment.log".into(),
            source: std::io::Error::new(std::io::ErrorKind::AlreadyExists, "private object exists")
                .into(),
        };
        assert_eq!(persist_error(error.into()).0, StatusCode::CONFLICT);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn only_a_completed_exact_redo_request_can_reuse_its_segment_receipt() {
        let value = json!({
            "actor_revision":17,"source":7,"feed":"7:redo:archive",
            "coordinator":"coordinator","epoch":11,"capture":"writer",
            "assignment":{"table":42,"revision":13,"replica":"range"},
            "span":{"table_id":42,"start":[1],"end":[9]},
            "uri":"file:///tmp/redo-test","owner":"parent/redo/epoch",
            "name":"segment.log","compression":"none","remaining":1024,
            "concurrency":1,"data":STANDARD.encode(b"the complete native segment")
        });
        let request: Request = serde_json::from_value(value.clone()).unwrap();
        let fingerprint = request.fingerprint().unwrap();
        let mut history = VecDeque::from([json!({
            "request_sha256":fingerprint,"acknowledged":false,
            "segment":{"capture":"writer","name":"segment.log","size":34,"sha":"a".repeat(64)}
        })]);
        assert!(completed_write(&history, &fingerprint).unwrap().is_none());
        history[0]["acknowledged"] = json!(true);
        let receipt = completed_write(&history, &fingerprint).unwrap().unwrap();
        assert_eq!(receipt.name, request.name);
        assert_eq!(receipt.capture, request.capture);
        for (field, changed) in [
            ("actor_revision", json!(18)),
            ("source", json!(8)),
            ("feed", json!("7:redo:replacement")),
            ("coordinator", json!("replacement")),
            ("epoch", json!(12)),
            ("capture", json!("replacement")),
            (
                "assignment",
                json!({"table":42,"revision":14,"replica":"range"}),
            ),
            ("span", json!({"table_id":42,"start":[2],"end":[9]})),
            ("uri", json!("file:///tmp/replacement")),
            ("owner", json!("parent/redo/replacement")),
            ("name", json!("replacement.log")),
            ("compression", json!("lz4")),
            ("remaining", json!(32)),
            ("concurrency", json!(2)),
            (
                "data",
                json!(STANDARD.encode(b"different data with the same name")),
            ),
        ] {
            let mut changed_request = value.clone();
            changed_request[field] = changed;
            let changed_request: Request = serde_json::from_value(changed_request).unwrap();
            assert!(
                completed_write(&history, &changed_request.fingerprint().unwrap())
                    .unwrap()
                    .is_none(),
                "reused a receipt after changing {field}"
            );
        }
    }
}
