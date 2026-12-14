//! Fenced, bounded native-record transport to the executing SQL capture.
use super::*;
use axum::{
    body::{Body, Bytes},
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
const PATH: &str = "/api/rust/redo/replay/apply";
const WINDOW_PATH: &str = "/api/rust/redo/replay/window";
const ACK_ATTEMPTS: usize = 5;

use crate::redo::actors::{self, Kind, Work};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    root_token: String,
    role: String,
    revision: u64,
    root: u64,
    ts: u64,
    phase: Phase,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WindowHeader {
    root_token: String,
    role: String,
    revision: u64,
    root: u64,
    members: Vec<window::Member>,
}

pub(super) struct Client {
    authority: Authority,
    tls: crate::tls::Transport,
    work: Work,
    revision: u64,
    client: reqwest::Client,
}
impl Client {
    pub async fn window(
        self: Arc<Self>,
        root: u64,
        members: Vec<window::Member>,
        path: &Path,
        stop: watch::Receiver<bool>,
        root_token: String,
    ) -> Result<Option<u64>> {
        let ts = window::validate(root, &members)?;
        for attempt in 0..ACK_ATTEMPTS {
            if *stop.borrow() {
                return Err(crate::worker::Stopped.into());
            }
            self.authority.check().await?;
            match self
                .window_once(
                    root,
                    members.clone(),
                    path,
                    stop.clone(),
                    root_token.clone(),
                )
                .await
            {
                Err(error)
                    if error.is::<crate::messaging::LostReply>() && attempt + 1 < ACK_ATTEMPTS =>
                {
                    self.log_retry("window", root, ts, &root_token, attempt + 1);
                }
                result => return result,
            }
        }
        unreachable!()
    }

    // Reopen the retained input on each attempt. Durable SQL phase receipts
    // recognize the original token, actor revision and complete membership.
    async fn window_once(
        &self,
        root: u64,
        members: Vec<window::Member>,
        path: &Path,
        mut stop: watch::Receiver<bool>,
        root_token: String,
    ) -> Result<Option<u64>> {
        let ts = window::validate(root, &members)?;
        let header = WindowHeader {
            root_token,
            role: self.work.role()?,
            revision: self.revision,
            root,
            members,
        };
        let header_bytes = serde_json::to_vec(&header)?;
        let (send, receive) = mpsc::channel::<std::io::Result<Bytes>>(1);
        let path = path.to_owned();
        let produce = async move {
            let mut bytes = Vec::new();
            packet(&mut bytes, &header_bytes)?;
            send.send(Ok(bytes.into())).await?;
            let mut file = File::open(path)?;
            while let Some(bytes) = next_packet(&mut file)? {
                let mut frame = Vec::new();
                packet(&mut frame, &bytes)?;
                send.send(Ok(frame.into())).await?;
            }
            send.send(Ok(Bytes::from_static(&[0, 0, 0, 0]))).await?;
            Ok::<_, anyhow::Error>(())
        };
        let outgoing = self
            .client
            .post(self.tls.uri(&self.work.address, WINDOW_PATH))
            .body(reqwest::Body::wrap_stream(ReceiverStream::new(receive)));
        let request = async {
            crate::messaging::request(
                outgoing,
                &self.authority,
                &self.work.capture,
                "redo/replay-window",
            )
            .await?
            .send()
            .await
            .map_err(anyhow::Error::from)
        };
        let run = async {
            let (produced, response) = tokio::join!(produce, request);
            let response = crate::messaging::Reply::read_redo(response?).await?;
            if response.status() == StatusCode::NOT_FOUND {
                return Ok(None);
            }
            produced?;
            let status = response.status();
            let value: Value = response.json()?;
            ensure!(status.is_success(), "redo SQL window failed: {value}");
            ensure!(
                value["revision"].as_u64() == Some(self.revision)
                    && value["ts"].as_u64() == Some(ts)
                    && value["phase"] == "insert"
                    && value["window"] == serde_json::to_value(&header.members)?,
                "invalid redo window acknowledgement"
            );
            Ok(Some(
                value["rows"]
                    .as_u64()
                    .context("redo window acknowledgement has no row count")?,
            ))
        };
        tokio::select! {r=run=>r,_=stop.changed()=>Err(crate::worker::Stopped.into())}
    }
    pub async fn new(
        authority: &Authority,
        meta: &Meta,
        replica: &layout::Replica,
        shape: Shape,
        layout_revision: u64,
        downstream: &str,
    ) -> Result<Self> {
        Self::with_client(
            authority,
            meta,
            replica,
            shape,
            layout_revision,
            downstream,
            actors::client(&authority.tls)?,
        )
        .await
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn with_client(
        authority: &Authority,
        meta: &Meta,
        replica: &layout::Replica,
        shape: Shape,
        layout_revision: u64,
        downstream: &str,
        client: reqwest::Client,
    ) -> Result<Self> {
        let work = Work::new(
            authority,
            meta,
            &replica.capture,
            shape,
            layout_revision,
            downstream,
            Kind::Replay,
        )
        .await?;
        let revision = actors::assign_with_client(authority, &work, &client).await?;
        Ok(Self {
            authority: authority.clone(),
            tls: authority.tls.clone(),
            work,
            revision,
            client,
        })
    }
    pub async fn apply(
        self: Arc<Self>,
        root: u64,
        ts: u64,
        phase: Phase,
        path: &Path,
        stop: watch::Receiver<bool>,
        root_token: String,
    ) -> Result<u64> {
        for attempt in 0..ACK_ATTEMPTS {
            if *stop.borrow() {
                return Err(crate::worker::Stopped.into());
            }
            self.authority.check().await?;
            match self
                .apply_once(root, ts, phase, path, stop.clone(), root_token.clone())
                .await
            {
                Err(error)
                    if error.is::<crate::messaging::LostReply>() && attempt + 1 < ACK_ATTEMPTS =>
                {
                    self.log_retry("range", root, ts, &root_token, attempt + 1);
                }
                result => return result,
            }
        }
        unreachable!()
    }

    fn log_retry(&self, kind: &str, root: u64, ts: u64, token: &str, attempt: usize) {
        let token_sha256 = format!("{:x}", Sha256::digest(token.as_bytes()));
        log::info!(
            "retry redo SQL {kind} acknowledgement archive={} capture={} revision={} root={root} ts={ts} token_sha256={token_sha256} attempt={attempt}",
            self.work.archive,
            self.work.capture,
            self.revision
        );
    }

    async fn apply_once(
        &self,
        root: u64,
        ts: u64,
        phase: Phase,
        path: &Path,
        mut stop: watch::Receiver<bool>,
        root_token: String,
    ) -> Result<u64> {
        let header = Header {
            root_token,
            role: self.work.role()?,
            revision: self.revision,
            root,
            ts,
            phase,
        };
        let (send, receive) = mpsc::channel::<std::io::Result<Bytes>>(1);
        let path = path.to_owned();
        let header_bytes = serde_json::to_vec(&header)?;
        let produce = async move {
            let mut bytes = Vec::new();
            packet(&mut bytes, &header_bytes)?;
            send.send(Ok(bytes.into())).await?;
            let mut file = File::open(path)?;
            while let Some(bytes) = next_packet(&mut file)? {
                let mut frame = Vec::new();
                packet(&mut frame, &bytes)?;
                send.send(Ok(frame.into())).await?;
            }
            send.send(Ok(Bytes::from_static(&[0, 0, 0, 0]))).await?;
            Ok::<_, anyhow::Error>(())
        };
        let outgoing = self
            .client
            .post(self.tls.uri(&self.work.address, PATH))
            .body(reqwest::Body::wrap_stream(ReceiverStream::new(receive)));
        let send = async {
            crate::messaging::request(outgoing, &self.authority, &self.work.capture, "redo/replay")
                .await?
                .send()
                .await
                .map_err(anyhow::Error::from)
        };
        let run = async {
            let (_, response) = tokio::try_join!(produce, send)?;
            let response = crate::messaging::Reply::read_redo(response).await?;
            let status = response.status();
            let response: Value = response.json()?;
            ensure!(status.is_success(), "redo SQL range failed: {}", response);
            ensure!(
                response["revision"].as_u64() == Some(self.revision)
                    && response["ts"].as_u64() == Some(ts)
                    && response["phase"] == serde_json::to_value(phase)?,
                "invalid redo range acknowledgement"
            );
            response["rows"]
                .as_u64()
                .context("redo range acknowledgement has no row count")
        };
        tokio::select! {r=run=>r,_=stop.changed()=>Err(crate::worker::Stopped.into())}
    }
}

#[derive(Clone)]
pub(crate) struct Service {
    authority: Authority,
    source: u64,
    directory: PathBuf,
    quota: u64,
    batch_memory: Arc<tokio::sync::Semaphore>,
    batch_bytes: usize,
    actors: actors::Registry,
    stopped: watch::Receiver<bool>,
    failed: watch::Receiver<bool>,
    sessions: Arc<Mutex<BTreeMap<String, Value>>>,
    committed: Arc<Mutex<VecDeque<Value>>>,
    probes: Arc<admission::Probes>,
}
struct Session {
    id: String,
    items: Arc<Mutex<BTreeMap<String, Value>>>,
}
impl Drop for Session {
    fn drop(&mut self) {
        self.items.lock().unwrap().remove(&self.id);
    }
}
impl Service {
    pub fn new(
        authority: Authority,
        source: u64,
        directory: PathBuf,
        sorter: crate::sorter::Spec,
        actors: actors::Registry,
        stopped: watch::Receiver<bool>,
        failed: watch::Receiver<bool>,
    ) -> Self {
        let memory = (sorter.memory_quota_bytes / 16)
            .min(tokio::sync::Semaphore::MAX_PERMITS as u64) as usize;
        Self {
            authority,
            source,
            directory,
            quota: sorter.disk_quota_bytes,
            batch_memory: Arc::new(tokio::sync::Semaphore::new(memory)),
            batch_bytes: (memory / 2).min(64 << 10),
            actors,
            stopped,
            failed,
            sessions: Arc::default(),
            committed: Arc::default(),
            probes: Arc::default(),
        }
    }
    pub fn router(self) -> Router {
        let local = self.authority.local_capture_id.clone();
        Router::new()
            .route(PATH, post(handle))
            .route(WINDOW_PATH, post(handle_window))
            .route("/api/rust/redo/replay/sessions", get(list))
            .layer(axum::extract::DefaultBodyLimit::disable())
            .with_state(self)
            .layer(axum::middleware::from_fn_with_state(
                local,
                crate::messaging::reply,
            ))
    }
    async fn apply(&self, body: Body, window: bool) -> Result<Value> {
        let mut frames = crate::dispatcher::Frames::new(body.into_data_stream());
        let bytes = frames.next(1 << 20).await?;
        let (header, members) = if window {
            let value: WindowHeader = serde_json::from_slice(&bytes)?;
            let ts = window::validate(value.root, &value.members)?;
            (
                Header {
                    root_token: value.root_token,
                    role: value.role,
                    revision: value.revision,
                    root: value.root,
                    ts,
                    phase: Phase::Insert,
                },
                Some(value.members),
            )
        } else {
            (serde_json::from_slice::<Header>(&bytes)?, None)
        };
        ensure!(header.root < header.ts, "invalid redo replay interval");
        let actor = self
            .actors
            .acquire(&header.role, header.revision, Kind::Replay)
            .await?;
        let work = actor.work.clone();
        let authority = actor.authority.clone();
        if let Some(members) = &members {
            ensure!(
                work.shape.span.is_some(),
                "redo windows require source-key geometry"
            );
            let spec = crate::sql_batch::Spec::parse(&work.downstream)?;
            ensure!(
                spec.enabled
                    && spec.max_rows > 1
                    && members.iter().map(|member| member.rows).sum::<u64>()
                        <= spec.max_rows as u64,
                "redo window violates target batching limits"
            );
        }
        let mut spool = Spool::within(
            &self.directory.join("redo-replay"),
            if members.is_some() {
                self.quota.min(window::MAX_BYTES)
            } else {
                self.quota
            },
        )?;
        let path = spool.root.join("input");
        let mut file = super::super::archive::secure_file(&path)?;
        let mut last = 0;
        let mut cursor = members
            .as_deref()
            .map(|members| window::Cursor::new(header.root, members))
            .transpose()?;
        loop {
            let bytes = frames.next(FRAME_LIMIT).await?;
            if bytes.is_empty() {
                break;
            }
            let (seq, record) = decode(&bytes)?;
            if let Some(cursor) = cursor.as_mut() {
                cursor.accept(seq, &record, &work.shape)?;
            } else {
                ensure!(
                    seq > last
                        && record.ts()? == header.ts
                        && record.kind()? == 1
                        && work.shape.accepts(&record)?,
                    "invalid native row in redo SQL range"
                );
            }
            last = seq;
            spool.size += bytes.len() as u64 + 4;
            ensure!(
                spool.size <= spool.quota,
                "redo SQL receiver exceeds sorter disk quota"
            );
            packet(&mut file, &bytes)?;
        }
        frames.finish().await?;
        if let Some(cursor) = &cursor {
            cursor.finish()?;
        }
        // The schema is needed only to validate the complete incoming body.
        // Release it before holding a SQL connection and row-write buffer.
        drop(cursor);
        file.flush()?;
        drop(file);
        authority.check().await?;
        let cached = actor.take_sql();
        let reused = cached.is_some();
        let mut down = if let Some(connection) = cached {
            connection
        } else {
            let mut connection = crate::sql_sink::connect(&work.downstream).await?;
            crate::configure_session(&mut connection).await?;
            connection
        };
        // The serial Actor owns this connection until success. Every early
        // return drops it rather than caching a failed or fenced transaction.
        admission::enter(
            &mut down,
            &work.archive,
            &header.root_token,
            &authority,
            &header.role,
            self.source,
            &work.downstream,
            reused,
            &self.probes,
        )
        .await?;
        if !reused {
            crate::worker::metadata(&mut down).await?;
        }
        let id = super::super::archive::unique_id()?;
        let mut event = json!({"feed":work.owner,"archive":work.archive,"phase":header.phase,"ts":header.ts,"range":work.shape,"capture":work.capture});
        if let Some(members) = &members {
            event["window"] = json!(members);
        }
        self.sessions
            .lock()
            .unwrap()
            .insert(id.clone(), event.clone());
        let _session = Session {
            id,
            items: self.sessions.clone(),
        };
        let (mut validated, validated_at) = actor.validation(&header.root_token);
        // Memory admission never waits while holding a SQL transaction. An
        // exhausted allowance falls back to the existing scalar path. The
        // reservation covers both the row buffer and SQL rendering scratch.
        let _memory = self
            .batch_memory
            .clone()
            .try_acquire_many_owned((self.batch_bytes * 2) as u32)
            .ok();
        let result = if let Some(members) = &members {
            window::apply_file(
                &mut down,
                &work.meta(header.root, header.ts),
                &work.shape,
                header.root,
                members,
                &path,
                Some(&authority),
                Some((&header.root_token, &work.downstream, self.probes.as_ref())),
                &mut validated,
                &work.downstream,
                if _memory.is_some() {
                    self.batch_bytes
                } else {
                    0
                },
            )
            .await
        } else {
            let mut batch = apply::Rows::new(
                &work.downstream,
                if _memory.is_some() {
                    self.batch_bytes
                } else {
                    0
                },
                header.phase == Phase::Delete,
            )?;
            apply_file(
                &mut down,
                &work.meta(header.root, header.ts),
                &work.shape,
                header.root,
                header.ts,
                header.phase,
                &path,
                Some(&authority),
                Some((&header.root_token, &work.downstream, self.probes.as_ref())),
                &mut validated,
                &mut batch,
            )
            .await
        };
        let rows = result?;
        if matches!(header.phase, Phase::Insert) {
            actor.committed(header.ts, spool.size);
        }
        event["rows"] = json!(rows);
        log::info!("redo SQL range committed: {event}");
        {
            let mut committed = self.committed.lock().unwrap();
            committed.push_back(event);
            if committed.len() > 64 {
                committed.pop_front();
            }
        }
        let point = match header.phase {
            Phase::Delete => "ticdc-rs/redo/AfterRangeDeleteCommit",
            Phase::Insert => "ticdc-rs/redo/AfterRangeInsertCommit",
        };
        let mut stopped = self.stopped.clone();
        let mut failed = self.failed.clone();
        tokio::select! {_=crate::failpoints::value(point)=>{},_=stopped.changed()=>return Err(crate::worker::Stopped.into()),_=failed.changed()=>return Err(crate::worker::Stopped.into())}
        authority.check().await?;
        actor.validated(&header.root_token, validated, validated_at);
        actor.remember_sql(down, reused);
        let mut response =
            json!({"revision":header.revision,"ts":header.ts,"phase":header.phase,"rows":rows});
        if let Some(members) = members {
            response["window"] = json!(members);
        }
        Ok(response)
    }
}
async fn handle(State(service): State<Service>, body: Body) -> Response {
    match service.apply(body, false).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":format!("{e:#}")})),
        )
            .into_response(),
    }
}
async fn handle_window(State(service): State<Service>, body: Body) -> Response {
    match service.apply(body, true).await {
        Ok(value) => Json(value).into_response(),
        Err(error) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":format!("{error:#}")})),
        )
            .into_response(),
    }
}
async fn list(State(service): State<Service>) -> Json<Value> {
    Json(
        json!({"capture_id":service.authority.capture_id,"items":service.sessions.lock().unwrap().values().collect::<Vec<_>>(),"committed":*service.committed.lock().unwrap()}),
    )
}
