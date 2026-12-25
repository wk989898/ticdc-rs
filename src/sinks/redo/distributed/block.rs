//! Range-owned DDL actions. The publisher retains its old resolved prefix
//! until every current participant has a durable DONE receipt. Receipt slots
//! are reused by ordinal, so changing dispatcher IDs does not grow the journal.
use super::*;
use crate::{catalog::Catalog, codec::Table, source::Pd, worker::Control};
use axum::extract::Query;
use serde_json::{json, Value};
use tokio::task::JoinSet;

pub(in crate::redo) fn retry(error: anyhow::Error) -> anyhow::Error {
    if error.is::<crate::worker::Stopped>() || error.is::<Reconfigure>() {
        error
    } else {
        Retry(format!("{error:#}")).into()
    }
}

pub(in crate::redo) fn digest<T: Serialize>(value: &T) -> Result<String> {
    Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(value)?)))
}
fn key(feed: &str) -> String {
    format!("{feed}/redo-ddl")
}
fn receipt_key(feed: &str, index: usize) -> String {
    format!("{feed}/redo-ddl-receipt/{index}")
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::redo) struct Intent {
    pub ts: u64,
    pub job_sha256: String,
    source: u64,
    archive: String,
    owner: String,
    base: u64,
    layout_revision: u64,
    parent_epoch: u64,
    members_sha256: String,
    member_count: usize,
    writer: String,
    writer_index: usize,
    coordinated: bool,
}
impl Intent {
    pub(in crate::redo) fn check_record(&self, record: &codec::Record) -> Result<()> {
        ensure!(
            record.kind()? == 2 && record.ts()? == self.ts,
            "redo DDL record differs from its pending action"
        );
        if let Some(job) = record.extension()?.and_then(|ext| ext.job) {
            ensure!(
                digest(&job)? == self.job_sha256,
                "redo DDL job differs from its pending action"
            );
        }
        Ok(())
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::redo) struct Token {
    revision: u64,
    index: usize,
}
#[derive(Clone)]
pub(in crate::redo) struct Member {
    pub work: super::super::actors::Work,
    pub revision: u64,
    role: String,
    index: usize,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Ready,
    Writing,
    Written,
    Passed,
    Done,
}
#[derive(Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
struct Prefix {
    count: u64,
    sha256: String,
}
impl Prefix {
    fn push(&mut self, segment: &Written) -> Result<()> {
        self.sha256 = digest(&(&self.sha256, segment))?;
        self.count = self
            .count
            .checked_add(1)
            .context("redo DDL segment count overflow")?;
        Ok(())
    }
}
#[derive(Clone, Serialize, Deserialize)]
pub(in crate::redo) struct Receipt {
    intent_revision: u64,
    role: String,
    actor_revision: u64,
    phase: Phase,
    prefix: Prefix,
    last_request: Option<String>,
    last_segment: Option<Written>,
}
impl Receipt {
    fn matches(&self, token: &Token, role: &str, revision: u64) -> bool {
        self.intent_revision == token.revision
            && self.role == role
            && self.actor_revision == revision
    }
    fn repeated(&self, request: &Request) -> Result<Option<Written>> {
        if let Some(last) = &self.last_segment {
            if last.name == request.name {
                ensure!(
                    self.last_request.as_deref() == Some(&request.fingerprint()?),
                    "redo DDL segment name was reused for different bytes"
                );
                return Ok(Some(last.clone()));
            }
        }
        Ok(None)
    }
}
#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Action {
    Begin,
    Finish,
    Pass,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::redo) struct Command {
    role: String,
    actor_revision: u64,
    token: Token,
    action: Action,
    prefix: Prefix,
}

pub(in crate::redo) struct Barrier {
    authority: Authority,
    feed: String,
    intent: Intent,
    revision: u64,
    members: Vec<Member>,
    prefix: Prefix,
    passing: JoinSet<Result<()>>,
    client: reqwest::Client,
}
fn selected(table: &Table, names: &[(String, String)]) -> bool {
    table.present()
        && names.iter().any(|(db, name)| {
            db.eq_ignore_ascii_case(&table.db) && name.eq_ignore_ascii_case(&table.name)
        })
}
impl Barrier {
    pub(in crate::redo) async fn prepare(
        routing: &Routing,
        catalog: &Catalog,
        job: &Value,
        ts: u64,
        base: u64,
        blocked: &[(String, String)],
    ) -> Result<Self> {
        routing.check().await?;
        let (plan, revision) = layout::Plan::load(&routing.authority, &routing.feed).await?;
        ensure!(
            revision == routing.revision && ts > base,
            "redo DDL source prefix or layout changed"
        );
        let tables = catalog.tables()?;
        let kind = job["type"].as_u64().context("missing DDL kind")?;
        let coordinated = crate::ddl_block::required(kind, &tables, blocked, &plan);
        let writer_table = crate::catalog::ddl_writer(catalog, job, ts)?;
        let make = |work: &super::super::actors::Work, revision| -> Result<Member> {
            Ok(Member {
                work: work.clone(),
                revision,
                role: work.role()?,
                index: 0,
            })
        };
        // Classic managed capture may have no range scheduler. Its trigger
        // owns DDL even for a single unchanged physical table. Once a layout
        // exists, a missing writer is a stale assignment and must still fail.
        let writer = if writer_table == 0 || revision == 0 {
            make(&routing.trigger.0, routing.trigger.1)?
        } else {
            let destination = routing
                .destinations
                .iter()
                .filter(|d| d.assignment.table == writer_table)
                .min_by(|a, b| a.span.start.cmp(&b.span.start))
                .context("redo DDL writer range is absent")?;
            make(&destination.work, destination.actor_revision)?
        };
        let mut members = vec![writer.clone()];
        if coordinated {
            for d in &routing.destinations {
                if tables
                    .iter()
                    .any(|table| table.id == d.assignment.table && selected(table, blocked))
                    && d.work.role()? != writer.role
                {
                    if let Some(closed) =
                        super::super::retirement::closing::retired(&routing.authority, &d.work)
                            .await?
                    {
                        if closed.covers_drop(ts, job)? {
                            continue;
                        }
                    }
                    members.push(make(&d.work, d.actor_revision)?);
                }
            }
            if crate::ddl_block::includes_trigger(kind) && routing.trigger.0.role()? != writer.role
            {
                members.push(make(&routing.trigger.0, routing.trigger.1)?);
            }
        }
        members.sort_by(|a, b| a.role.cmp(&b.role));
        for (index, member) in members.iter_mut().enumerate() {
            member.index = index;
        }
        let writer_index = members
            .iter()
            .position(|member| member.role == writer.role)
            .unwrap();
        let intent = Intent {
            ts,
            job_sha256: digest(job)?,
            source: routing.trigger.0.source,
            archive: routing.trigger.0.archive.clone(),
            owner: routing.owner.clone(),
            base,
            layout_revision: revision,
            parent_epoch: routing.authority.epoch,
            members_sha256: digest(
                &members
                    .iter()
                    .map(|member| (&member.role, &member.work.capture, member.revision))
                    .collect::<Vec<_>>(),
            )?,
            member_count: members.len(),
            writer: writer.role,
            writer_index,
            coordinated,
        };
        let bound = routing
            .authority
            .bind_assignment(&layout::key(&routing.feed), revision)
            .await?;
        let assigned = bound
            .assign(
                &key(&routing.feed),
                serde_json::to_vec(&intent)?,
                &routing.authority.capture_id,
            )
            .await?;
        let client = routing.control_client.clone();
        let mut barrier = Self {
            authority: assigned.clone(),
            feed: routing.feed.clone(),
            intent,
            revision: assigned.epoch,
            members,
            prefix: Prefix::default(),
            passing: JoinSet::new(),
            client,
        };
        let passes = barrier
            .members
            .iter()
            .filter(|member| member.index != writer_index)
            .cloned()
            .collect::<Vec<_>>();
        let client = barrier.client.clone();
        let revision = barrier.revision;
        barrier.passing.spawn(async move {
            let mut passes = passes.into_iter();
            loop {
                let mut tasks = JoinSet::new();
                for member in passes.by_ref().take(8) {
                    let client = client.clone();
                    let authority = assigned.clone();
                    tasks.spawn(async move {
                        send(
                            &client,
                            &authority,
                            &member,
                            revision,
                            Action::Pass,
                            Prefix::default(),
                        )
                        .await
                    });
                }
                if tasks.is_empty() {
                    break;
                }
                while let Some(result) = tasks.join_next().await {
                    result??;
                }
            }
            Ok(())
        });
        Ok(barrier)
    }
    pub(in crate::redo) fn writer(&self) -> &Member {
        &self.members[self.intent.writer_index]
    }
    pub(in crate::redo) fn token(&self) -> Token {
        Token {
            revision: self.revision,
            index: self.intent.writer_index,
        }
    }
    pub(in crate::redo) fn segment(&mut self, written: &Written) -> Result<()> {
        self.prefix.push(written)
    }
    pub(in crate::redo) async fn begin(&self, control: &mut Control, pd: &mut Pd) -> Result<()> {
        maintain(
            &self.authority,
            &self.feed,
            self.intent.base,
            control,
            pd,
            send(
                &self.client,
                &self.authority,
                self.writer(),
                self.revision,
                Action::Begin,
                Prefix::default(),
            ),
        )
        .await
    }
    pub(in crate::redo) async fn finish(
        &mut self,
        control: &mut Control,
        pd: &mut Pd,
    ) -> Result<()> {
        maintain(
            &self.authority,
            &self.feed,
            self.intent.base,
            control,
            pd,
            send(
                &self.client,
                &self.authority,
                self.writer(),
                self.revision,
                Action::Finish,
                self.prefix.clone(),
            ),
        )
        .await?;
        while let Some(result) = maintain(
            &self.authority,
            &self.feed,
            self.intent.base,
            control,
            pd,
            async { Ok(self.passing.join_next().await) },
        )
        .await?
        {
            result??;
        }
        self.verify().await
    }
    pub(in crate::redo) async fn verify(&self) -> Result<()> {
        self.authority.check().await?;
        for members in self.members.chunks(128) {
            let keys = members
                .iter()
                .map(|member| receipt_key(&self.feed, member.index))
                .collect::<Vec<_>>();
            let saved = self.authority.assignments(&keys).await?;
            for (member, saved) in members.iter().zip(saved) {
                let (bytes, _) = saved.context("redo DDL participant has no durable receipt")?;
                let receipt: Receipt = serde_json::from_slice(&bytes)?;
                ensure!(
                    receipt.matches(
                        &Token {
                            revision: self.revision,
                            index: member.index
                        },
                        &member.role,
                        member.revision
                    ) && receipt.phase == Phase::Done,
                    "redo DDL participant has not completed its current action"
                );
                if member.index == self.intent.writer_index {
                    ensure!(
                        receipt.prefix == self.prefix && self.prefix.count > 0,
                        "redo DDL writer acknowledged a different segment prefix"
                    );
                }
            }
        }
        Ok(())
    }
}
async fn maintain<F: std::future::Future<Output = Result<T>>, T>(
    authority: &Authority,
    feed: &str,
    base: u64,
    control: &mut Control,
    pd: &mut Pd,
    future: F,
) -> Result<T> {
    tokio::pin!(future);
    let mut timer = tokio::time::interval(Duration::from_millis(250));
    loop {
        tokio::select! { biased;
            _ = control.cancelled() => return Err(crate::worker::Stopped.into()),
            result = &mut future => return result,
            _ = timer.tick() => { authority.check().await?; control.maintain(pd, feed, base).await?; }
        }
    }
}
async fn send(
    client: &reqwest::Client,
    authority: &Authority,
    member: &Member,
    revision: u64,
    action: Action,
    prefix: Prefix,
) -> Result<()> {
    let request = Command {
        role: member.role.clone(),
        actor_revision: member.revision,
        token: Token {
            revision,
            index: member.index,
        },
        action,
        prefix,
    };
    for attempt in 0..5 {
        authority.check().await?;
        let response = crate::messaging::request(
            client
                .post(
                    authority
                        .tls
                        .uri(&member.work.address, "/api/rust/redo/block"),
                )
                .json(&request),
            authority,
            &member.work.capture,
            "redo/block",
        )
        .await?
        .send()
        .await?;
        match crate::messaging::Reply::read_redo(response).await {
            Err(error) if error.is::<crate::messaging::LostReply>() && attempt < 4 => continue,
            reply => {
                let reply = reply?;
                ensure!(
                    reply.status().is_success(),
                    "redo block action failed: {}",
                    reply.text()
                );
                let receipt: Receipt = reply.json()?;
                ensure!(
                    receipt.matches(&request.token, &member.role, member.revision),
                    "redo block acknowledgement belongs to another actor or event"
                );
                return Ok(());
            }
        }
    }
    unreachable!()
}

struct Current {
    intent: Intent,
    authority: Authority,
    token: Token,
    role: String,
    revision: u64,
    receipt: Option<Receipt>,
    feed: String,
}
impl Current {
    async fn load(
        actor: &super::super::actors::Guard,
        token: &Token,
        revision: u64,
    ) -> Result<Self> {
        let feed = actor.work.namespace();
        let (bytes, epoch) = actor
            .authority
            .assignment(&key(&feed))
            .await?
            .context("redo DDL intent is absent")?;
        ensure!(epoch == token.revision, "redo DDL intent was replaced");
        let intent: Intent = serde_json::from_slice(&bytes)?;
        let role = actor.work.role()?;
        ensure!(
            intent.source == actor.work.source
                && intent.archive == actor.work.archive
                && intent.owner == actor.work.owner
                && intent.layout_revision == actor.work.layout_revision
                && intent.parent_epoch == actor.work.parent_epoch
                && token.index < intent.member_count,
            "redo DDL action belongs to another source generation"
        );
        ensure!(
            (token.index == intent.writer_index) == (role == intent.writer),
            "redo DDL writer identity changed"
        );
        // A DDL action may be paused while owning the retiring queue. Its
        // unpublished action must yield to accepted topology intent before
        // that intent can drain the queue and commit a new layout.
        let (pending, topology_revision) =
            super::super::topology::load(&actor.authority, &feed).await?;
        ensure!(
            pending.operations.is_empty(),
            Reconfigure("redo DDL interrupted by pending Writer topology")
        );
        let authority = actor
            .authority
            .bind_assignments(&[
                (key(&feed), epoch),
                (super::super::topology::key(&feed), topology_revision),
            ])
            .await?;
        let receipt = authority
            .assignment(&receipt_key(&feed, token.index))
            .await?
            .map(|(bytes, _)| serde_json::from_slice::<Receipt>(&bytes))
            .transpose()?
            .filter(|receipt| receipt.matches(token, &role, revision));
        Ok(Self {
            intent,
            authority,
            token: token.clone(),
            role,
            revision,
            receipt,
            feed,
        })
    }
    fn receipt(&self, phase: Phase) -> Receipt {
        self.receipt.clone().unwrap_or(Receipt {
            intent_revision: self.token.revision,
            role: self.role.clone(),
            actor_revision: self.revision,
            phase,
            prefix: Prefix::default(),
            last_request: None,
            last_segment: None,
        })
    }
    async fn save(&mut self, mut receipt: Receipt, phase: Phase, capture: &str) -> Result<()> {
        receipt.phase = phase;
        self.authority
            .assign(
                &receipt_key(&self.feed, self.token.index),
                serde_json::to_vec(&receipt)?,
                capture,
            )
            .await?;
        self.receipt = Some(receipt);
        Ok(())
    }
    async fn wait(&self, service: &Service, point: &str) -> Result<()> {
        let name = format!("ticdc-rs/dispatcher/{point}");
        let future = crate::failpoints::value(&name);
        tokio::pin!(future);
        let mut stopped = service.stopped.clone();
        let mut failed = service.failed.clone();
        let mut timer = tokio::time::interval(Duration::from_millis(250));
        loop {
            tokio::select! { biased;
                _ = crate::presence::fenced(&mut stopped) => anyhow::bail!("redo DDL actor stopped"),
                _ = crate::presence::fenced(&mut failed) => anyhow::bail!("redo DDL actor fenced"),
                _ = &mut future => { self.authority.check().await?; return Ok(()); },
                _ = timer.tick() => { self.authority.check().await?; }
            }
        }
    }
}
pub(in crate::redo) async fn action(
    State(service): State<Service>,
    Json(request): Json<Command>,
) -> ApiResult<Json<Receipt>> {
    let run = async {
        let actor = service.actors.acquire(&request.role, request.actor_revision, super::super::actors::Kind::Writer).await?;
        let mut current = Current::load(&actor, &request.token, request.actor_revision).await?;
        let writer = request.token.index == current.intent.writer_index;
        match request.action {
            Action::Begin => {
                ensure!(writer, "PASS participant cannot begin the DDL write");
                if current.receipt.is_none() {
                    current.wait(&service, "BlockOrWaitBeforeDealWithDDL").await?;
                    if current.intent.coordinated {
                        log::info!("pending event get the action dispatcher={} mode=1 innerAction=0 pendingEventCommitTs={}", actor.work.shape.replica, current.intent.ts);
                        current.wait(&service, "BlockOrWaitBeforeWrite").await?;
                    }
                    current.save(current.receipt(Phase::Ready), Phase::Ready, &actor.work.capture).await?;
                }
            },
            Action::Finish => {
                ensure!(writer, "PASS participant cannot finish the DDL write");
                let receipt = current.receipt.as_ref().context("redo DDL writer was not admitted")?;
                ensure!(receipt.prefix == request.prefix && request.prefix.count > 0, "redo DDL segment prefix is incomplete");
                if receipt.phase != Phase::Done {
                    current.save(receipt.clone(), Phase::Written, &actor.work.capture).await?;
                    if current.intent.coordinated { current.wait(&service, "BlockOrWaitReportAfterWrite").await?; }
                    current.save(current.receipt(Phase::Done), Phase::Done, &actor.work.capture).await?;
                }
            },
            Action::Pass => {
                ensure!(!writer && current.intent.coordinated, "invalid redo DDL PASS action");
                if current.receipt.is_none() {
                    current.wait(&service, "BlockOrWaitBeforeDealWithDDL").await?;
                    log::info!("pending event get the action dispatcher={} mode=1 innerAction=1 pendingEventCommitTs={}", actor.work.shape.replica, current.intent.ts);
                    current.wait(&service, "BlockOrWaitBeforePass").await?;
                    current.save(current.receipt(Phase::Passed), Phase::Passed, &actor.work.capture).await?;
                }
                if current.receipt.as_ref().unwrap().phase != Phase::Done {
                    current.wait(&service, "BlockAfterPass").await?;
                    current.save(current.receipt(Phase::Done), Phase::Done, &actor.work.capture).await?;
                }
            }
        }
        current.authority.check().await?;
        Ok::<_, anyhow::Error>(Json(current.receipt.context("redo DDL action has no durable result")?))
    }.await;
    run.map_err(|error| (StatusCode::CONFLICT, format!("{error:#}")))
}
pub(super) async fn segment(
    service: &Service,
    request: &Request,
    actor: &super::super::actors::Guard,
) -> Result<Written> {
    let token = request
        .block
        .as_ref()
        .context("redo DDL segment has no block token")?;
    let mut current = Current::load(
        actor,
        token,
        request
            .actor_revision
            .context("redo DDL actor revision absent")?,
    )
    .await?;
    ensure!(
        token.index == current.intent.writer_index,
        "redo DDL segment reached a PASS participant"
    );
    let mut receipt = current
        .receipt
        .clone()
        .context("redo DDL segment preceded WRITE admission")?;
    if let Some(written) = receipt.repeated(request)? {
        current.authority.check().await?;
        return Ok(written);
    }
    ensure!(
        matches!(receipt.phase, Phase::Ready | Phase::Writing),
        "redo DDL write was already completed"
    );
    let written = persist(service, request, Some(&current.intent)).await?;
    receipt.prefix.push(&written)?;
    receipt.last_request = Some(request.fingerprint()?);
    receipt.last_segment = Some(written.clone());
    current
        .save(receipt, Phase::Writing, &actor.work.capture)
        .await?;
    log::info!(
        "redo DDL segment durable capture={} dispatcher={} intent={} ts={} name={}",
        actor.work.capture,
        actor.work.shape.replica,
        token.revision,
        current.intent.ts,
        written.name
    );
    Ok(written)
}
#[derive(Deserialize)]
pub(in crate::redo) struct StatusQuery {
    feed: String,
}
pub(in crate::redo) async fn status(
    State(service): State<Service>,
    Query(query): Query<StatusQuery>,
) -> ApiResult<Json<Value>> {
    let run = async {
        ensure!(
            query.feed.starts_with(&format!("{}:redo:", service.source)),
            "redo DDL status belongs to another source"
        );
        let Some((bytes, revision)) = service.authority.assignment(&key(&query.feed)).await? else {
            return Ok(json!({"intent":null,"receipts":[]}));
        };
        let intent: Intent = serde_json::from_slice(&bytes)?;
        let mut receipts = Vec::new();
        for start in (0..intent.member_count).step_by(128) {
            let keys = (start..(start + 128).min(intent.member_count))
                .map(|index| receipt_key(&query.feed, index))
                .collect::<Vec<_>>();
            for saved in service
                .authority
                .assignments(&keys)
                .await?
                .into_iter()
                .flatten()
            {
                let receipt: Receipt = serde_json::from_slice(&saved.0)?;
                if receipt.intent_revision == revision {
                    receipts.push(receipt);
                }
            }
        }
        Ok::<_, anyhow::Error>(json!({"intent":intent,"revision":revision,"receipts":receipts}))
    }
    .await;
    run.map(Json)
        .map_err(|error| (StatusCode::CONFLICT, format!("{error:#}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::redo::codec::{Extension, Record};

    fn intent() -> Intent {
        Intent {
            ts: 42,
            job_sha256: digest(&json!({"type":5,"id":7})).unwrap(),
            source: 7,
            archive: "archive".into(),
            owner: "owner".into(),
            base: 41,
            layout_revision: 17,
            parent_epoch: 13,
            members_sha256: "members".into(),
            member_count: 2,
            writer: "writer".into(),
            writer_index: 0,
            coordinated: true,
        }
    }
    fn record(ts: u64, job: Value) -> Record {
        Record::ddl(
            "db",
            "t",
            11,
            ts,
            5,
            "ALTER TABLE db.t ADD COLUMN n INT",
            Extension {
                job: Some(job),
                ..Default::default()
            },
        )
        .unwrap()
    }
    #[test]
    fn ddl_segments_cannot_cross_event_identity_or_commit_timestamp() {
        let intent = intent();
        let job = json!({"type":5,"id":7});
        let original = record(42, job.clone());
        intent.check_record(&original).unwrap();
        assert!(intent.check_record(&record(43, job)).is_err());
        assert!(intent
            .check_record(&record(42, json!({"type":5,"id":8})))
            .is_err());
        let mut bytes = Vec::new();
        codec::write_frame(&mut bytes, &original).unwrap();
        let decoded = codec::read_frame(&mut Cursor::new(bytes)).unwrap().unwrap();
        intent.check_record(&decoded).unwrap();
    }
    #[test]
    fn segment_prefix_proves_order_contents_and_complete_membership() {
        let a = Written {
            capture: "a".into(),
            name: "a.log".into(),
            size: 7,
            sha: "a".repeat(64),
        };
        let b = Written {
            capture: "a".into(),
            name: "b.log".into(),
            size: 9,
            sha: "b".repeat(64),
        };
        let mut original = Prefix::default();
        original.push(&a).unwrap();
        original.push(&b).unwrap();
        let mut reordered = Prefix::default();
        reordered.push(&b).unwrap();
        reordered.push(&a).unwrap();
        assert!(original != reordered);
        let mut missing = Prefix::default();
        missing.push(&a).unwrap();
        assert!(original != missing);
        let mut changed = b.clone();
        changed.sha = "c".repeat(64);
        missing.push(&changed).unwrap();
        assert!(original != missing);
        let saved: Prefix =
            serde_json::from_slice(&serde_json::to_vec(&original).unwrap()).unwrap();
        assert!(saved == original);
    }
    #[test]
    fn durable_done_receipts_are_bound_to_intent_actor_and_exact_request() {
        let token = Token {
            revision: 19,
            index: 0,
        };
        let request:Request = serde_json::from_value(json!({
            "actor_revision":17,"source":7,"feed":"7:redo:archive","coordinator":"coordinator","epoch":11,"capture":"writer",
            "assignment":{"table":42,"revision":13,"replica":"range"},"span":{"table_id":42,"start":[1],"end":[9]},
            "uri":"file:///tmp/redo-test","owner":"parent/redo/epoch","name":"segment.log","compression":"none",
            "remaining":1024,"concurrency":1,"data":"bytes","block":{"revision":19,"index":0}
        })).unwrap();
        let written = Written {
            capture: "writer".into(),
            name: request.name.clone(),
            size: 7,
            sha: "a".repeat(64),
        };
        let receipt = Receipt {
            intent_revision: 19,
            role: "writer".into(),
            actor_revision: 17,
            phase: Phase::Done,
            prefix: Prefix::default(),
            last_request: Some(request.fingerprint().unwrap()),
            last_segment: Some(written),
        };
        let saved: Receipt =
            serde_json::from_slice(&serde_json::to_vec(&receipt).unwrap()).unwrap();
        assert!(saved.matches(&token, "writer", 17));
        assert!(!saved.matches(
            &Token {
                revision: 20,
                index: 0
            },
            "writer",
            17
        ));
        assert!(!saved.matches(&token, "replacement", 17));
        assert!(!saved.matches(&token, "writer", 18));
        assert!(saved.repeated(&request).unwrap().is_some());
        let mut changed = request;
        changed.data.push('x');
        assert!(saved.repeated(&changed).is_err());
    }
    #[test]
    fn fencing_retries_the_unpublished_prefix_and_keeps_explicit_stop_cancellable() {
        let error = retry(anyhow::anyhow!("redo DDL source layout changed"));
        assert!(error.is::<Retry>() && !crate::retry::terminal(&error));
        assert!(retry(crate::worker::Stopped.into()).is::<crate::worker::Stopped>());
        let changed = anyhow::Error::new(Reconfigure("redo source layout changed"))
            .context("unpublished DDL participant must rebuild");
        assert!(retry(changed).is::<Reconfigure>());
    }
}
