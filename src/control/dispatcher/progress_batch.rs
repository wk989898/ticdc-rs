//! Empty resolved prefixes share transport and metadata admission. Every range
//! still owns a real Actor, ordered lane and independent authority.
use super::*;

pub(super) const PATH: &str = "/api/rust/dispatchers/progress-batch";
pub(crate) const MAX_PROGRESS_BATCH: usize = crate::presence::MAX_AUTHORITY_COHORT;

// Empty prefixes need the schema of their logical tables, including every
// physical partition, but do not execute catalog-wide SQL. Keep the global
// options and exact selected members; routing revisions are still fenced by
// each assignment, independently of this transport projection.
pub(crate) fn progress_catalog(
    catalog: &Catalog,
    logical_ids: impl IntoIterator<Item = i64>,
) -> Result<Catalog> {
    let ids = logical_ids.into_iter().collect::<BTreeSet<_>>();
    ensure!(
        !ids.is_empty() && ids.len() <= MAX_PROGRESS_BATCH && ids.iter().all(|id| *id > 0),
        "invalid progress catalog selection"
    );
    let mut missing = ids.clone();
    let mut tables = Vec::new();
    for member in &catalog.tables {
        if member.schema["absent"] == true {
            // Dropped members retain their names, but have no logical ID or
            // row ranges. Validate their metadata without selecting them.
            member.table()?;
            continue;
        }
        let id = member.schema["id"]
            .as_i64()
            .context("progress catalog table has no logical ID")?;
        if ids.contains(&id) {
            missing.remove(&id);
            tables.push(member.clone());
        }
    }
    ensure!(missing.is_empty(), "progress catalog table is absent");
    Ok(Catalog {
        catalog_version: catalog.catalog_version,
        filter: catalog.filter.clone(),
        table_route: catalog.table_route.clone(),
        force_replicate: catalog.force_replicate,
        next_key: catalog.next_key,
        tables,
        views: catalog.views.clone(),
    })
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Member {
    route: crate::span_sink::Route,
    revision: u64,
    after: u64,
    ts: u64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Packet {
    feed: String,
    checkpoint: u64,
    catalog: Catalog,
    jobs: Value,
    memory: u64,
    members: Vec<Member>,
}
impl Packet {
    fn validate(&self) -> Result<()> {
        ensure!(
            !self.members.is_empty() && self.members.len() <= MAX_PROGRESS_BATCH,
            "invalid progress cohort size"
        );
        ensure!(
            self.checkpoint > 0 && self.memory >= 4096 && self.feed.len() <= 400,
            "invalid progress cohort context"
        );
        let first = &self.members[0].route;
        let mut roles = BTreeSet::new();
        for member in &self.members {
            let route = &member.route;
            ensure!(
                member.revision > 0
                    && member.revision <= i64::MAX as u64
                    && member.after >= self.checkpoint
                    && member.ts > member.after,
                "invalid progress cohort frontier"
            );
            ensure!(
                route.table > 0
                    && route.span.start < route.span.end
                    && route.capture == first.capture
                    && route.layout_revision == first.layout_revision
                    && route.catalog_revision == first.catalog_revision,
                "mixed progress cohort geometry"
            );
            ensure!(roles.insert(route.id()), "duplicate progress cohort role");
        }
        Ok(())
    }
    fn headers(&self) -> Vec<Header> {
        let catalog = SharedCatalog::from(self.catalog.clone());
        self.members
            .iter()
            .map(|member| Header {
                ordered_digest: None,
                feed: self.feed.clone(),
                revision: member.revision,
                checkpoint: self.checkpoint,
                after: Some(member.after),
                ts: member.ts,
                catalog: catalog.clone(),
                jobs: self.jobs.clone(),
                operation: Operation::Span {
                    route: member.route.clone(),
                    memory: self.memory,
                    block: None,
                },
            })
            .collect()
    }
}

fn acknowledgements(packet: &Packet, value: &Value) -> Result<()> {
    let members = value["members"]
        .as_array()
        .context("missing progress acknowledgements")?;
    ensure!(
        members.len() == packet.members.len(),
        "incomplete progress acknowledgement"
    );
    let expected = packet
        .members
        .iter()
        .map(|m| {
            (
                format!("{}/span/{}", slot(&packet.feed), m.route.id()),
                m.revision,
                m.ts,
            )
        })
        .collect::<BTreeSet<_>>();
    let actual = members
        .iter()
        .map(|m| {
            ensure!(
                m["rows"] == 0 && m["bytes"] == 0,
                "nonempty progress acknowledgement"
            );
            Ok((
                m["role"]
                    .as_str()
                    .context("missing progress role")?
                    .to_owned(),
                m["revision"]
                    .as_u64()
                    .context("missing progress revision")?,
                m["checkpoint"]
                    .as_u64()
                    .context("missing progress checkpoint")?,
            ))
        })
        .collect::<Result<BTreeSet<_>>>()?;
    ensure!(
        actual.len() == packet.members.len() && actual == expected,
        "invalid progress acknowledgement"
    );
    Ok(())
}

async fn receive<S, E>(stream: S) -> Result<Packet>
where
    S: Stream<Item = std::result::Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    let mut frames = Frames::new(stream);
    let packet: Packet = serde_json::from_slice(&frames.next(MAX_HEADER).await?)?;
    packet.validate()?;
    ensure!(
        frames.next(0).await?.is_empty(),
        "progress cohort contains data"
    );
    frames.finish().await?;
    Ok(packet)
}

async fn prove_empty(
    pipeline: &mut crate::pipeline::Pipeline,
    ranges: &[(crate::span_sink::Route, u64, u64)],
) -> Result<()> {
    ensure!(
        !ranges.is_empty() && ranges.len() <= MAX_PROGRESS_BATCH,
        "invalid empty range batch"
    );
    for (route, after, ts) in ranges {
        ensure!(
            route.capture == ranges[0].0.capture && *after >= pipeline.checkpoint && after < ts,
            "invalid empty range frontier or target"
        );
        ensure!(
            pipeline
                .store
                .span_stamps(Some(*after), *ts, &route.span)
                .await?
                .is_empty(),
            "progress cohort contains source rows"
        );
    }
    Ok(())
}

impl Service {
    async fn apply_progress_batch(&self, body: Body) -> Result<Value> {
        ensure!(
            !*self.failed.borrow() && !*self.stopped.borrow(),
            "capture stopping"
        );
        let packet = receive(body.into_data_stream()).await?;
        let mut members = self.prepare_span_cohort(packet.headers()).await?;
        for member in &members {
            ensure!(
                packet.memory <= member.config.sorter.memory_quota_bytes,
                "invalid progress memory budget"
            );
        }
        self.create_spans(&mut members).await?;
        members.sort_by(|a, b| a.role.cmp(&b.role));
        let authority = Authority::intersect(
            &members
                .iter()
                .map(|m| m.authority.clone())
                .collect::<Vec<_>>(),
        )
        .await?;
        let mut stopped = self.stopped.clone();
        let mut failed = self.failed.clone();
        let run = async {
            let mut lanes = Vec::new();
            for member in &members {
                lanes.push(self.lane(&member.namespace).lock_owned().await);
            }
            // Check after acquiring every actual lane, just as a single empty
            // request does. No SQL checkpoint or local acknowledgement is made.
            authority.check().await?;
            for member in &members {
                ensure_delivering(member.span_actor.as_ref())?;
            }
            for member in &members {
                if let Some(actor) = &member.span_actor {
                    let mut status = actor.lock().unwrap();
                    status["resolved_ts"] = json!(member.header.ts.max(status["resolved_ts"].as_u64().unwrap_or(0)));
                    status["checkpoint"] = json!(member
                        .header
                        .ts
                        .max(status["checkpoint"].as_u64().unwrap_or(0)));
                }
            }
            Ok(
                json!({"members":members.iter().map(|m|json!({"role":m.role,"revision":m.revision,"checkpoint":m.header.ts,"rows":0,"bytes":0})).collect::<Vec<_>>()}),
            )
        };
        let monitor = async {
            loop {
                tokio::time::sleep(Duration::from_millis(500)).await;
                authority.check().await?;
            }
            #[allow(unreachable_code)]
            Ok::<(), anyhow::Error>(())
        };
        tokio::select! {biased;
            _=crate::presence::fenced(&mut stopped)=>Err(anyhow::anyhow!("capture stopping")),
            _=crate::presence::fenced(&mut failed)=>Err(anyhow::anyhow!("capture lost registration")),
            result=monitor=>{result?;anyhow::bail!("progress assignment monitor stopped")},
            result=run=>result,
        }
    }
}

pub(super) async fn apply(State(service): State<Service>, body: Body) -> Response {
    match service.apply_progress_batch(body).await {
        Ok(value) => Json(value).into_response(),
        Err(error) => (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":format!("{error:#}")})),
        )
            .into_response(),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn empty_spans(
    config: &Config,
    feed: &str,
    catalog: &Catalog,
    jobs: &Table,
    pipeline: &mut crate::pipeline::Pipeline,
    ranges: Vec<(crate::span_sink::Route, u64, u64)>,
    control: &Control,
    client: &reqwest::Client,
) -> Result<()> {
    let result = empty_spans_bound(
        config, feed, catalog, jobs, pipeline, ranges, control, client,
    )
    .await;
    reconfigured(config, result).await
}

#[allow(clippy::too_many_arguments)]
async fn empty_spans_bound(
    config: &Config,
    feed: &str,
    catalog: &Catalog,
    jobs: &Table,
    pipeline: &mut crate::pipeline::Pipeline,
    ranges: Vec<(crate::span_sink::Route, u64, u64)>,
    control: &Control,
    client: &reqwest::Client,
) -> Result<()> {
    prove_empty(pipeline, &ranges).await?;
    let parent = config
        .authority
        .as_ref()
        .context("progress has no parent")?;
    let capture = &ranges[0].0.capture;
    let address = parent
        .captures()
        .await?
        .into_iter()
        .find(|(id, _)| id == capture)
        .context("progress capture disappeared")?
        .1;
    let target = Target {
        capture: capture.clone(),
        address,
    };
    let barrier_record = parent.assignment(&barrier(feed)).await?;
    if barrier_record
        .as_ref()
        .is_some_and(|(bytes, _)| bytes == b"true")
    {
        parent.check().await?;
        return Err(crate::source::remote::Reconfigure(
            "dispatcher routing is draining; rebuild from the acknowledged prefix",
        )
        .into());
    }
    let barrier_revision = barrier_record.as_ref().map_or(0, |(_, r)| *r);
    let mut members = Vec::new();
    let mut operations = Vec::new();
    let mut groups = Vec::new();
    for (route, after, ts) in ranges {
        let mut bindings = vec![
            (barrier(feed), barrier_revision),
            (crate::source::layout::key(feed), route.layout_revision),
            (crate::span_sink::catalog_key(feed), route.catalog_revision),
        ];
        if let Some(revision) = route.hint_revision {
            bindings.push((hint(feed, route.table), revision));
        }
        groups.push((parent.clone(), bindings));
        let operation = Operation::Span {
            route: route.clone(),
            memory: control.sorter.memory_quota_bytes,
            block: None,
        };
        let work = make_work(
            config,
            feed,
            &operation,
            &target,
            Some((
                route.table,
                route.hint_revision.unwrap_or(0),
                barrier_revision,
            )),
            control.replicating_ts,
            &control.table_replicating_ts,
            control.recovery.clone(),
        )?;
        operations.push((lane_key(feed, &operation), serde_json::to_vec(&work)?));
        members.push(Member {
            route,
            revision: 1,
            after,
            ts,
        });
    }
    let mut packet = Packet {
        feed: feed.into(),
        checkpoint: pipeline.checkpoint,
        catalog: catalog.clone(),
        jobs: serde_json::from_str(&jobs.fingerprint)?,
        memory: control.sorter.memory_quota_bytes,
        members,
    };
    packet.validate()?;
    let bound = Authority::bind_assignment_groups(&groups).await?;
    let assigned = Authority::assign_many(
        &bound
            .into_iter()
            .zip(operations)
            .map(|(a, (role, work))| (a, role, work))
            .collect::<Vec<_>>(),
        &target.capture,
    )
    .await?;
    for (member, authority) in packet.members.iter_mut().zip(&assigned) {
        member.revision = authority.epoch;
    }
    let authority = Authority::intersect(&assigned).await?;
    let mut stopping = control.stop_receiver();
    let send = async {
        let bytes = serde_json::to_vec(&packet)?;
        let reply = if bytes.len() <= MAX_HEADER {
            let mut body = encode(&bytes)?.to_vec();
            body.extend_from_slice(&encode(&[])?);
            Some(
                crate::messaging::command_small(
                    client
                        .post(config.tls.uri(&target.address, PATH))
                        .body(body),
                    &authority,
                    &target.capture,
                    "dispatcher/progress-batch",
                )
                .await?,
            )
        } else {
            None
        };
        if let Some(reply) = reply {
            if reply.status() != reqwest::StatusCode::NOT_FOUND {
                let success = reply.status().is_success();
                let value: Value = reply.json()?;
                if !success {
                    // The peer's text is not evidence of a routing change.
                    // Check our exact role and routing cohort, then let the
                    // caller revalidate its parent before rebuilding.
                    authority.check().await?;
                }
                ensure!(success, "remote progress failed: {}", value["error"]);
                acknowledgements(&packet, &value)?;
                authority.check().await?;
                return Ok(());
            }
        }
        // A peer without this endpoint receives the same already-assigned
        // roles through the existing empty single-range protocol.
        for header in packet.headers() {
            let bytes = serde_json::to_vec(&header)?;
            ensure!(
                bytes.len() <= MAX_HEADER,
                "dispatcher catalog exceeds header limit"
            );
            let mut body = encode(&bytes)?.to_vec();
            body.extend_from_slice(&encode(&[])?);
            let reply = crate::messaging::command_small(
                client
                    .post(config.tls.uri(&target.address, super::PATH))
                    .body(body),
                &authority,
                &target.capture,
                "dispatcher/apply",
            )
            .await?;
            let success = reply.status().is_success();
            let value: Value = reply.json()?;
            if !success {
                authority.check().await?;
            }
            ensure!(
                success
                    && value["revision"] == header.revision
                    && value["checkpoint"] == header.ts
                    && value["rows"] == 0
                    && value["bytes"] == 0,
                "invalid single progress acknowledgement"
            );
        }
        authority.check().await?;
        Ok(())
    };
    let monitor = async {
        loop {
            tokio::time::sleep(Duration::from_millis(500)).await;
            authority.check().await?;
        }
        #[allow(unreachable_code)]
        Ok::<(), anyhow::Error>(())
    };
    tokio::select! {biased;
        _=crate::presence::fenced(&mut stopping)=>Err(crate::worker::Stopped.into()),
        result=monitor=>{result?;anyhow::bail!("progress assignment monitor stopped")},
        result=send=>result,
    }
}

#[cfg(test)]
#[path = "progress_batch/tests.rs"]
mod tests;
