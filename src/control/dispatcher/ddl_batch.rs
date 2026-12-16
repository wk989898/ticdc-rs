//! Request-scoped, bounded empty DDL participants on one capture. All members
//! keep their assignment, Actor and SQL role; only the admission is shared.
use super::*;

fn validate(headers: &[Header]) -> Result<bool> {
    ensure!(
        !headers.is_empty() && headers.len() <= MAX_DDL_BATCH,
        "invalid DDL cohort size"
    );
    let first = &headers[0];
    let mut roles = BTreeSet::new();
    let mut pass = None;
    let mut geometry = None;
    for header in headers {
        let Operation::Span {
            route,
            block: Some(action),
            memory,
        } = &header.operation
        else {
            anyhow::bail!("DDL cohort contains a non-participant");
        };
        ensure!(
            header.ts > 1
                && header.checkpoint == header.ts - 1
                && header.after == Some(header.ts - 1)
                && header.feed == first.feed
                && header.ts == first.ts
                && serde_json::to_value(&header.catalog)? == serde_json::to_value(&first.catalog)?
                && header.jobs == first.jobs
                && *memory >= 4096,
            "mixed DDL cohort"
        );
        let context = (
            &route.capture,
            route.layout_revision,
            route.catalog_revision,
        );
        ensure!(
            geometry.is_none_or(|prior| prior == context),
            "mixed DDL cohort geometry"
        );
        geometry = Some(context);
        ensure!(
            pass.is_none_or(|prior| prior == *action),
            "mixed DDL cohort action"
        );
        pass = Some(*action);
        ensure!(
            roles.insert(lane_key(&header.feed, &header.operation)),
            "duplicate DDL participant"
        );
    }
    Ok(pass.unwrap())
}

fn context(member: &Prepared) -> Result<Value> {
    let mut value = serde_json::to_value(&member.work)?;
    // Geometry and the range-specific recovery frontier are checked per member.
    value.as_object_mut().unwrap().remove("operation");
    value.as_object_mut().unwrap().remove("recovery");
    value.as_object_mut().unwrap().remove("routing");
    value["barrier_revision"] = json!(member.work.routing.map(|(_, _, barrier)| barrier));
    Ok(value)
}

async fn receive<S, E>(stream: S) -> Result<(Vec<Header>, bool)>
where
    S: Stream<Item = std::result::Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    let mut frames = Frames::new(stream);
    let headers: Vec<Header> = serde_json::from_slice(&frames.next(MAX_HEADER).await?)?;
    let pass = validate(&headers)?;
    ensure!(frames.next(0).await?.is_empty(), "DDL cohort contains rows");
    frames.finish().await?;
    Ok((headers, pass))
}

impl Service {
    async fn apply_ddl_batch(&self, body: Body) -> Result<Value> {
        ensure!(
            !*self.failed.borrow() && !*self.stopped.borrow(),
            "capture stopping"
        );
        let (headers, pass) = receive(body.into_data_stream()).await?;
        self.refresh_drain().await?;
        let _delivery = self.drain.enter_existing(self.source)?;
        let mut members = self.prepare_span_cohort(headers).await?;
        for member in &members {
            if let Operation::Span { memory, .. } = member.header.operation {
                ensure!(
                    memory <= member.config.sorter.memory_quota_bytes,
                    "invalid parallel memory budget"
                );
            }
            ensure!(
                context(&members[0])? == context(member)?,
                "mixed DDL cohort assignment"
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
        let first = &members[0];
        let feed = &first.header.feed;
        let ts = first.header.ts;
        // Lock the real per-range lanes in stable order. SQL delivery remains
        // scoped to this request; accepted creation has its own lifecycle.
        let mut lanes = Vec::new();
        for member in &members {
            lanes.push(self.lane(&member.namespace).lock_owned().await);
        }
        authority.check().await?;
        for member in &members {
            ensure_delivering(member.span_actor.as_ref())?;
        }
        let (stop, mut control) = Control::new(first.config.upstream.clone());
        control.configure(&first.config);
        control.authority = Some(authority.clone());
        let mut sessions = Vec::new();
        for member in &members {
            let id = uuid::Uuid::new_v4().to_string();
            self.sessions.lock().unwrap().insert(id.clone(), json!({"feed":feed,"revision":member.revision,"checkpoint":ts-1,"ts":ts,"rows":0,"state":"receiving","capture":member.work.target.capture}));
            sessions.push(Session {
                sessions: self.sessions.clone(),
                id,
            });
        }
        let run = async {
            let spans = members
                .iter()
                .map(|member| match &member.header.operation {
                    Operation::Span { route, .. } => route.id(),
                    _ => unreachable!(),
                })
                .collect::<Vec<_>>();
            if !pass {
                let mut pd = first.config.source_pd().await?;
                control.bind_source(&pd)?;
                // Each dispatcher receives the DDL once. Later Pass actions
                // must not consume the pre-handle point or its counted terms.
                for _ in &members {
                    crate::ddl_block::wait(
                        &mut control,
                        &mut pd,
                        feed,
                        ts,
                        "BlockOrWaitBeforeDealWithDDL",
                    )
                    .await?;
                }
            }
            let setup = self.lane(feed);
            let queued = setup.lock().await;
            let pools = self
                .sql_pools
                .get(feed, first.work.parent, &first.config.downstream)
                .await?;
            control.sql_control = Some(pools.control.clone());
            let roles = members
                .iter()
                .map(|member| format!("{}/block", member.role))
                .collect();
            let mut session = crate::sql_control::Session::open_many(
                pools.control.clone(),
                Some(&authority),
                feed,
                roles,
            )
            .await?;
            crate::ddl_block::accept_many(&mut session, feed, &spans, ts, Some(&authority)).await?;
            session.finish().await?;
            drop(queued);
            // Publish every real Actor before waiting on a paused pass. The
            // setup lane and distributed gate are both free for other cohorts.
            for member in &members {
                if let Some(actor) = &member.span_actor {
                    actor.lock().unwrap()["state"] = json!("pending_ddl");
                }
                if pass {
                    let Operation::Span { route, .. } = &member.header.operation else {
                        unreachable!()
                    };
                    log::info!("pending event get the action dispatcher={} innerAction=1 pendingEventCommitTs={}", route.replica, ts);
                }
            }
            if pass {
                let mut pd = first.config.source_pd().await?;
                control.bind_source(&pd)?;
                crate::ddl_block::wait(&mut control, &mut pd, feed, ts, "BlockOrWaitBeforePass")
                    .await?;
                let queued = setup.lock().await;
                let roles = members
                    .iter()
                    .map(|member| format!("{}/block-done", member.role))
                    .collect();
                let mut session = crate::sql_control::Session::open_many(
                    pools.control.clone(),
                    Some(&authority),
                    feed,
                    roles,
                )
                .await?;
                let mut delete = sqlx::QueryBuilder::<sqlx::MySql>::new(
                    "DELETE FROM tidb_cdc.span_blocks WHERE feed=",
                );
                delete
                    .push_bind(feed)
                    .push(" AND ts=")
                    .push_bind(ts)
                    .push(" AND span IN (");
                let mut list = delete.separated(",");
                for span in &spans {
                    list.push_bind(span);
                }
                list.push_unseparated(")");
                authority.check().await?;
                delete.build().execute(&mut *session).await?;
                session.finish().await?;
                drop(queued);
                crate::ddl_block::wait(&mut control, &mut pd, feed, ts, "BlockAfterPass").await?;
            }
            authority.check().await?;
            Ok(
                json!({"members":members.iter().map(|m| json!({"revision":m.revision,"checkpoint":ts,"rows":0})).collect::<Vec<_>>()}),
            )
        };
        let mut failed = self.failed.clone();
        let mut stopped = self.stopped.clone();
        let monitor = async {
            loop {
                tokio::time::sleep(Duration::from_millis(500)).await;
                authority.check().await?;
            }
            #[allow(unreachable_code)]
            Ok::<(), anyhow::Error>(())
        };
        let result = tokio::select! {biased;
            _=crate::presence::fenced(&mut failed)=>Err(anyhow::anyhow!("capture lost registration")),
            _=crate::presence::fenced(&mut stopped)=>Err(anyhow::anyhow!("capture stopping")),
            result=monitor=>{result?;anyhow::bail!("dispatcher monitor stopped")},
            result=run=>result,
        };
        drop(stop);
        for member in &members {
            if let Some(actor) = &member.span_actor {
                let mut status = actor.lock().unwrap();
                if result.is_ok() {
                    status["checkpoint"] =
                        json!(ts.max(status["checkpoint"].as_u64().unwrap_or(0)));
                }
                if status["state"] != "fenced" {
                    status["state"] = json!("idle");
                }
            }
        }
        result
    }
}

pub(super) async fn apply(State(service): State<Service>, body: Body) -> Response {
    match service.apply_ddl_batch(body).await {
        Ok(value) => Json(value).into_response(),
        Err(error) => super::failure_response(error),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn send(
    config: &Config,
    feed: &str,
    catalog: &Catalog,
    jobs: &Table,
    ts: u64,
    routes: Vec<crate::span_sink::Route>,
    pass: bool,
    control: &Control,
) -> Result<()> {
    let (headers, authorities, destination) =
        assign_headers(config, feed, catalog, jobs, ts, routes, pass, control).await?;
    validate(&headers)?;
    for header in &headers {
        ensure!(
            serde_json::to_vec(header)?.len() <= MAX_HEADER,
            "dispatcher catalog exceeds header limit"
        );
    }
    let authority = Authority::intersect(&authorities).await?;
    let address = destination.address;
    let target = destination.capture;
    let client = http_client(&authority.tls)?;
    let mut stopping = control.stop_receiver();
    let send = async {
        let bytes = serde_json::to_vec(&headers)?;
        // Large catalogs fall back to the existing bounded per-member protocol;
        // the cohort never multiplies the receiver's existing header bound.
        let response = if bytes.len() <= MAX_HEADER {
            let mut body = encode(&bytes)?.to_vec();
            body.extend_from_slice(&encode(&[])?);
            Some(
                crate::messaging::request(
                    client
                        .post(authority.tls.uri(&address, DDL_BATCH_PATH))
                        .body(body),
                    &authority,
                    &target,
                    "dispatcher/ddl-batch",
                )
                .await?
                .send()
                .await?,
            )
        } else {
            None
        };
        if let Some(response) = response {
            let response = crate::messaging::Reply::read(response).await?;
            if response.status() != reqwest::StatusCode::NOT_FOUND {
                let success = response.status().is_success();
                let value: Value = response.json()?;
                check_response(success, &value)?;
                let acks = value["members"]
                    .as_array()
                    .context("missing DDL cohort acknowledgements")?;
                ensure!(
                    acks.len() == headers.len(),
                    "incomplete DDL cohort acknowledgement"
                );
                let expected = headers
                    .iter()
                    .map(|h| (h.revision, h.ts))
                    .collect::<BTreeSet<_>>();
                let actual = acks
                    .iter()
                    .map(|a| {
                        (
                            a["revision"].as_u64().unwrap_or(0),
                            a["checkpoint"].as_u64().unwrap_or(0),
                        )
                    })
                    .collect::<BTreeSet<_>>();
                ensure!(
                    actual.len() == headers.len() && actual == expected,
                    "invalid DDL cohort acknowledgement"
                );
                authority.check().await?;
                return Ok(());
            }
        }
        // Mixed-version peers retain every already-created assignment. Spawn
        // all members so paused pass siblings can all reach their durable block.
        let mut tasks = tokio::task::JoinSet::new();
        for header in headers {
            let (client, address) = (client.clone(), authority.tls.uri(&address, PATH));
            let (authority, target) = (authority.clone(), target.clone());
            tasks.spawn(async move {
                let bytes = serde_json::to_vec(&header)?;
                ensure!(
                    bytes.len() <= MAX_HEADER,
                    "dispatcher catalog exceeds header limit"
                );
                let mut body = encode(&bytes)?.to_vec();
                body.extend_from_slice(&encode(&[])?);
                let response = crate::messaging::request(
                    client.post(address).body(body),
                    &authority,
                    &target,
                    "dispatcher/ddl-pass",
                )
                .await?
                .send()
                .await?;
                let response = crate::messaging::Reply::read(response).await?;
                let success = response.status().is_success();
                let value: Value = response.json()?;
                check_response(success, &value)?;
                ensure!(
                    value["revision"] == header.revision && value["checkpoint"] == ts,
                    "invalid dispatcher acknowledgement"
                );
                Ok::<(), anyhow::Error>(())
            });
        }
        while let Some(result) = tasks.join_next().await {
            result??;
        }
        authority.check().await?;
        Ok::<(), anyhow::Error>(())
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
        result=monitor=>{result?;anyhow::bail!("dispatcher assignment monitor stopped")},
        result=send=>result,
    }
}

fn check_response(success: bool, value: &Value) -> Result<()> {
    if !success {
        return Err(super::remote_error(value));
    }
    Ok(())
}

#[cfg(test)]
#[path = "ddl_batch/tests.rs"]
mod tests;

/// Share fresh observations while preserving each separately committed epoch.
/// Existing batch and single-member acknowledgement protocols stay identical.
#[allow(clippy::too_many_arguments)]
async fn assign_headers(
    config: &Config,
    feed: &str,
    catalog: &Catalog,
    jobs: &Table,
    ts: u64,
    routes: Vec<crate::span_sink::Route>,
    pass: bool,
    control: &Control,
) -> Result<(Vec<Header>, Vec<Authority>, Target)> {
    ensure!(
        !routes.is_empty() && routes.len() <= MAX_DDL_BATCH,
        "invalid DDL metadata cohort size"
    );
    let parent = config
        .authority
        .as_ref()
        .context("DDL cohort has no parent")?;
    let capture = routes[0].capture.clone();
    ensure!(
        routes.iter().all(|route| route.capture == capture),
        "DDL cohort destination changed"
    );
    let address = parent
        .captures()
        .await?
        .into_iter()
        .find(|(id, _)| *id == capture)
        .context("sink span capture disappeared")?
        .1;
    let target = Target { capture, address };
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
    let barrier_revision = barrier_record.as_ref().map_or(0, |(_, revision)| *revision);
    let checkpoint = ts.checked_sub(1).context("invalid DDL TSO")?;
    let shared_catalog = SharedCatalog::from(catalog.clone());
    let jobs: Value = serde_json::from_str(&jobs.fingerprint)?;
    let mut headers = Vec::with_capacity(routes.len());
    let mut groups = Vec::with_capacity(routes.len());
    let mut operations = Vec::with_capacity(routes.len());
    for route in routes {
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
            memory: 4096,
            block: Some(pass),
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
            control
                .recovery
                .for_ddl_participant(route.table, &route.replica, &route.span, ts)?,
        )?;
        operations.push((lane_key(feed, &operation), serde_json::to_vec(&work)?));
        headers.push(Header {
            ordered_digest: None,
            feed: feed.into(),
            revision: 1,
            checkpoint,
            after: Some(checkpoint),
            ts,
            catalog: shared_catalog.clone(),
            jobs: jobs.clone(),
            operation,
        });
    }
    validate(&headers)?;
    let bound = match Authority::bind_assignment_groups(&groups).await {
        Ok(bound) => bound,
        Err(error) if error.is::<crate::presence::AssignmentChanged>() => {
            parent.check().await?;
            return Err(crate::source::remote::Reconfigure(
                "dispatcher routing changed; rebuild from the acknowledged prefix",
            )
            .into());
        }
        Err(error) => return Err(error),
    };
    let records = parent
        .assignments(
            &operations
                .iter()
                .map(|(role, _)| role.clone())
                .collect::<Vec<_>>(),
        )
        .await?;
    let mut authorities = Vec::with_capacity(headers.len());
    for (((authority, (role, bytes)), record), header) in bound
        .into_iter()
        .zip(operations)
        .zip(records)
        .zip(&mut headers)
    {
        let assigned = match record {
            Some((prior, revision)) if prior == bytes => {
                authority
                    .assigned(
                        &role,
                        revision,
                        &parent.capture_id,
                        parent.coordinator_epoch,
                    )
                    .await?
            }
            _ => authority.assign(&role, bytes, &target.capture).await?,
        };
        header.revision = assigned.epoch;
        authorities.push(assigned);
    }
    Ok((headers, authorities, target))
}

#[cfg(test)]
#[path = "ddl_batch/cohort_test.rs"]
mod cohort_tests;
