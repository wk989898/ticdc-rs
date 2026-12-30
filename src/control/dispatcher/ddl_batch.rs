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

pub(super) struct Participant<'a> {
    pub role: &'a str,
    pub route: &'a crate::span_sink::Route,
    pub actor: Option<&'a Arc<Mutex<Value>>>,
}

pub(super) struct Action<'a> {
    pub header: &'a Header,
    pub config: &'a Config,
    pub authority: &'a Authority,
    pub parent: u64,
    pub pass: bool,
}

impl Service {
    pub(super) async fn ddl_action(
        &self,
        action: Action<'_>,
        members: &[Participant<'_>],
        control: &mut Control,
    ) -> Result<()> {
        let Action {
            header,
            config,
            authority,
            parent,
            pass,
        } = action;
        let feed = &header.feed;
        let ts = header.ts;
        let participants = members
            .iter()
            .map(|m| (m.role, m.route.id()))
            .collect::<Vec<_>>();
        if !pass {
            let mut pd = config.source_pd().await?;
            control.bind_source(&pd)?;
            // Only the initial DDL consumes the pre-handle point, once per member.
            for _ in members {
                crate::ddl_block::wait(control, &mut pd, feed, ts, "BlockOrWaitBeforeDealWithDDL")
                    .await?;
            }
        }
        self.ddl_admission(header, config, authority, parent, &participants, false)
            .await?;
        // Publish each actor before waiting, with the setup lane and SQL gate free.
        for member in members {
            if let Some(actor) = member.actor {
                set_actor_state(actor, "pending_ddl");
            }
            if pass {
                log::info!("pending event get the action dispatcher={} innerAction=1 pendingEventCommitTs={}", member.route.replica, ts);
            }
        }
        if pass {
            let mut pd = config.source_pd().await?;
            control.bind_source(&pd)?;
            crate::ddl_block::wait(control, &mut pd, feed, ts, "BlockOrWaitBeforePass").await?;
            self.ddl_admission(header, config, authority, parent, &participants, true)
                .await?;
            crate::ddl_block::wait(control, &mut pd, feed, ts, "BlockAfterPass").await?;
        }
        Ok(())
    }

    /// Shared by cohort requests and the single-member fallback. The root
    /// has already drained DML through T, and cannot publish T until all
    /// participants have replied. On retry it reconstructs the participants.
    async fn ddl_admission(
        &self,
        header: &Header,
        config: &Config,
        authority: &Authority,
        parent: u64,
        participants: &[(&str, String)],
        complete: bool,
    ) -> Result<()> {
        let feed = &header.feed;
        let ts = header.ts;
        let spans: Vec<_> = participants.iter().map(|(_, id)| id.clone()).collect();
        if config.native_sql() {
            // Empty range acknowledgements have no independent data to
            // commit. Fence them against the shared intent on both sides
            // of a paused PASS, without creating downstream metadata.
            crate::ddl_block::validate(&spans, ts)?;
            crate::catalog::native::read(config, feed)
                .await?
                .context("missing native SQL catalog")?
                .check_pending(ts)?;
            return authority.check().await;
        }
        // Keep the feed setup lane and SQL gate free during a paused PASS.
        let setup = self.lane(feed);
        let _queued = setup.lock().await;
        let pools = self.sql_pools.get(feed, parent, &config.downstream).await?;
        let action = if complete { "block-done" } else { "block" };
        let roles = participants
            .iter()
            .map(|(role, _)| format!("{role}/{action}"))
            .collect();
        let mut session = crate::sql_control::Session::open_many(
            pools.control.clone(),
            Some(authority),
            feed,
            roles,
        )
        .await?;
        if complete {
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
        } else {
            crate::ddl_block::accept_many(&mut session, feed, &spans, ts, Some(authority)).await?;
        }
        session.finish().await
    }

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
            let members_ddl = members
                .iter()
                .map(|member| {
                    let Operation::Span { route, .. } = &member.header.operation else {
                        unreachable!()
                    };
                    Participant {
                        role: &member.role,
                        route,
                        actor: member.span_actor.as_ref(),
                    }
                })
                .collect::<Vec<_>>();
            self.ddl_action(
                Action {
                    header: &first.header,
                    config: &first.config,
                    authority: &authority,
                    parent: first.work.parent,
                    pass,
                },
                &members_ddl,
                &mut control,
            )
            .await?;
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
mod tests {
    use super::*;

    #[test]
    fn mq_participants_allow_block_and_pass_without_admitting_range_rows() {
        let mut operation = headers().remove(0).operation;
        for uri in [
            "kafka://localhost/topic?protocol=open-protocol",
            "pulsar://localhost/topic?protocol=canal-json",
            "file:///tmp/mq-ddl-participant?protocol=canal-json&enable-tidb-extension=true",
        ] {
            let sink = crate::mq::Spec::parse(uri, vec![]).unwrap();
            for block in [Some(false), Some(true), None] {
                if let Operation::Span { block: action, .. } = &mut operation {
                    *action = block;
                }
                assert_eq!(
                    operation.permits_span_sink(Some(&sink), "mysql://metadata"),
                    block.is_some()
                );
                assert!(operation.permits_span_sink(None, "mysql://target"));
            }
        }
        let blackhole = crate::mq::Spec::parse("blackhole://", vec![]).unwrap();
        assert!(!operation.permits_span_sink(Some(&blackhole), "mysql://metadata"));
        assert!(!operation.permits_span_sink(None, "file:///tmp/invalid-target"));
    }

    fn headers() -> Vec<Header> {
        (0..3)
            .map(|n| Header {
                ordered_digest: None,
                feed: "7:managed:c:f".into(),
                revision: 10 + n,
                checkpoint: 99,
                after: Some(99),
                ts: 100,
                catalog: Catalog {
                    catalog_version: 1,
                    table_route: Default::default(),
                    filter: crate::filter::Spec {
                        rules: vec!["*.*".into()],
                        case_sensitive: true,
                    },
                    force_replicate: false,
                    next_key: 1,
                    tables: vec![],
                    views: vec![],
                }
                .into(),
                jobs: json!({}),
                operation: Operation::Span {
                    route: crate::span_sink::Route {
                        table: 1,
                        replica: format!("part{n}"),
                        span: crate::source::Span {
                            table_id: 1,
                            start: vec![n as u8],
                            end: vec![n as u8 + 1],
                        },
                        capture: "capture".into(),
                        layout_revision: 5,
                        catalog_revision: 6,
                        hint_revision: Some(7),
                    },
                    memory: 4096,
                    block: Some(true),
                },
            })
            .collect()
    }
    #[test]
    fn cohort_rejects_mixed_context_duplicate_actions_and_non_participants() {
        assert!(validate(&headers()).unwrap());
        for field in ["feed", "ts", "checkpoint", "after", "jobs"] {
            let mut value = serde_json::to_value(headers()).unwrap();
            value[1][field] = match field {
                "feed" => json!("7:managed:c:other"),
                "jobs" => json!({"changed":true}),
                _ => json!(1),
            };
            assert!(
                validate(&serde_json::from_value::<Vec<Header>>(value).unwrap()).is_err(),
                "{field}"
            );
        }
        for mutation in [0, 1, 2, 3, 4] {
            let mut members = headers();
            match mutation {
                0 => members[1].operation = members[0].operation.clone(),
                1 => members[1].operation = Operation::Rows,
                2 => {
                    if let Operation::Span { block, .. } = &mut members[1].operation {
                        *block = Some(false);
                    }
                }
                3 => {
                    if let Operation::Span { route, .. } = &mut members[1].operation {
                        route.layout_revision += 1;
                    }
                }
                _ => {
                    if let Operation::Span { route, .. } = &mut members[1].operation {
                        route.capture = "other".into();
                    }
                }
            }
            assert!(validate(&members).is_err(), "mutation {mutation}");
        }
        assert!(validate(&[]).is_err());
        let mut large = headers();
        for _ in 0..3 {
            large.extend(headers());
        }
        assert!(validate(&large).is_err());
    }

    #[tokio::test]
    async fn cohort_requires_empty_terminal_and_eof_before_preparing_any_member() {
        let header = encode(&serde_json::to_vec(&headers()).unwrap())
            .unwrap()
            .to_vec();
        let end = encode(&[]).unwrap().to_vec();
        let decode = |parts: Vec<Vec<u8>>| {
            receive(tokio_stream::iter(
                parts
                    .into_iter()
                    .map(|p| Ok::<Bytes, std::io::Error>(p.into())),
            ))
        };
        assert!(decode(vec![header.clone(), end.clone()]).await.is_ok());
        assert!(decode(vec![header.clone()]).await.is_err());
        assert!(decode(vec![header.clone(), vec![0, 0, 0]]).await.is_err());
        assert!(decode(vec![
            header.clone(),
            encode(b"rows").unwrap().to_vec(),
            end.clone()
        ])
        .await
        .is_err());
        assert!(decode(vec![header.clone(), end.clone(), vec![1]])
            .await
            .is_err());
        assert!(decode(vec![header, end.clone(), end]).await.is_err());
        let oversized = ((MAX_HEADER + 1) as u32).to_be_bytes().to_vec();
        assert!(decode(vec![oversized]).await.is_err());
    }
}

#[cfg(test)]
mod cohort_tests {
    use super::*;
    use sha2::Digest;

    async fn legacy_headers(
        config: &Config,
        feed: &str,
        catalog: &Catalog,
        jobs: &Table,
        ts: u64,
        routes: &[crate::span_sink::Route],
        control: &Control,
    ) -> Result<Vec<Header>> {
        let mut headers = Vec::new();
        for route in routes {
            let operation = Operation::Span {
                route: route.clone(),
                memory: 4096,
                block: Some(true),
            };
            let (assigned, _) = assign(
                config,
                feed,
                route.table,
                &operation,
                control.replicating_ts,
                &control.table_replicating_ts,
                control.recovery.for_ddl_participant(
                    route.table,
                    &route.replica,
                    &route.span,
                    ts,
                )?,
            )
            .await?;
            headers.push(Header {
                ordered_digest: None,
                feed: feed.into(),
                revision: assigned.epoch,
                checkpoint: ts - 1,
                after: Some(ts - 1),
                ts,
                catalog: catalog.clone().into(),
                jobs: serde_json::from_str(&jobs.fingerprint)?,
                operation,
            });
        }
        Ok(headers)
    }

    fn clone_headers(headers: &[Header]) -> Result<Vec<Header>> {
        Ok(serde_json::from_slice(&serde_json::to_vec(headers)?)?)
    }

    #[tokio::test]
    #[ignore = "requires disposable real DDL_METADATA_TEST_PD"]
    async fn bounded_ddl_metadata_keeps_independent_live_authorities() -> Result<()> {
        let endpoint = std::env::var("DDL_METADATA_TEST_PD")?;
        let (failed, failed_rx) = watch::channel(false);
        let mut presence = crate::presence::Presence::register(
            &endpoint,
            &format!("ddl-metadata-{}", uuid::Uuid::new_v4().simple()),
            "127.0.0.1:1",
            failed.clone(),
        )
        .await?;
        ensure!(presence.try_lead().await?, "test coordinator did not lead");
        let root = presence.authority().context("missing metadata owner")?;
        let source = crate::source::Pd::connect(&endpoint).await?.cluster_id;
        let feed = format!(
            "{source}:managed:{}:metadata",
            uuid::Uuid::new_v4().simple()
        );
        let parent = root
            .assign(&feed, b"maintainer".to_vec(), &root.capture_id)
            .await?;
        let ddl = parent
            .assign(&slot(&feed), b"ddl".to_vec(), &root.capture_id)
            .await?;
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/preflight-catalog.json"
        ))?;
        let table = Table::from_value(&fixture["tables"][0], "test", "metadata")?;
        let schema: Value = serde_json::from_str(&table.fingerprint)?;
        let catalog: Catalog = serde_json::from_value(json!({"catalog_version":1,
        "filter":{"rules":["*.*"],"case_sensitive":false},"next_key":2,
        "tables":[{"key":1,"schema":schema}]}))?;
        let mut job_schema = fixture["tables"][0].clone();
        job_schema["id"] = json!(table.id + 1000);
        let jobs = Table::from_value(&job_schema, "mysql", "tidb_ddl_job")?;
        let mut bounds = table.spans()[0].clone();
        let mut boundaries = vec![bounds.0.clone()];
        for n in 1..8 {
            let mut key = bounds.0.clone();
            key.push(n);
            boundaries.push(key);
        }
        boundaries.push(std::mem::take(&mut bounds.1));
        ensure!(
            boundaries.windows(2).all(|pair| pair[0] < pair[1]),
            "invalid test ranges"
        );
        let mut plan = crate::source::layout::Plan::default();
        let replicas = boundaries
            .windows(2)
            .enumerate()
            .map(|(n, pair)| crate::source::layout::Replica {
                id: format!("part-{n}"),
                capture: root.capture_id.clone(),
                span: crate::source::Span {
                    table_id: table.physical[0],
                    start: pair[0].clone(),
                    end: pair[1].clone(),
                },
            })
            .collect::<Vec<_>>();
        let layout = crate::source::layout::Layout {
            physical: table.physical.clone(),
            spans: replicas.clone(),
        };
        layout.validate(&table)?;
        plan.tables.insert(table.id, layout);
        let layout_key = crate::source::layout::key(&feed);
        let layout_bytes = serde_json::to_vec(&plan)?;
        let layout_revision = parent
            .assign(&layout_key, layout_bytes.clone(), &root.capture_id)
            .await?
            .epoch;
        let catalog_key = crate::span_sink::catalog_key(&feed);
        let catalog_bytes = serde_json::to_vec(&catalog)?;
        let catalog_revision = parent
            .assign(
                &catalog_key,
                sha2::Sha256::digest(catalog_bytes).to_vec(),
                &root.capture_id,
            )
            .await?
            .epoch;
        parent
            .assign(&barrier(&feed), b"false".to_vec(), &root.capture_id)
            .await?;
        let mut routes = replicas
            .into_iter()
            .map(|replica| crate::span_sink::Route {
                table: table.id,
                replica: replica.id,
                span: replica.span,
                capture: replica.capture,
                layout_revision,
                catalog_revision,
                hint_revision: None,
            })
            .collect::<Vec<_>>();
        let mut config = Config::from_env()?;
        config.authority = Some(ddl);
        config.gc_revision = Some(parent.epoch);
        config.pd = endpoint;
        config.span_sinks = true;
        config.mq = None;
        let (stop, mut control) = Control::new(config.upstream.clone());
        control.configure(&config);
        let (stopped, stopped_rx) = watch::channel(false);
        let directory =
            std::env::temp_dir().join(format!("ddl-metadata-{}", uuid::Uuid::new_v4().simple()));
        let service = Service::new(
            config.clone(),
            root.clone(),
            source,
            directory,
            stopped_rx,
            failed_rx,
        );
        let ts = 100;
        let (headers, _, _) = assign_headers(
            &config,
            &feed,
            &catalog,
            &jobs,
            ts,
            routes.clone(),
            true,
            &control,
        )
        .await?;
        let epochs = headers.iter().map(|h| h.revision).collect::<Vec<_>>();
        ensure!(
            epochs.iter().collect::<BTreeSet<_>>().len() == 8,
            "batch changed legacy acknowledgement uniqueness"
        );
        let members = service
            .prepare_span_cohort(clone_headers(&headers)?)
            .await?;
        for (member, header) in members.iter().zip(&headers) {
            ensure!(
                member.revision == header.revision
                    && member.work.parent == parent.epoch
                    && member.work.parent_dispatcher == config.authority.as_ref().map(|a| a.epoch),
                "wrong nested authority"
            );
            member.authority.check().await?;
        }
        let mut baseline_samples = Vec::new();
        let mut candidate_samples = Vec::new();
        for _ in 0..5 {
            let start = std::time::Instant::now();
            let baseline =
                legacy_headers(&config, &feed, &catalog, &jobs, ts, &routes, &control).await?;
            ensure!(
                baseline.iter().map(|h| h.revision).collect::<Vec<_>>() == epochs,
                "legacy warm assignment changed"
            );
            for header in baseline {
                service.prepare(header).await?;
            }
            baseline_samples.push(start.elapsed().as_secs_f64());
            let start = std::time::Instant::now();
            let (next, _, _) = assign_headers(
                &config,
                &feed,
                &catalog,
                &jobs,
                ts,
                routes.clone(),
                true,
                &control,
            )
            .await?;
            ensure!(
                next.iter().map(|h| h.revision).collect::<Vec<_>>() == epochs,
                "cohort lost idempotence"
            );
            service.prepare_span_cohort(next).await?;
            candidate_samples.push(start.elapsed().as_secs_f64());
        }
        let duplicate = vec![
            clone_headers(&headers)?.remove(0),
            clone_headers(&headers)?.remove(0),
        ];
        ensure!(
            service.prepare_span_cohort(duplicate).await.is_err(),
            "duplicate role admitted"
        );
        for field in ["feed", "catalog", "jobs", "operation"] {
            let mut changed = serde_json::to_value(&headers)?;
            match field {
                "feed" => changed[7][field] = json!("foreign:managed:c:f"),
                "catalog" => changed[7][field]["filter"]["rules"] = json!(["other.*"]),
                "jobs" => changed[7][field] = json!({}),
                _ => changed[7][field]["memory"] = json!(8192),
            }
            ensure!(
                service
                    .prepare_span_cohort(serde_json::from_value(changed)?)
                    .await
                    .is_err(),
                "changed {field} admitted"
            );
        }
        let foreign_role = members[1].role.clone();
        parent
            .assign(
                &foreign_role,
                b"{\"guard\":true}".to_vec(),
                &root.capture_id,
            )
            .await?;
        members[0].authority.check().await?;
        ensure!(
            members[1].authority.check().await.is_err(),
            "changed sibling still admitted"
        );
        let (fresh, _, _) = assign_headers(
            &config,
            &feed,
            &catalog,
            &jobs,
            ts,
            routes.clone(),
            true,
            &control,
        )
        .await?;
        service.prepare_span_cohort(clone_headers(&fresh)?).await?;
        let new_layout = parent
            .assign(&layout_key, layout_bytes, &root.capture_id)
            .await?
            .epoch;
        ensure!(
            service
                .prepare_span_cohort(clone_headers(&fresh)?)
                .await
                .is_err(),
            "stale layout admitted"
        );
        let error = assign_headers(
            &config,
            &feed,
            &catalog,
            &jobs,
            ts,
            routes.clone(),
            true,
            &control,
        )
        .await
        .err()
        .context("stale layout sender admitted")?;
        ensure!(
            error.is::<crate::source::remote::Reconfigure>(),
            "stale routing changed its retry class: {error:#}"
        );
        for route in &mut routes {
            route.layout_revision = new_layout;
        }
        let (fresh, _, _) = assign_headers(
            &config,
            &feed,
            &catalog,
            &jobs,
            ts,
            routes.clone(),
            true,
            &control,
        )
        .await?;
        service.prepare_span_cohort(clone_headers(&fresh)?).await?;
        parent
            .assign(&barrier(&feed), b"true".to_vec(), &root.capture_id)
            .await?;
        ensure!(
            service
                .prepare_span_cohort(clone_headers(&fresh)?)
                .await
                .is_err(),
            "closed barrier admitted"
        );
        let error = assign_headers(
            &config,
            &feed,
            &catalog,
            &jobs,
            ts,
            routes.clone(),
            true,
            &control,
        )
        .await
        .err()
        .context("closed barrier sender admitted")?;
        ensure!(
            error.is::<crate::source::remote::Reconfigure>(),
            "closed barrier changed retry class"
        );
        parent
            .assign(&barrier(&feed), b"false".to_vec(), &root.capture_id)
            .await?;
        let (fresh, _, _) = assign_headers(
            &config,
            &feed,
            &catalog,
            &jobs,
            ts,
            routes.clone(),
            true,
            &control,
        )
        .await?;
        let mut current = service.prepare_span_cohort(clone_headers(&fresh)?).await?;
        // Reproduce the observed Remove-after-assignment ordering from
        // random_drop_message: the physical birth is gone, but its delivery
        // assignment remains byte-identical and would otherwise be reused.
        let retired_role = current[0].role.clone();
        let retired_revision = current[0].revision;
        let old_delivery = current[0].authority.clone();
        let sibling_role = current[1].role.clone();
        let sibling_revision = current[1].revision;
        service
            .span_actors
            .lock()
            .unwrap()
            .retired
            .insert(retired_role.clone(), retired_revision);
        let error = service.create_spans(&mut current).await.unwrap_err();
        assert!(error.is::<crate::presence::AssignmentChanged>());
        assert!(parent.assignment(&retired_role).await?.is_none());
        assert_eq!(
            parent.assignment(&sibling_role).await?.unwrap().1,
            sibling_revision
        );
        current[1].authority.check().await?;
        parent.check().await?;
        root.check().await?;
        let (fresh, _, _) =
            assign_headers(&config, &feed, &catalog, &jobs, ts, routes, true, &control).await?;
        let current = service.prepare_span_cohort(clone_headers(&fresh)?).await?;
        assert!(current[0].revision > retired_revision);
        assert_eq!(current[1].revision, sibling_revision);
        assert!(old_delivery
            .invalidate_bound_assignment(&retired_role, retired_revision)
            .await
            .is_err());
        assert!(current[0]
            .authority
            .invalidate_bound_assignment(&sibling_role, current[0].revision)
            .await
            .is_err());
        current[0].authority.check().await?;
        current[1].authority.check().await?;
        assert_eq!(
            parent.assignment(&retired_role).await?.unwrap().1,
            current[0].revision
        );
        parent
            .assign(&slot(&feed), b"replacement-ddl".to_vec(), &root.capture_id)
            .await?;
        ensure!(
            service.prepare_span_cohort(fresh).await.is_err(),
            "old DDL parent admitted"
        );
        ensure!(
            current[0].authority.check().await.is_err(),
            "old child survived parent replacement"
        );
        stopped.send_replace(true);
        stop.send_replace(true);
        service.wait_closed().await?;
        presence.close().await;
        baseline_samples.sort_by(f64::total_cmp);
        candidate_samples.sort_by(f64::total_cmp);
        println!(
            "DDL_METADATA_RESULT {}",
            json!({"completed":true,"members":8,"samples":5,
        "baseline_seconds":baseline_samples,"candidate_seconds":candidate_samples,
        "legacy_distinct_epochs_preserved":true,"idempotence_preserved":true,
        "independent_sibling_fences":true,"retired_assignment_reallocated":true,"stale_retirement_cannot_delete_replacement":true,"stale_layout_rejected":true,
        "routing_retry_class_preserved":true,"closed_barrier_rejected":true,"old_parent_rejected":true,
        "scope":"Real etcd metadata admission only; no SQL delivery or general throughput claim"})
        );
        Ok(())
    }
}
