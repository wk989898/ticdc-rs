//! DDL discovery may prepare a physical dispatcher before its sink owns data.
use super::*;
use operators::{Action, Factory, Request};
mod layout;
pub(crate) use layout::planned;

pub(crate) const PATH: &str = "/api/rust/dispatchers/schema";
pub(crate) fn descriptor_key(feed: &str, table: i64) -> String {
    format!("{feed}/schema/table/{table}")
}
fn activated_key(feed: &str, table: i64) -> String {
    format!("{feed}/schema/activated/{table}")
}
pub(crate) fn session_key(feed: &str) -> String {
    format!("{feed}/table-trigger")
}

// Native MoveTable waits for an existing Add before moving it. Discovery
// identifies that interval without publishing its schema as a sink commit.
pub(crate) async fn observed_create(
    authority: &Authority,
    feed: &str,
    source: u64,
    logical: i64,
    filter: &crate::filter::Spec,
) -> Result<bool> {
    let key = descriptor_key(feed, logical);
    let Some((bytes, revision)) = authority.assignment(&key).await? else {
        return Ok(false);
    };
    let descriptor: Descriptor = serde_json::from_slice(&bytes)?;
    if descriptor.feed != feed
        || descriptor.source != source
        || descriptor.table_id != logical
        || !descriptor.present
        || !descriptor
            .discovered_ts
            .is_some_and(|ts| ts > 0 && ts <= descriptor.observed_ts)
    {
        return Ok(false);
    }
    let table = Table::from_value(&descriptor.table, "", "")?;
    ensure!(
        table.id == logical && table.present(),
        "invalid observed Create table"
    );
    if !filter.compile()?.matches(&table.db, &table.name) {
        return Ok(false);
    }
    authority
        .bind_assignment(&key, revision)
        .await?
        .check()
        .await?;
    Ok(true)
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Descriptor {
    pub feed: String,
    pub source: u64,
    pub table_id: i64,
    pub table: Value,
    pub present: bool,
    pub observed_ts: u64,
    pub discovered_ts: Option<u64>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Stage {
    pub descriptor_revision: u64,
    pub session_revision: u64,
    pub discovered_ts: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Command {
    feed: String,
    source: u64,
    parent: u64,
    coordinator: String,
    coordinator_epoch: u64,
    route: crate::span_sink::Route,
    stage: Stage,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Envelope {
    feed: String,
    role: String,
    revision: u64,
}
fn command_key(role: &str) -> String {
    format!("{role}/schema-create")
}
fn whole(table: &Table, physical: i64) -> Option<crate::source::Span> {
    table
        .physical
        .iter()
        .zip(table.spans())
        .find(|(id, _)| **id == physical)
        .map(|(id, (start, end))| crate::source::Span {
            table_id: *id,
            start,
            end,
        })
}
impl Command {
    fn role(&self) -> String {
        format!("{}/span/{}", slot(&self.feed), self.route.id())
    }
    fn ticket(&self, revision: u64) -> Request {
        Request {
            action: Action::Create,
            feed: self.feed.clone(),
            role: self.role(),
            source: self.source,
            capture: self.route.capture.clone(),
            parent: self.parent,
            revision,
            target_revision: None,
            route: self.route.clone(),
            checkpoint: self.stage.discovered_ts,
            start: crate::ddl_ts::Start {
                ts: self.stage.discovered_ts,
                ..Default::default()
            },
            staged: Some(self.stage.clone()),
        }
    }
    async fn proof(&self, authority: &Authority, existing: bool) -> Result<Authority> {
        ensure!(
            self.coordinator == authority.capture_id
                && self.coordinator_epoch == authority.coordinator_epoch,
            "foreign schema coordinator"
        );
        let descriptor_key = descriptor_key(&self.feed, self.route.table);
        let (bytes, revision) = authority
            .assignment(&descriptor_key)
            .await?
            .context("schema descriptor absent")?;
        let descriptor: Descriptor = serde_json::from_slice(&bytes)?;
        let table = Table::from_value(&descriptor.table, "", "")?;
        ensure!(
            (existing || revision == self.stage.descriptor_revision)
                && descriptor.feed == self.feed
                && descriptor.source == self.source
                && descriptor.table_id == self.route.table
                && table.id == self.route.table
                && descriptor.present
                && descriptor.discovered_ts == Some(self.stage.discovered_ts)
                && table.physical.contains(&self.route.span.table_id),
            "obsolete schema geometry"
        );
        // Already accepted requests retain their actor's membership proof.
        // Fresh callbacks must use the source-scoped drain admission view.
        let captures = if existing {
            authority.captures().await?
        } else {
            authority.schedulable_captures(self.source).await?
        };
        ensure!(
            captures
                .iter()
                .any(|(capture, _)| *capture == self.route.capture),
            "schema capture is not eligible for this request"
        );
        let activation = activated_key(&self.feed, self.route.table);
        let saved = authority.assignment(&activation).await?;
        if let Some((bytes, _)) = &saved {
            let active: u64 = serde_json::from_slice(bytes)?;
            ensure!(
                existing || active < self.stage.discovered_ts,
                "schema already activated"
            );
        }
        let mut bindings = vec![
            (self.feed.clone(), self.parent),
            (descriptor_key, revision),
            (session_key(&self.feed), self.stage.session_revision),
            (activation, saved.map_or(0, |(_, r)| r)),
            (
                hint(&self.feed, self.route.table),
                self.route.hint_revision.unwrap_or(0),
            ),
        ];
        // An explicit layout for this table supersedes the whole-table discovery.
        let (plan, layout_revision) =
            crate::source::layout::Plan::load(authority, &self.feed).await?;
        bindings.push((crate::source::layout::key(&self.feed), layout_revision));
        if let Some(layout) = plan.layout(&table) {
            ensure!(
                layout
                    .spans
                    .iter()
                    .any(|replica| replica.id == self.route.replica
                        && replica.span == self.route.span
                        && replica.capture == self.route.capture),
                "schema layout superseded"
            );
        } else if let Some((layout, binding, hint_revision)) =
            layout::prepared(authority, &self.feed, &table, self.stage.discovered_ts).await?
        {
            ensure!(
                self.route.hint_revision == Some(hint_revision)
                    && (existing
                        || layout::placed(
                            authority,
                            &self.feed,
                            &table,
                            &layout,
                            hint_revision,
                            &captures
                        )
                        .await?),
                "discovery placement superseded"
            );
            ensure!(
                layout
                    .spans
                    .iter()
                    .any(|replica| replica.id == self.route.replica
                        && replica.span == self.route.span
                        && replica.capture == self.route.capture),
                "discovery layout superseded"
            );
            bindings.push(binding);
        } else {
            ensure!(
                self.route.replica == format!("table-{}", self.route.span.table_id)
                    && Some(self.route.span.clone()) == whole(&table, self.route.span.table_id)
                    && (existing
                        || target_in(authority, &self.feed, self.route.table, &captures)
                            .await?
                            .0
                            .capture
                            == self.route.capture),
                "schema placement superseded"
            );
        }
        authority.bind_assignments(&bindings).await
    }
}

async fn discovery_client<'a>(
    saved: &'a tokio::sync::OnceCell<reqwest::Client>,
    tls: &crate::tls::Transport,
) -> Result<&'a reqwest::Client> {
    saved
        .get_or_try_init(|| async {
            Ok::<_, anyhow::Error>(tls.http().timeout(Duration::from_secs(4)).build()?)
        })
        .await
}

pub(crate) async fn prepare(
    root: &Authority,
    config: &Config,
    feed: &str,
    descriptor: &Descriptor,
    revision: u64,
    session_revision: u64,
    saved_client: &tokio::sync::OnceCell<reqwest::Client>,
) -> Result<()> {
    ensure!(descriptor.feed == feed, "foreign schema scheduling feed");
    let table = Table::from_value(&descriptor.table, "", "")?;
    let discovered_ts = descriptor
        .discovered_ts
        .context("schema is not a discovered table")?;
    let activation = root.assignment(&activated_key(feed, table.id)).await?;
    if let Some((bytes, _)) = activation {
        if serde_json::from_slice::<u64>(&bytes)? >= discovered_ts {
            return Ok(());
        }
    }
    let geometry = layout::desired(root, config, descriptor, revision, &table).await?;
    let captures = root.schedulable_captures(descriptor.source).await?;
    let (_, hint_revision) = target_in(root, feed, table.id, &captures).await?;
    // This observer keeps only transport state. Every discovery still reads
    // activation, geometry and assignment revisions under its current root.
    let client = discovery_client(saved_client, &root.tls).await?;
    for replica in geometry.spans {
        let target = Target {
            capture: replica.capture.clone(),
            address: captures
                .iter()
                .find(|(capture, _)| *capture == replica.capture)
                .context("discovery capture is absent")?
                .1
                .clone(),
        };
        let command = Command {
            feed: feed.into(),
            source: descriptor.source,
            parent: root.epoch,
            coordinator: root.capture_id.clone(),
            coordinator_epoch: root.coordinator_epoch,
            route: crate::span_sink::Route {
                table: table.id,
                replica: replica.id,
                span: replica.span,
                capture: target.capture.clone(),
                layout_revision: 0,
                catalog_revision: 0,
                hint_revision: Some(hint_revision),
            },
            stage: Stage {
                descriptor_revision: revision,
                session_revision,
                discovered_ts,
            },
        };
        let proof = command.proof(root, false).await?;
        let key = command_key(&command.role());
        let bytes = serde_json::to_vec(&command)?;
        let saved = root.assignment(&key).await?;
        let revision = if let Some((_, revision)) = saved.filter(|(old, _)| *old == bytes) {
            revision
        } else {
            proof.assign(&key, bytes, &target.capture).await?.epoch
        };
        let response = crate::messaging::command(
            client
                .post(root.tls.uri(&target.address, PATH))
                .json(&Envelope {
                    feed: feed.into(),
                    role: command.role(),
                    revision,
                }),
            &proof,
            &target.capture,
            "dispatcher/schema",
        )
        .await?;
        ensure!(
            response.status().is_success(),
            "schema scheduling request rejected: {}",
            response.status()
        );
        let ack: Value = response.json()?;
        ensure!(
            ack["role"] == command.role() && ack["accepted"] == true,
            "invalid schema scheduling acknowledgement"
        );
    }
    Ok(())
}

// Canonical delivery owns this lifecycle from here. The marker fences every
// old discovery callback, even after a process restart or a later DROP.
// Observations live only for this request. Activation still compares the
// descriptor and previous marker under the individual range's authority.
pub(super) async fn activate_cohort(members: &[(&Authority, &Request, u64)]) -> Result<()> {
    ensure!(
        !members.is_empty() && members.len() <= crate::presence::MAX_AUTHORITY_COHORT,
        "invalid schema activation cohort size"
    );
    let keys = members
        .iter()
        .flat_map(|(_, request, _)| {
            [
                descriptor_key(&request.feed, request.route.table),
                activated_key(&request.feed, request.route.table),
            ]
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let records = members[0].0.assignments(&keys).await?;
    activate_snapshot(members, keys.into_iter().zip(records).collect()).await
}

async fn activate_snapshot(
    members: &[(&Authority, &Request, u64)],
    mut records: BTreeMap<String, Option<(Vec<u8>, u64)>>,
) -> Result<()> {
    for (authority, request, end) in members {
        let key = descriptor_key(&request.feed, request.route.table);
        let Some((bytes, revision)) = &records[&key] else {
            continue;
        };
        let descriptor: Descriptor = serde_json::from_slice(bytes)?;
        let Some(discovered) = descriptor.discovered_ts.filter(|ts| ts <= end) else {
            continue;
        };
        let activation = activated_key(&request.feed, request.route.table);
        let old = &records[&activation];
        if let Some((bytes, _)) = old {
            if serde_json::from_slice::<u64>(bytes)? >= discovered {
                continue;
            }
        }
        let value = serde_json::to_vec(&discovered)?;
        let assigned = authority
            .bind_assignments(&[
                (key, *revision),
                (activation.clone(), old.as_ref().map_or(0, |(_, r)| *r)),
            ])
            .await?
            .assign(&activation, value.clone(), &request.capture)
            .await?;
        // Partition siblings share a table marker. Retain this successful
        // write so they do not compare the now-obsolete snapshot revision.
        records.insert(activation, Some((value, assigned.epoch)));
    }
    Ok(())
}
pub(crate) async fn scheduled(
    authority: &Authority,
    feed: &str,
    parent: u64,
    request: &Request,
) -> Result<bool> {
    if request.staged.is_none() || request.parent != parent || request.feed != feed {
        return Ok(false);
    }
    let key = command_key(&request.role);
    let Some((bytes, revision)) = authority.assignment(&key).await? else {
        return Ok(false);
    };
    if revision != request.revision {
        return Ok(false);
    }
    let command: Command = serde_json::from_slice(&bytes)?;
    if command.ticket(revision) != *request {
        return Ok(false);
    }
    // A table-wide activation fences new discovery callbacks. Already
    // accepted, still-desired objects remain real while individual ranges
    // transfer to ordinary Work; one sibling cannot hide the other ranges.
    match command.proof(authority, true).await {
        Ok(proof) => Ok(proof.check().await.is_ok()),
        Err(_) => {
            authority.check().await?;
            Ok(false)
        }
    }
}

// Recovery may collect an old observer's accepted request before the new
// observer has rebound it. Preserve the still-desired lifecycle during that
// interval; committed-catalog reconciliation cannot classify it as stale.
pub(super) async fn retained(authority: &Authority, feed: &str, request: &Request) -> Result<bool> {
    let Some(stage) = &request.staged else {
        return Ok(false);
    };
    let Some((bytes, _)) = authority
        .assignment(&descriptor_key(feed, request.route.table))
        .await?
    else {
        return Ok(false);
    };
    let descriptor: Descriptor = serde_json::from_slice(&bytes)?;
    if descriptor.feed != feed
        || descriptor.source != request.source
        || descriptor.table_id != request.route.table
        || !descriptor.present
        || descriptor.discovered_ts != Some(stage.discovered_ts)
    {
        return Ok(false);
    }
    let table = Table::from_value(&descriptor.table, "", "")?;
    if table.id != request.route.table || !table.physical.contains(&request.route.span.table_id) {
        return Ok(false);
    }
    if !authority
        .captures()
        .await?
        .iter()
        .any(|(capture, _)| *capture == request.capture)
    {
        return Ok(false);
    }
    let hint_revision = authority
        .assignment(&hint(feed, request.route.table))
        .await?
        .map_or(0, |(_, revision)| revision);
    if request.route.hint_revision.unwrap_or(0) != hint_revision {
        return Ok(false);
    }
    // An accepted request owns its recorded geometry. Rehashing raw members
    // would reject a valid request accepted under drain eligibility. A later
    // published command, hint or layout explicitly supersedes that geometry.
    if let Some((bytes, _)) = authority.assignment(&command_key(&request.role)).await? {
        let current: Command = serde_json::from_slice(&bytes)?;
        if current.feed != feed
            || current.source != request.source
            || current.stage.discovered_ts != stage.discovered_ts
            || current.route.table != request.route.table
            || current.route.replica != request.route.replica
            || current.route.span != request.route.span
            || current.route.capture != request.capture
        {
            return Ok(false);
        }
    }
    // Retaining a real accepted request grants no creation authority. Its
    // strict receive proof still rejects callbacks after table activation.
    let (plan, _) = crate::source::layout::Plan::load(authority, feed).await?;
    if let Some(layout) = plan.layout(&table) {
        return Ok(layout.spans.iter().any(|replica| {
            replica.id == request.route.replica
                && replica.span == request.route.span
                && replica.capture == request.capture
        }));
    }
    if let Some((layout, _, hint_revision)) =
        layout::prepared(authority, feed, &table, stage.discovered_ts).await?
    {
        return Ok(hint_revision == request.route.hint_revision.unwrap_or(0)
            && layout.spans.iter().any(|replica| {
                replica.id == request.route.replica
                    && replica.span == request.route.span
                    && replica.capture == request.capture
            }));
    }
    if request.route.replica != format!("table-{}", request.route.span.table_id)
        || Some(request.route.span.clone()) != whole(&table, request.route.span.table_id)
    {
        return Ok(false);
    }
    Ok(true)
}
impl Service {
    async fn prepare_schema(&self, envelope: Envelope) -> Result<Value> {
        ensure!(
            envelope.feed.len() <= 400
                && envelope
                    .role
                    .starts_with(&format!("{}/span/", slot(&envelope.feed))),
            "invalid schema envelope"
        );
        let key = command_key(&envelope.role);
        let (bytes, revision) = self
            .registration
            .assignment(&key)
            .await?
            .context("schema command absent")?;
        ensure!(revision == envelope.revision, "schema command changed");
        let command: Command = serde_json::from_slice(&bytes)?;
        let ticket = command.ticket(revision);
        ensure!(
            command.feed == envelope.feed && ticket.role == envelope.role,
            "foreign schema command"
        );
        ticket.validate(self.source, &envelope.feed, &self.registration.capture_id)?;
        let authority = self
            .registration
            .assigned(
                &key,
                revision,
                &command.coordinator,
                command.coordinator_epoch,
            )
            .await?;
        let authority = command.proof(&authority, false).await?;
        authority.check().await?;
        self.refresh_drain().await?;
        self.enqueue_staged(Factory {
            permit: Arc::new(()),
            drain: None,
            request: ticket,
            authority,
            routing_revision: 0,
            pending: None,
            keyspace: None,
        })
    }
}
pub(crate) async fn receive(
    State(service): State<Service>,
    Json(envelope): Json<Envelope>,
) -> Response {
    match service.prepare_schema(envelope).await {
        Ok(value) => Json(value).into_response(),
        Err(error) => (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":format!("{error:#}")})),
        )
            .into_response(),
    }
}

#[cfg(test)]
mod activation_tests {
    use super::*;

    #[tokio::test]
    async fn schema_discovery_client_reuses_connections_and_preserves_redirects_per_observer() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = axum::Router::new()
            .route(
                "/redirect",
                axum::routing::get(|| async { axum::response::Redirect::temporary("/ready") }),
            )
            .route(
                "/ready",
                axum::routing::get(
                    |axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<
                        std::net::SocketAddr,
                    >| async move { peer.to_string() },
                ),
            );
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        });
        let tls = crate::tls::Transport::default();
        let observer = tokio::sync::OnceCell::new();
        let first = discovery_client(&observer, &tls)
            .await
            .unwrap()
            .get(format!("http://{address}/redirect"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .text()
            .await
            .unwrap();
        let second = discovery_client(&observer, &tls)
            .await
            .unwrap()
            .get(format!("http://{address}/ready"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(first, second, "discovery opened a new TCP connection");
        let successor = tokio::sync::OnceCell::new();
        let third = discovery_client(&successor, &tls)
            .await
            .unwrap()
            .get(format!("http://{address}/ready"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_ne!(first, third, "different observers shared a transport cache");
        drop(observer);
        drop(successor);
        stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
    }

    fn request(authority: &Authority, table: i64, replica: &str) -> Request {
        let route = crate::span_sink::Route {
            table,
            replica: replica.into(),
            capture: authority.capture_id.clone(),
            span: crate::source::Span {
                table_id: table,
                start: vec![0],
                end: vec![1],
            },
            layout_revision: 1,
            catalog_revision: 1,
            hint_revision: None,
        };
        Request {
            action: Action::Create,
            feed: "7:managed:activation:test".into(),
            role: format!("activation/{replica}"),
            source: 7,
            capture: authority.capture_id.clone(),
            parent: authority.epoch,
            revision: authority.epoch + 1,
            target_revision: None,
            route,
            checkpoint: 100,
            start: crate::ddl_ts::Start {
                ts: 100,
                ..Default::default()
            },
            staged: None,
        }
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn activation_snapshot_preserves_partitions_revisions_and_child_fences_on_real_etcd() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("activation-test-{}", uuid::Uuid::new_v4());
        let (failed, _) = watch::channel(false);
        let mut presence =
            crate::presence::Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed)
                .await
                .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        let requests = (0..crate::presence::MAX_AUTHORITY_COHORT)
            .map(|n| request(&root, (n / 2 + 1) as i64, &format!("range-{n}")))
            .collect::<Vec<_>>();
        for req in requests.iter().step_by(2) {
            let descriptor = Descriptor {
                feed: req.feed.clone(),
                source: 7,
                table_id: req.route.table,
                table: json!({}),
                present: true,
                observed_ts: 100,
                discovered_ts: Some(100),
            };
            root.assign(
                &descriptor_key(&req.feed, req.route.table),
                serde_json::to_vec(&descriptor).unwrap(),
                &root.capture_id,
            )
            .await
            .unwrap();
        }
        let children = Authority::assign_many(
            &requests
                .iter()
                .map(|req| (root.clone(), req.role.clone(), b"work".to_vec()))
                .collect::<Vec<_>>(),
            &root.capture_id,
        )
        .await
        .unwrap();
        let members = children
            .iter()
            .zip(&requests)
            .map(|(a, r)| (a, r, 100))
            .collect::<Vec<_>>();
        // Future discoveries do not activate before their requested frontier.
        activate_cohort(
            &members
                .iter()
                .map(|(a, r, _)| (*a, *r, 99))
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap();
        assert!(root
            .assignment(&activated_key(&requests[0].feed, 1))
            .await
            .unwrap()
            .is_none());
        activate_cohort(&members).await.unwrap();
        let keys = requests
            .iter()
            .step_by(2)
            .map(|r| activated_key(&r.feed, r.route.table))
            .collect::<Vec<_>>();
        let before = root.assignments(&keys).await.unwrap();
        assert!(before.iter().all(|r| r.as_ref().unwrap().0 == b"100"));
        activate_cohort(&members).await.unwrap();
        assert_eq!(root.assignments(&keys).await.unwrap(), before);
        assert!(activate_cohort(&[]).await.is_err());
        let mut oversized = members.clone();
        oversized.push(members[0]);
        assert!(activate_cohort(&oversized).await.is_err());

        let req = request(&root, 50, "stale-descriptor");
        let key = descriptor_key(&req.feed, 50);
        let marker = activated_key(&req.feed, 50);
        let descriptor = Descriptor {
            feed: req.feed.clone(),
            source: 7,
            table_id: 50,
            table: json!({}),
            present: true,
            observed_ts: 100,
            discovered_ts: Some(100),
        };
        let bytes = serde_json::to_vec(&descriptor).unwrap();
        let original = root
            .assign(&key, bytes.clone(), &root.capture_id)
            .await
            .unwrap();
        let snapshot = BTreeMap::from([
            (key.clone(), Some((bytes, original.epoch))),
            (marker.clone(), None),
        ]);
        let mut changed = descriptor;
        changed.observed_ts = 101;
        root.assign(
            &key,
            serde_json::to_vec(&changed).unwrap(),
            &root.capture_id,
        )
        .await
        .unwrap();
        assert!(activate_snapshot(&[(&root, &req, 100)], snapshot)
            .await
            .is_err());
        assert!(root.assignment(&marker).await.unwrap().is_none());
        let child = root
            .assign("activation/fenced-child", b"old".to_vec(), &root.capture_id)
            .await
            .unwrap();
        root.assign("activation/fenced-child", b"new".to_vec(), &root.capture_id)
            .await
            .unwrap();
        assert!(activate_cohort(&[(&child, &req, 100)]).await.is_err());
        assert!(root.assignment(&marker).await.unwrap().is_none());
        // An absent descriptor remains a no-op, including an unrelated marker.
        let absent = request(&root, 999, "absent");
        activate_cohort(&[(&root, &absent, 100)]).await.unwrap();
        assert!(root
            .assignment(&activated_key(&absent.feed, 999))
            .await
            .unwrap()
            .is_none());
        root.check().await.unwrap();
        println!("NATIVE_SCHEMA_ACTIVATION_SNAPSHOT_COMPLETE members={} partition_tables={} stale_descriptor_rejected=true stale_child_rejected=true",
            members.len(), keys.len());
        presence.close().await;
    }
}
