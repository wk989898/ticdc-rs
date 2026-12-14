//! The current managed source retires actual instances absent from its desired
//! routing snapshot. A generation marker avoids polling every delivery window.
use super::*;
use sha2::Digest;

pub(crate) async fn reconcile(
    config: &Config,
    feed: &str,
    routes: &[crate::span_sink::Route],
) -> Result<()> {
    super::super::reconfigured(config, reconcile_inner(config, feed, routes).await).await
}
async fn reconcile_inner(
    config: &Config,
    feed: &str,
    routes: &[crate::span_sink::Route],
) -> Result<()> {
    let Some(parent) = config
        .authority
        .as_ref()
        .filter(|parent| config.gc_revision == Some(parent.epoch))
    else {
        return Ok(());
    };
    let source: u64 = feed
        .split(':')
        .next()
        .context("invalid managed feed")?
        .parse()?;
    let marker = format!("{}/reconciled", slot(feed));
    let fingerprint = sha2::Sha256::digest(serde_json::to_vec(&(parent.epoch, routes))?).to_vec();
    if parent
        .assignment(&marker)
        .await?
        .is_some_and(|(saved, _)| saved == fingerprint)
    {
        return Ok(());
    }
    let _admission = parent.admit(&crate::source::layout::key(feed)).await?;
    if topology::waiting(parent, feed).await? {
        return Err(crate::source::remote::Reconfigure(
            "source topology is waiting for dispatcher closure",
        )
        .into());
    }
    if let Some(route) = routes.first() {
        parent
            .bind_assignments(&[
                (crate::source::layout::key(feed), route.layout_revision),
                (crate::span_sink::catalog_key(feed), route.catalog_revision),
            ])
            .await?;
    }
    let wanted = routes
        .iter()
        .map(|route| {
            (
                route.capture.clone(),
                format!("{}/span/{}", slot(feed), route.id()),
            )
        })
        .collect::<BTreeSet<_>>();
    visit(parent, feed, source, Selection::Unwanted(&wanted)).await?;
    parent.check().await?;
    parent
        .assign(&marker, fingerprint, &parent.capture_id)
        .await?;
    Ok(())
}

enum Selection<'a> {
    Unwanted(&'a BTreeSet<(String, String)>),
    Only(&'a BTreeSet<(String, String)>),
}
impl Selection<'_> {
    fn includes(&self, capture: &str, role: &str) -> bool {
        match self {
            Self::Unwanted(set) => !set.contains(&(capture.into(), role.into())),
            Self::Only(set) => set.contains(&(capture.into(), role.into())),
        }
    }
}
pub(crate) async fn retire_selected(
    parent: &Authority,
    feed: &str,
    selected: &BTreeSet<(String, String)>,
) -> Result<bool> {
    let source = feed
        .split(':')
        .next()
        .context("invalid managed feed")?
        .parse()?;
    visit(parent, feed, source, Selection::Only(selected)).await
}
async fn visit(
    parent: &Authority,
    feed: &str,
    source: u64,
    selection: Selection<'_>,
) -> Result<bool> {
    let client = parent
        .tls
        .http()
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(4))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let mut stopped = true;
    for (capture, address) in parent.captures().await? {
        let reply = crate::messaging::command(
            client.get(parent.tls.uri(&address, "/api/rust/dispatchers")),
            parent,
            &capture,
            "dispatcher/remove/list",
        )
        .await?;
        ensure!(
            reply.status().is_success(),
            "dispatcher removal inventory failed"
        );
        let value: Value = reply.json()?;
        ensure!(
            value["capture_id"] == capture,
            "foreign dispatcher removal inventory"
        );
        let mut candidates = BTreeMap::new();
        let requests: Vec<Request> = serde_json::from_value(value["operators"].clone())?;
        let mut discoveries = BTreeSet::new();
        if matches!(selection, Selection::Unwanted(_)) {
            for request in &requests {
                if request.feed == feed && request.staged.is_some() {
                    request.validate(source, feed, &capture)?;
                    if super::super::schema::retained(parent, feed, request).await? {
                        discoveries.insert(request.role.clone());
                    }
                }
            }
        }
        for actor in value["spans"]
            .as_array()
            .context("invalid dispatcher inventory")?
        {
            if actor["feed"] != feed {
                continue;
            }
            let role = actor["role"].as_str().context("actor has no role")?;
            if !selection.includes(&capture, role) || discoveries.contains(role) {
                continue;
            }
            ensure!(actor["capture"] == capture, "foreign removal actor");
            let route = crate::span_sink::Route {
                table: actor["table"]
                    .as_i64()
                    .context("actor has no logical table")?,
                replica: actor["id"]
                    .as_str()
                    .context("actor has no dispatcher id")?
                    .into(),
                span: serde_json::from_value(actor["span"].clone())?,
                capture: capture.clone(),
                layout_revision: actor["layout_revision"]
                    .as_u64()
                    .context("actor has no layout revision")?,
                catalog_revision: actor["catalog_revision"]
                    .as_u64()
                    .context("actor has no catalog revision")?,
                hint_revision: None,
            };
            let instance = actor["instance"]
                .as_u64()
                .context("actor has no physical instance")?;
            candidates.insert(
                (role.to_owned(), instance),
                (
                    route,
                    actor["checkpoint"]
                        .as_u64()
                        .context("actor has no checkpoint")?,
                    serde_json::from_value(actor["start"].clone())?,
                ),
            );
        }
        for pending in requests {
            if pending.feed != feed {
                continue;
            }
            pending.validate(source, feed, &capture)?;
            if pending.action != Action::Create
                || !selection.includes(&capture, &pending.role)
                || discoveries.contains(&pending.role)
            {
                continue;
            }
            candidates
                .entry((pending.role.clone(), pending.revision))
                .or_insert((pending.route, pending.checkpoint, pending.start));
        }
        for ((role, instance), (route, checkpoint, start)) in candidates {
            let command_key = key(&role, &capture, instance);
            let mut command = Command {
                feed: feed.into(),
                source,
                capture: capture.clone(),
                parent: parent.epoch,
                target_revision: instance,
                coordinator: parent.capture_id.clone(),
                coordinator_epoch: parent.coordinator_epoch,
                route,
                checkpoint,
                start,
            };
            let saved = parent.assignment(&command_key).await?;
            if let Some((bytes, _)) = &saved {
                let previous: Command = serde_json::from_slice(bytes)?;
                ensure!(
                    previous.feed == feed
                        && previous.capture == capture
                        && previous.target_revision == instance
                        && previous.role() == role,
                    "foreign saved removal command"
                );
                command = previous;
                command.set_parent(parent);
            }
            let bytes = serde_json::to_vec(&command)?;
            let revision = if let Some((_, revision)) = saved.filter(|(saved, _)| *saved == bytes) {
                revision
            } else {
                parent.assign(&command_key, bytes, &capture).await?.epoch
            };
            let reply = crate::messaging::command(
                client
                    .post(parent.tls.uri(&address, PATH))
                    .json(&command.envelope(revision)),
                parent,
                &capture,
                "dispatcher/remove",
            )
            .await?;
            ensure!(
                reply.status().is_success(),
                "dispatcher removal command failed"
            );
            let value: Value = reply.json()?;
            stopped &= value["state"] == "stopped";
            ensure!(
                value["revision"] == revision
                    && value["target_revision"] == instance
                    && matches!(value["state"].as_str(), Some("closing" | "stopped")),
                "invalid removal acknowledgement"
            );
        }
    }
    parent.check().await?;
    Ok(stopped)
}
