//! Source DDL can prepare real Writers beyond the published archive prefix.
//! Those objects have construction authority, never data delivery authority.
use super::{actors, archive::Meta};
use crate::{
    codec::Table,
    dispatcher::schema::{self, Descriptor},
    presence::Authority,
    source::layout::{self, Layout, Plan, Replica},
    worker::Config,
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Stage {
    pub descriptor_revision: u64,
    pub session_revision: u64,
    pub layout_revision: u64,
    pub discovered_ts: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Saved {
    owner: String,
    discovered: u64,
    layout: Layout,
}
fn geometry(feed: &str, table: i64) -> String {
    format!("{feed}/redo-discovery/layout/{table}")
}
fn activated(feed: &str, table: i64) -> String {
    format!("{feed}/redo-discovery/activated/{table}")
}
pub(crate) fn feed(meta: &Meta) -> Result<String> {
    Ok(format!(
        "{}:redo:{}",
        super::apply::source_cluster(meta)?,
        meta.id
    ))
}
pub(crate) fn subscription(meta: &Meta) -> Result<String> {
    Ok(format!(
        "{}/table-trigger",
        super::apply::session_feed(meta)?
    ))
}
impl Saved {
    fn matches(&self, owner: &str, table: &Table) -> Result<bool> {
        if self.owner != owner || self.discovered == 0 || self.layout.physical != table.physical {
            return Ok(false);
        }
        self.layout.validate(table)?;
        Ok(true)
    }
    fn contains(&self, work: &actors::Work) -> bool {
        self.identity(work)
            && self
                .layout
                .spans
                .iter()
                .any(|replica| replica.id == work.shape.replica && replica.capture == work.capture)
    }
    fn identity(&self, work: &actors::Work) -> bool {
        self.owner == work.owner
            && self.layout.spans.iter().any(|replica| {
                replica.id == work.shape.replica && Some(&replica.span) == work.shape.span.as_ref()
            })
    }
}

async fn layout(
    root: &Authority,
    config: &Config,
    meta: &Meta,
    descriptor: &Descriptor,
    descriptor_revision: u64,
    table: &Table,
) -> Result<Option<(Layout, u64, u64)>> {
    let namespace = feed(meta)?;
    let (active, revision) = Plan::load(root, &namespace).await?;
    if active.tables.contains_key(&table.id) {
        return Ok(None);
    }
    let key = geometry(&namespace, table.id);
    let previous = root.assignment(&key).await?;
    let discovered = descriptor
        .discovered_ts
        .context("redo discovery has no birth")?;
    let owner = super::apply::session_feed(meta)?;
    let captures = root.captures().await?;
    ensure!(!captures.is_empty(), "redo discovery has no live capture");
    let saved = previous
        .as_ref()
        .map(|(bytes, _)| serde_json::from_slice::<Saved>(bytes))
        .transpose()?;
    let selected = if let Some(saved) = saved.filter(|saved| saved.discovered == discovered) {
        ensure!(
            saved.matches(owner, table)?,
            "redo discovery physical history changed"
        );
        let mut plan = Plan::default();
        plan.tables.insert(table.id, saved.layout);
        plan.active(&[table], &captures)?
            .0
            .remove(&table.id)
            .context("redo discovery layout absent")?
    } else {
        let mut plan = Plan::default();
        if let Some(split) = &config.region_split {
            let mut pd = config.source_pd().await?;
            plan.initialize_regions(&mut pd, &[table], &captures, split)
                .await?;
        }
        let mut selected = plan.tables.remove(&table.id).unwrap_or_else(|| Layout {
            physical: table.physical.clone(),
            spans: table
                .physical
                .iter()
                .zip(table.spans())
                .map(|(physical, (start, end))| Replica {
                    id: uuid::Uuid::new_v4().to_string(),
                    capture: captures[0].0.clone(),
                    span: crate::source::Span {
                        table_id: *physical,
                        start,
                        end,
                    },
                })
                .collect(),
        });
        let mut loads = captures
            .iter()
            .map(|(capture, _)| {
                active
                    .tables
                    .values()
                    .flat_map(|layout| &layout.spans)
                    .filter(|replica| replica.capture == *capture)
                    .count()
            })
            .collect::<Vec<_>>();
        for replica in &mut selected.spans {
            let index = (0..captures.len())
                .min_by_key(|index| (loads[*index], *index))
                .unwrap();
            replica.capture = captures[index].0.clone();
            loads[index] += 1;
        }
        selected
    };
    selected.validate(table)?;
    let saved = Saved {
        owner: owner.into(),
        discovered,
        layout: selected.clone(),
    };
    let bytes = serde_json::to_vec(&saved)?;
    // Region discovery owns no layout admission. Compare both the active
    // geometry and this observation only for the short metadata decision.
    let bound = root
        .bind_assignments(&[
            (layout::key(&namespace), revision),
            (
                schema::descriptor_key(&namespace, table.id),
                descriptor_revision,
            ),
            (
                key.clone(),
                previous.as_ref().map_or(0, |(_, revision)| *revision),
            ),
        ])
        .await?;
    let saved_revision = match previous {
        Some((old, revision)) if old == bytes => revision,
        _ => bound.assign(&key, bytes, &root.capture_id).await?.epoch,
    };
    Ok(Some((selected, saved_revision, revision)))
}

pub(crate) async fn prepare(
    root: &Authority,
    config: &Config,
    meta: &Meta,
    descriptor: &Descriptor,
    descriptor_revision: u64,
    session_revision: u64,
) -> Result<()> {
    let namespace = feed(meta)?;
    ensure!(
        descriptor.feed == namespace && descriptor.source == super::apply::source_cluster(meta)?,
        "foreign redo discovery"
    );
    let table = Table::from_value(&descriptor.table, "", "")?;
    ensure!(
        descriptor.present && table.id == descriptor.table_id && table.present(),
        "obsolete redo discovery"
    );
    let discovered_ts = descriptor
        .discovered_ts
        .context("redo discovery has no birth")?;
    if let Some((bytes, _)) = root.assignment(&activated(&namespace, table.id)).await? {
        if serde_json::from_slice::<u64>(&bytes)? >= discovered_ts {
            return Ok(());
        }
    }
    let Some((layout, layout_revision, active_revision)) =
        layout(root, config, meta, descriptor, descriptor_revision, &table).await?
    else {
        return Ok(());
    };
    for replica in layout.spans {
        let mut work = actors::Work::new(
            root,
            meta,
            &replica.capture,
            super::ranges::Shape {
                table: table.id,
                replica: replica.id,
                span: Some(replica.span),
            },
            active_revision,
            "",
            actors::Kind::Writer,
        )
        .await?;
        work.discovery = Some(Stage {
            descriptor_revision,
            session_revision,
            layout_revision,
            discovered_ts,
        });
        actors::assign(root, &work).await?;
    }
    Ok(())
}

pub(in crate::redo) async fn proof(root: &Authority, work: &actors::Work) -> Result<Authority> {
    let stage = work
        .discovery
        .as_ref()
        .context("redo discovery stage absent")?;
    ensure!(
        work.kind == actors::Kind::Writer && work.shape.table > 0 && work.downstream.is_empty(),
        "invalid provisional redo Writer"
    );
    actors::maintainer(root, &work.meta(0, 0), work.parent_epoch).await?;
    let namespace = work.namespace();
    let descriptor_key = schema::descriptor_key(&namespace, work.shape.table);
    let (bytes, revision) = root
        .assignment(&descriptor_key)
        .await?
        .context("redo discovery descriptor absent")?;
    let descriptor: Descriptor = serde_json::from_slice(&bytes)?;
    let table = Table::from_value(&descriptor.table, "", "")?;
    ensure!(
        allowed(root, work, &table).await?,
        "redo discovery table is no longer selected"
    );
    ensure!(
        revision == stage.descriptor_revision
            && descriptor.feed == namespace
            && descriptor.source == work.source
            && descriptor.table_id == work.shape.table
            && table.id == work.shape.table
            && descriptor.present
            && descriptor.discovered_ts == Some(stage.discovered_ts)
            && stage.discovered_ts > 0
            && descriptor.observed_ts >= stage.discovered_ts,
        "redo discovery descriptor changed"
    );
    let key = geometry(&namespace, table.id);
    let (bytes, revision) = root
        .assignment(&key)
        .await?
        .context("redo discovery geometry absent")?;
    let saved: Saved = serde_json::from_slice(&bytes)?;
    ensure!(
        revision == stage.layout_revision
            && saved.discovered == stage.discovered_ts
            && saved.matches(&work.owner, &table)?
            && saved.contains(work),
        "redo discovery geometry changed"
    );
    let marker = activated(&namespace, table.id);
    let active = root.assignment(&marker).await?;
    ensure!(
        active
            .as_ref()
            .map(|(bytes, _)| serde_json::from_slice::<u64>(bytes))
            .transpose()?
            .is_none_or(|ts| ts < stage.discovered_ts),
        "redo discovery already activated"
    );
    let (plan, revision) = Plan::load(root, &namespace).await?;
    ensure!(
        revision == work.layout_revision && !plan.tables.contains_key(&table.id),
        "redo discovery is already canonical"
    );
    root.bind_assignments(&[
        (work.parent.clone(), work.parent_epoch),
        (descriptor_key, stage.descriptor_revision),
        (key, stage.layout_revision),
        (schema::session_key(&namespace), stage.session_revision),
        (marker, active.map_or(0, |(_, revision)| revision)),
        (layout::key(&namespace), revision),
    ])
    .await
}

// Ordinary capture adopts the exact geometry first observed from source DDL.
// A later observer DROP does not erase the historical layout still needed by
// capture while it replays that table's earlier CREATE and rows.
pub(in crate::redo) async fn planned(
    root: &Authority,
    meta: &Meta,
    table: &Table,
) -> Result<Option<(Layout, (String, u64))>> {
    let key = geometry(&feed(meta)?, table.id);
    let Some((bytes, revision)) = root.assignment(&key).await? else {
        return Ok(None);
    };
    let saved: Saved = serde_json::from_slice(&bytes)?;
    if !saved.matches(super::apply::session_feed(meta)?, table)? || saved.discovered > meta.resolved
    {
        return Ok(None);
    }
    Ok(Some((saved.layout, (key, revision))))
}

/// Read monotonic discovery activation markers together for a bounded cohort
/// of distinct whole-table writers. Only missing/stale markers need the
/// existing independently fenced birth CAS.
pub(in crate::redo) async fn activate_whole_tables(
    root: &Authority,
    works: &[actors::Work],
) -> Result<()> {
    ensure!(
        works.len() <= crate::presence::MAX_AUTHORITY_COHORT,
        "redo discovery cohort exceeds bound"
    );
    ensure!(
        works.iter().all(|work| work.kind == actors::Kind::Writer
            && work.shape.table > 0
            && work.discovery.is_none()),
        "invalid canonical writer discovery cohort"
    );
    let keys = works
        .iter()
        .flat_map(|work| {
            [
                geometry(&work.namespace(), work.shape.table),
                activated(&work.namespace(), work.shape.table),
            ]
        })
        .collect::<Vec<_>>();
    let mut records = root.assignments(&keys).await?.into_iter();
    for work in works {
        let geometry = records
            .next()
            .context("missing discovery cohort geometry")?;
        let marker = records.next().context("missing discovery cohort marker")?;
        let Some((bytes, _)) = geometry else { continue };
        let saved: Saved = serde_json::from_slice(&bytes)?;
        if !saved.identity(work) {
            continue;
        }
        let activated = marker
            .as_ref()
            .map(|(bytes, _)| serde_json::from_slice::<u64>(bytes))
            .transpose()?;
        if activated.is_none_or(|ts| ts < saved.discovered) {
            activate(root, work).await?;
        }
    }
    ensure!(
        records.next().is_none(),
        "unexpected discovery cohort response"
    );
    Ok(())
}

pub(in crate::redo) async fn activate(root: &Authority, work: &actors::Work) -> Result<()> {
    if work.kind != actors::Kind::Writer || work.shape.table == 0 || work.discovery.is_some() {
        return Ok(());
    }
    let geometry = geometry(&work.namespace(), work.shape.table);
    let Some((bytes, revision)) = root.assignment(&geometry).await? else {
        return Ok(());
    };
    let saved: Saved = serde_json::from_slice(&bytes)?;
    // Capture loss may repair placement before canonical activation. That
    // still activates this birth, and must fence its old discovery callbacks.
    if !saved.identity(work) {
        return Ok(());
    }
    let key = activated(&work.namespace(), work.shape.table);
    let old = root.assignment(&key).await?;
    if old
        .as_ref()
        .map(|(bytes, _)| serde_json::from_slice::<u64>(bytes))
        .transpose()?
        .is_some_and(|ts| ts >= saved.discovered)
    {
        return Ok(());
    }
    root.bind_assignments(&[
        (geometry, revision),
        (key.clone(), old.map_or(0, |(_, revision)| revision)),
    ])
    .await?
    .assign(
        &key,
        serde_json::to_vec(&saved.discovered)?,
        &root.capture_id,
    )
    .await?;
    Ok(())
}

pub(in crate::redo) async fn retained(root: &Authority, work: &actors::Work) -> Result<bool> {
    let Some(stage) = &work.discovery else {
        return Ok(false);
    };
    let (plan, revision) = Plan::load(root, &work.namespace()).await?;
    if plan
        .verify(
            &layout::Assignment {
                table: work.shape.table,
                replica: work.shape.replica.clone(),
                revision,
            },
            work.shape.span.as_ref(),
            &work.capture,
        )
        .is_ok()
    {
        return Ok(true);
    }
    let Some((bytes, _)) = root
        .assignment(&schema::descriptor_key(&work.namespace(), work.shape.table))
        .await?
    else {
        return Ok(false);
    };
    let descriptor: Descriptor = serde_json::from_slice(&bytes)?;
    if descriptor.feed != work.namespace()
        || descriptor.source != work.source
        || descriptor.table_id != work.shape.table
        || !descriptor.present
        || descriptor.discovered_ts != Some(stage.discovered_ts)
    {
        return Ok(false);
    }
    let table = Table::from_value(&descriptor.table, "", "")?;
    if !allowed(root, work, &table).await? {
        return Ok(false);
    }
    let Some((bytes, _)) = root
        .assignment(&geometry(&work.namespace(), work.shape.table))
        .await?
    else {
        return Ok(false);
    };
    let saved: Saved = serde_json::from_slice(&bytes)?;
    if saved.discovered != stage.discovered_ts || !saved.contains(work) {
        return Ok(false);
    }
    let marker = root
        .assignment(&activated(&work.namespace(), work.shape.table))
        .await?;
    Ok(marker
        .map(|(bytes, _)| serde_json::from_slice::<u64>(&bytes))
        .transpose()?
        .is_none_or(|ts| ts < stage.discovered_ts))
}

async fn allowed(root: &Authority, work: &actors::Work, table: &Table) -> Result<bool> {
    let Some((bytes, _)) = root.assignment(&work.parent).await? else {
        return Ok(false);
    };
    let parent: serde_json::Value = serde_json::from_slice(&bytes)?;
    let Some(filter) = parent["entry"]
        .get("filter")
        .filter(|filter| !filter.is_null())
    else {
        return Ok(false);
    };
    let filter: crate::filter::Spec = serde_json::from_value(filter.clone())?;
    Ok(filter.compile()?.matches(&table.db, &table.name))
}

pub(crate) async fn current(root: &Authority, report: &serde_json::Value) -> Result<bool> {
    let Some(role) = report["role"].as_str() else {
        return Ok(false);
    };
    let Some((bytes, revision)) = root.assignment(role).await? else {
        return Ok(false);
    };
    let work: actors::Work = serde_json::from_slice(&bytes)?;
    if work.discovery.is_none()
        || report["revision"].as_u64() != Some(revision)
        || work.role()? != role
        || serde_json::to_value(&work.shape)? != report["shape"]
        || work.capture != report["capture"]
        || work.parent_epoch != report["parent_epoch"]
    {
        return Ok(false);
    }
    match proof(root, &work).await {
        Ok(bound) => Ok(bound
            .bind_assignment(role, revision)
            .await?
            .check()
            .await
            .is_ok()),
        Err(_) => {
            root.check().await?;
            Ok(false)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> (Saved, Table, actors::Work) {
        let job: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap();
        let (start, end) = table.spans().remove(0);
        let replica = Replica {
            id: "physical-writer".into(),
            capture: "a".into(),
            span: crate::source::Span {
                table_id: table.physical[0],
                start,
                end,
            },
        };
        let owner = "7:managed:c:f/redo/g";
        let work: actors::Work = serde_json::from_value(serde_json::json!({
            "kind":"writer","archive":"archive","owner":owner,"source":7,"parent":"7:managed:c:f",
            "parent_epoch":10,"coordinator":"owner","coordinator_epoch":3,"capture":"a","address":"a:8300",
            "downstream":"","layout_revision":20,"shape":{"table":table.id,"replica":replica.id,"span":replica.span}
        })).unwrap();
        (
            Saved {
                owner: owner.into(),
                discovered: 100,
                layout: Layout {
                    physical: table.physical.clone(),
                    spans: vec![replica],
                },
            },
            table,
            work,
        )
    }
    #[test]
    fn observed_geometry_requires_exact_owner_and_physical_history() {
        let (mut saved, mut table, _) = fixture();
        assert!(saved.matches("7:managed:c:f/redo/g", &table).unwrap());
        assert!(!saved
            .matches("7:managed:c:f/redo/replaced", &table)
            .unwrap());
        saved.discovered = 0;
        assert!(!saved.matches("7:managed:c:f/redo/g", &table).unwrap());
        saved.discovered = 100;
        table.physical[0] += 1;
        assert!(!saved.matches("7:managed:c:f/redo/g", &table).unwrap());
        let (mut saved, table, _) = fixture();
        saved.layout.spans[0].span.end.clear();
        assert!(saved.matches("7:managed:c:f/redo/g", &table).is_err());
    }
    #[test]
    fn canonical_capture_repair_activates_the_birth_without_authorizing_old_placement() {
        let (saved, _, mut work) = fixture();
        assert!(saved.contains(&work) && saved.identity(&work));
        work.capture = "replacement".into();
        assert!(!saved.contains(&work));
        assert!(saved.identity(&work));
        work.shape.replica = "other".into();
        assert!(!saved.identity(&work));
        let (_, _, mut work) = fixture();
        work.owner = "7:managed:c:f/redo/replaced".into();
        assert!(!saved.identity(&work));
    }
}
