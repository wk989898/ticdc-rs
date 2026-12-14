//! Discovery fixes the initial Region geometry before advertising any Create.
//! Ordinary delivery consumes that geometry only when its catalog reaches it.
use super::*;
use crate::source::layout::{Layout, Plan, Replica};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Saved {
    feed: String,
    source: u64,
    table: i64,
    discovered: u64,
    hint: u64,
    layout: Layout,
}
fn key(feed: &str, table: i64) -> String {
    format!("{feed}/schema/layout/{table}")
}
impl Saved {
    fn matches(&self, feed: &str, table: &Table, discovered: u64) -> Result<bool> {
        if self.feed != feed
            || self.source.to_string() != feed.split(':').next().unwrap_or("")
            || self.table != table.id
            || self.discovered != discovered
            || self.layout.physical != table.physical
        {
            return Ok(false);
        }
        self.layout.validate(table)?;
        Ok(true)
    }
}
pub(super) async fn prepared(
    root: &Authority,
    feed: &str,
    table: &Table,
    discovered: u64,
) -> Result<Option<(Layout, (String, u64), u64)>> {
    let key = key(feed, table.id);
    let Some((bytes, revision)) = root.assignment(&key).await? else {
        return Ok(None);
    };
    let saved: Saved = serde_json::from_slice(&bytes)?;
    if !saved.matches(feed, table, discovered)? {
        return Ok(None);
    }
    Ok(Some((saved.layout, (key, revision), saved.hint)))
}

pub(super) async fn placed(
    root: &Authority,
    feed: &str,
    table: &Table,
    layout: &Layout,
    hint_revision: u64,
    captures: &[(String, String)],
) -> Result<bool> {
    let (target, current_hint) = target_in(root, feed, table.id, captures).await?;
    Ok(current_hint == hint_revision
        && layout.spans.iter().all(|replica| {
            captures
                .iter()
                .any(|(capture, _)| *capture == replica.capture)
        })
        && (layout.spans.len() > table.physical.len()
            || layout
                .spans
                .iter()
                .all(|replica| replica.capture == target.capture)))
}

pub(super) async fn desired(
    root: &Authority,
    config: &Config,
    descriptor: &Descriptor,
    descriptor_revision: u64,
    table: &Table,
) -> Result<Layout> {
    let feed = &descriptor.feed;
    let _admission = root.admit(&crate::source::layout::key(feed)).await?;
    let (plan, plan_revision) = Plan::load(root, feed).await?;
    if let Some(layout) = plan.layout(table) {
        layout.validate(table)?;
        return Ok(layout.clone());
    }
    let captures = root.schedulable_captures(descriptor.source).await?;
    let (target, hint_revision) = target_in(root, feed, table.id, &captures).await?;
    let whole = Layout {
        physical: table.physical.clone(),
        spans: table
            .physical
            .iter()
            .map(|physical| {
                Ok(Replica {
                    id: format!("table-{physical}"),
                    capture: target.capture.clone(),
                    span: super::whole(table, *physical).context("missing discovery span")?,
                })
            })
            .collect::<Result<_>>()?,
    };
    let Some(spec) = &config.region_split else {
        return Ok(whole);
    };
    if !crate::source::regions::splittable(table, Some(spec))? {
        return Ok(whole);
    }
    let discovered = descriptor
        .discovered_ts
        .context("missing discovery boundary")?;
    let saved_key = key(feed, table.id);
    let old = root.assignment(&saved_key).await?;
    let previous = old
        .as_ref()
        .map(|(bytes, _)| serde_json::from_slice::<Saved>(bytes))
        .transpose()?;
    let previous = match previous {
        Some(saved) if saved.matches(feed, table, discovered)? => Some(saved),
        _ => None,
    };
    let layout = if let Some(saved) = previous {
        let mut plan = Plan::default();
        plan.tables.insert(table.id, saved.layout.clone());
        let (mut active, _) = plan.active(&[table], &captures)?;
        let mut layout = active
            .remove(&table.id)
            .context("missing discovery layout")?;
        if layout.spans.len() == table.physical.len() || saved.hint != hint_revision {
            for replica in &mut layout.spans {
                replica.capture = target.capture.clone();
            }
        }
        layout
    } else {
        let mut plan = Plan::default();
        let mut pd = config.connect_pd().await?;
        plan.initialize_regions(&mut pd, &[table], &captures, spec)
            .await?;
        let mut layout = plan.tables.remove(&table.id).unwrap_or(whole);
        layout.spans[0].capture = target.capture.clone();
        layout
    };
    layout.validate(table)?;
    let saved = Saved {
        feed: feed.clone(),
        source: descriptor.source,
        table: table.id,
        discovered,
        hint: hint_revision,
        layout: layout.clone(),
    };
    let bytes = serde_json::to_vec(&saved)?;
    if old.as_ref().is_none_or(|(previous, _)| *previous != bytes) {
        root.bind_assignments(&[
            (descriptor_key(feed, table.id), descriptor_revision),
            (crate::source::layout::key(feed), plan_revision),
            (hint(feed, table.id), hint_revision),
            (saved_key.clone(), old.map_or(0, |(_, revision)| revision)),
        ])
        .await?
        .assign(&saved_key, bytes, &root.capture_id)
        .await?;
    }
    Ok(layout)
}

pub(crate) async fn planned(
    root: &Authority,
    feed: &str,
    table: &Table,
) -> Result<Option<(Layout, Vec<(String, u64)>)>> {
    let descriptor_key = descriptor_key(feed, table.id);
    let Some((bytes, revision)) = root.assignment(&descriptor_key).await? else {
        return Ok(None);
    };
    let descriptor: Descriptor = serde_json::from_slice(&bytes)?;
    if descriptor.feed != feed
        || descriptor.table_id != table.id
        || !descriptor.present
        || descriptor.source.to_string() != feed.split(':').next().unwrap_or("")
    {
        return Ok(None);
    }
    let Some(discovered) = descriptor.discovered_ts else {
        return Ok(None);
    };
    let Some((layout, binding, hint_revision)) = prepared(root, feed, table, discovered).await?
    else {
        return Ok(None);
    };
    let captures = root.schedulable_captures(descriptor.source).await?;
    if !placed(root, feed, table, &layout, hint_revision, &captures).await? {
        return Ok(None);
    }
    Ok(Some((
        layout,
        vec![
            (descriptor_key, revision),
            binding,
            (hint(feed, table.id), hint_revision),
        ],
    )))
}

#[cfg(test)]
#[path = "layout/drain_tests.rs"]
mod drain_tests;

#[cfg(test)]
#[path = "layout/tests.rs"]
mod tests;
