//! Native shouldBlock: table creation/scheduling and barrier WRITE/PASS are
//! separate paths. Count existing physical replicas, not newly created IDs.
use crate::{codec::Table, source::layout::Plan, worker::Config};
use anyhow::{Context, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scope {
    Global,
    Trigger,
    WithTrigger,
    Table,
}

fn scope(kind: u64) -> Scope {
    match kind {
        2 | 21 | 26 => Scope::Global,
        1 | 24 | 25 | 60 | 63 => Scope::Trigger,
        // CREATE LIKE adds the referenced source replicas to the trigger;
        // ordinary CREATE has no existing source in `blocked`.
        3 | 4 | 11 | 14 | 19 | 20 | 23 | 42 | 47 | 64 | 71 | 72 => Scope::WithTrigger,
        _ => Scope::Table,
    }
}

pub(crate) fn required(
    kind: u64,
    tables: &[Table],
    blocked: &[(String, String)],
    plan: &Plan,
) -> bool {
    match scope(kind) {
        Scope::Global => return true,
        Scope::Trigger => return false,
        _ => (),
    }
    let mut count = 0;
    let mut split = false;
    for table in tables.iter().filter(|table| {
        table.present()
            && blocked.iter().any(|(db, name)| {
                db.eq_ignore_ascii_case(&table.db) && name.eq_ignore_ascii_case(&table.name)
            })
    }) {
        count += table.physical.len();
        if let Some(layout) = plan.layout(table) {
            split |= table.physical.iter().any(|id| {
                layout
                    .spans
                    .iter()
                    .filter(|r| r.span.table_id == *id)
                    .count()
                    > 1
            });
        }
    }
    match scope(kind) {
        Scope::WithTrigger => count > 0,
        Scope::Table => count > 1 || split,
        _ => unreachable!(),
    }
}

pub(crate) fn includes_trigger(kind: u64) -> bool {
    scope(kind) != Scope::Table
}

pub(crate) async fn coordinated(
    config: &Config,
    feed: &str,
    kind: u64,
    tables: &[Table],
    blocked: &[(String, String)],
) -> Result<bool> {
    // Whole-table scheduling/DB events need no layout read. A split Source
    // also coordinates MQ DDL, independently of SQL range sink actors.
    let mq_source = config.mq.is_some()
        && config
            .authority
            .as_ref()
            .is_some_and(|authority| authority.epoch > authority.coordinator_epoch);
    let plan = if scope(kind) == Scope::Table && (crate::span_sink::enabled(config) || mq_source) {
        Plan::load(
            config
                .authority
                .as_ref()
                .context("DDL has no span authority")?,
            feed,
        )
        .await?
        .0
    } else {
        Plan::default()
    };
    Ok(required(kind, tables, blocked, &plan))
}

#[cfg(test)]
#[path = "coordination/tests.rs"]
mod tests;
