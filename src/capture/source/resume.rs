//! A live maintainer may retain a complete raw prefix across topology rebuilds.
//! It never supplies a sink checkpoint or an old source assignment.
use super::*;
mod coverage;
pub(super) use coverage::Coverage;

// Raw subscriptions depend on physical keys and row interests. The fresh
// durable catalog decodes retained bytes, as on an unchanged live stream.
#[derive(PartialEq, Eq)]
struct Key {
    source: u64,
    keyspace: Option<super::keyspace::Identity>,
    feed: String,
    tables: Vec<String>,
    old_values: bool,
    recovery: Vec<u8>,
    authority: Option<(String, String, u64, u64)>,
    sorter: crate::sorter::Spec,
    ordered_mq: bool,
    ordered_sql: bool,
}
impl Key {
    fn new(
        source: u64,
        keyspace: Option<super::keyspace::Identity>,
        tables: &[&Table],
        old_values: bool,
        feed: &str,
        control: &crate::worker::Control,
    ) -> Result<Self> {
        Ok(Self {
            source,
            keyspace,
            feed: feed.into(),
            tables: tables
                .iter()
                .map(|table| {
                    serde_json::to_string(&(
                        table.id,
                        &table.physical,
                        table.present(),
                        table.filtered_data,
                        table.deferred_validation,
                        table.needs_old_value(),
                        table.db == "mysql" && table.name == "tidb_ddl_job",
                    ))
                })
                .collect::<serde_json::Result<Vec<_>>>()?,
            old_values,
            recovery: serde_json::to_vec(&control.recovery)?,
            authority: control.authority.as_ref().map(|authority| {
                (
                    authority.capture_id.clone(),
                    authority.local_capture_id.clone(),
                    authority.coordinator_epoch,
                    authority.epoch,
                )
            }),
            sorter: control.sorter.clone(),
            ordered_mq: control.mq.is_some(),
            ordered_sql: control.ordered_transactions,
        })
    }
}

impl Key {
    fn same_interests(&self, other: &Self) -> bool {
        self.source == other.source
            && self.keyspace == other.keyspace
            && self.feed == other.feed
            && self.tables == other.tables
            && self.old_values == other.old_values
            && self.authority == other.authority
            && self.sorter == other.sorter
            && self.ordered_mq == other.ordered_mq
            && self.ordered_sql == other.ordered_sql
    }
}

pub(crate) struct Resume {
    key: Key,
    pub(super) pipeline: Pipeline,
    retired_span_through: u64,
    coverage: Option<Coverage>,
    created_physical: std::collections::BTreeSet<i64>,
}
impl Resume {
    fn capture(
        key: Key,
        mut pipeline: Pipeline,
        retired_span_through: u64,
        mut coverage: Option<Coverage>,
    ) -> Option<Self> {
        if !pipeline.store.can_resume()
            || pipeline.feed != key.feed
            || pipeline.frontier() <= pipeline.checkpoint
        {
            return None;
        }
        if let Some(proof) = &mut coverage {
            if !proof.known() {
                return None;
            }
            proof.prefix(pipeline.checkpoint, pipeline.frontier());
        } else if retired_span_through > pipeline.frontier() {
            return None;
        }
        if !pipeline.store.retain_through(pipeline.frontier()).ok()? {
            return None;
        }
        Some(Self {
            key,
            pipeline,
            retired_span_through,
            coverage,
            created_physical: Default::default(),
        })
    }
    pub(super) fn created_physical(&self) -> &std::collections::BTreeSet<i64> {
        &self.created_physical
    }

    // A published CREATE may add a fresh physical domain to a redo capture.
    // Old source paths retain their complete raw prefix; new paths must start
    // at the exact acknowledged CREATE, never at the cached frontier.
    pub(crate) fn retain_created(
        puller: Puller,
        previous: &[&Table],
        current: &[&Table],
        control: &crate::worker::Control,
    ) -> Option<Self> {
        if control.mq.is_some() || control.span_sinks || !puller.pipeline.feed.contains(":redo:") {
            return None;
        }
        let next = Key::new(
            puller.pd.cluster_id,
            puller.pd.keyspace_identity(),
            current,
            puller.template.extra_op != 0,
            &puller.pipeline.feed,
            control,
        )
        .ok()?;
        let old = Key::new(
            puller.pd.cluster_id,
            puller.pd.keyspace_identity(),
            previous,
            puller.template.extra_op != 0,
            &puller.pipeline.feed,
            control,
        )
        .ok()?;
        let old_ids = previous
            .iter()
            .flat_map(|t| t.physical.iter().copied())
            .collect::<std::collections::BTreeSet<_>>();
        let new_ids = current
            .iter()
            .flat_map(|t| t.physical.iter().copied())
            .collect::<std::collections::BTreeSet<_>>();
        // No physical rewrites, removals, aliases or changed row interests.
        if old.tables.iter().any(|t| !next.tables.contains(t))
            || !old_ids.is_subset(&new_ids)
            || new_ids.len() != current.iter().map(|t| t.physical.len()).sum::<usize>()
            || current.iter().any(|t| {
                t.physical.iter().any(|id| old_ids.contains(id))
                    && t.physical.iter().any(|id| !old_ids.contains(id))
            })
            || old_ids == new_ids
        {
            return None;
        }
        let checkpoint = puller.pipeline.checkpoint;
        let mut retained = Self::retain(puller, previous, control)?;
        if !retained.mq_complete_prefix(checkpoint) {
            return None;
        }
        retained.key = next;
        retained.created_physical = new_ids.difference(&old_ids).copied().collect();
        log::info!("retain redo source prefix across published CREATE feed={} checkpoint={checkpoint} frontier={} added_physical={:?}",retained.key.feed,retained.frontier(),retained.created_physical);
        Some(retained)
    }
    pub(super) fn frontier(&self) -> u64 {
        self.pipeline.frontier()
    }
    pub(super) fn into_parts(self) -> (Pipeline, Coverage, u64) {
        (
            self.pipeline,
            self.coverage.unwrap_or_else(Coverage::unknown),
            self.retired_span_through,
        )
    }
    fn mq_complete_prefix(&self, checkpoint: u64) -> bool {
        // MQ has one ordered durable prefix. SQL's independently recovered
        // physical-table/range floors cannot certify missing MQ input.
        checkpoint >= self.retired_span_through
            && self
                .coverage
                .as_ref()
                .is_some_and(|c| c.covered(&[], checkpoint))
    }
    pub(crate) fn retain(
        puller: Puller,
        tables: &[&Table],
        control: &crate::worker::Control,
    ) -> Option<Self> {
        if puller.members.is_none()
            || puller.span.is_some()
            || !puller.future.is_empty()
            || !puller.refresh_tasks.is_empty()
            || control.bdr_mode
        {
            log::debug!("discard source prefix feed={} checkpoint={} frontier={} managed={} future={} refreshing={} partial_range={} store_ready={}",puller.pipeline.feed,puller.pipeline.checkpoint,puller.pipeline.frontier(),puller.members.is_some(),puller.future.len(),puller.refresh_tasks.len(),puller.retired_span_through>puller.pipeline.checkpoint,puller.pipeline.store.can_resume());
            return None;
        }
        let key = Key::new(
            puller.pd.cluster_id,
            puller.pd.keyspace_identity(),
            tables,
            puller.template.extra_op != 0,
            &puller.pipeline.feed,
            control,
        )
        .ok()?;
        let checkpoint = puller.pipeline.checkpoint;
        let frontier = puller.pipeline.frontier();
        let feed = puller.pipeline.feed.clone();
        let retired_span_through = puller.retired_span_through;
        let store_ready = puller.pipeline.store.can_resume();
        let tracked = Some(puller.coverage);
        let result = Self::capture(key, puller.pipeline, retired_span_through, tracked)
            .filter(|cached| !cached.key.ordered_mq || cached.mq_complete_prefix(checkpoint));
        log::debug!("save source prefix feed={feed} checkpoint={checkpoint} frontier={frontier} retired_span_through={retired_span_through} store_ready={store_ready} frontier_advances={} retired_prefix_complete={} retained={}",frontier>checkpoint,retired_span_through<=frontier,result.is_some());
        result
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn take(
        mut self,
        source: u64,
        keyspace: Option<super::keyspace::Identity>,
        tables: &[&Table],
        checkpoint: u64,
        old_values: bool,
        feed: &str,
        control: &crate::worker::Control,
    ) -> Result<Option<Self>> {
        if control.bdr_mode {
            return Ok(None);
        }
        let expected = Key::new(source, keyspace, tables, old_values, feed, control)?;
        let legacy = self.key == expected && checkpoint >= self.retired_span_through;
        let interval_covered = self
            .coverage
            .as_ref()
            .is_some_and(|c| c.covered_with_startup(&control.recovery, checkpoint));
        // Tracked raw holes remain mandatory even if mutable recovery control
        // happens to equal the key captured at retention time.
        let covered = if !self.created_physical.is_empty() {
            checkpoint == self.pipeline.checkpoint
                && self.key == expected
                && self.mq_complete_prefix(checkpoint)
        } else if expected.ordered_mq {
            self.key == expected && self.mq_complete_prefix(checkpoint)
        } else if self.coverage.is_some() {
            interval_covered
        } else {
            legacy
        };
        if !self.key.same_interests(&expected)
            || checkpoint < self.pipeline.checkpoint
            || checkpoint >= self.pipeline.frontier()
            || !covered
            || !self.pipeline.store.can_resume()
        {
            log::debug!("reject source prefix feed={feed} old_checkpoint={} checkpoint={checkpoint} frontier={} retired_span_through={} checkpoint_regressed={} checkpoint_after_frontier={} retirement_covered={} interval_covered={interval_covered} store_ready={} checkpoint_covered={} source_match={} keyspace_match={} tables_match={} recovery_match={} authority_match={} old_values_match={} sorter_match={}",self.pipeline.checkpoint,self.pipeline.frontier(),self.retired_span_through,checkpoint<self.pipeline.checkpoint,checkpoint>=self.pipeline.frontier(),checkpoint>=self.retired_span_through,self.pipeline.store.can_resume(),checkpoint>=self.pipeline.checkpoint&&checkpoint<self.pipeline.frontier()&&checkpoint>=self.retired_span_through,self.key.source==expected.source,self.key.keyspace==expected.keyspace,self.key.tables==expected.tables,self.key.recovery==expected.recovery,self.key.authority==expected.authority,self.key.old_values==expected.old_values,self.key.sorter==expected.sorter);
            return Ok(None);
        }
        let saved_checkpoint = self.pipeline.checkpoint;
        // Only this freshly read global SQL prefix advances the source store.
        self.pipeline.acknowledge(checkpoint).await?;
        if legacy {
            log::info!("accept recovered source prefix feed={feed} old_checkpoint={saved_checkpoint} checkpoint={checkpoint} retired_span_through={} frontier={}",self.retired_span_through,self.pipeline.frontier());
        } else {
            let c = self.coverage.as_ref().unwrap();
            log::info!("accept interval-covered source prefix feed={feed} old_checkpoint={saved_checkpoint} checkpoint={checkpoint} frontier={} retired_span_through={} missing_spans={} proof_truncated={} coverage_proof={}",self.pipeline.frontier(),self.retired_span_through,c.len(),c.len()>64,c.proof(&control.recovery,checkpoint));
        }
        if let Some(c) = &mut self.coverage {
            c.prefix(checkpoint, self.pipeline.frontier());
        }
        Ok(Some(self))
    }
}

pub(super) async fn first_live_commit(
    pipeline: &mut Pipeline,
    span: &Span,
    after: u64,
    end: u64,
    cached_through: u64,
) -> Result<Option<u64>> {
    pipeline
        .store
        .first_span_stamp(after.max(cached_through), end, span)
        .await
}

#[cfg(test)]
#[path = "resume/tests.rs"]
mod tests;
