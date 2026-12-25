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
mod tests {
    use super::*;
    use crate::cdcpb::event::{LogType, Row};

    fn table() -> Table {
        let value: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/preflight-catalog.json"
        ))
        .unwrap();
        Table::from_value(&value["tables"][0], "test", "resume").unwrap()
    }
    fn row(ts: u64, key: u8) -> Row {
        Row {
            r#type: LogType::Committed as i32,
            op_type: 1,
            key: vec![key],
            value: vec![ts as u8],
            start_ts: ts - 1,
            commit_ts: ts,
            ..Default::default()
        }
    }
    async fn fixture() -> (std::path::PathBuf, Table, crate::worker::Control, Pipeline) {
        let root = std::env::temp_dir().join(format!("source-resume-{}", uuid::Uuid::new_v4()));
        let table = table();
        let (_, control) = crate::worker::Control::new(String::new());
        let mut pipeline = Pipeline::new(
            [1, 2],
            10,
            "7:managed:c:f",
            &root,
            control.sorter.clone(),
            control.stats.clone(),
        )
        .await
        .unwrap();
        pipeline.store.begin().await.unwrap();
        for id in [1, 2] {
            pipeline
                .push(
                    id,
                    Row {
                        r#type: LogType::Initialized as i32,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        pipeline.push(1, row(20, 1)).await.unwrap();
        pipeline.push(2, row(30, 2)).await.unwrap();
        pipeline
            .push(
                1,
                Row {
                    r#type: LogType::Prewrite as i32,
                    op_type: 1,
                    key: vec![9],
                    value: vec![9],
                    start_ts: 39,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        pipeline.resolve(&[1, 2], 40);
        pipeline.store.finish().await.unwrap();
        (root, table, control, pipeline)
    }
    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_redo_create_rebind_preserves_old_rows_and_gates_new_domain() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let token = uuid::Uuid::new_v4().to_string();
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence = crate::presence::Presence::register(
            &endpoint,
            &format!("redo-create-prefix-{token}"),
            &address,
            failed,
        )
        .await
        .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let owner = presence.authority().unwrap();
        let mut pd = Pd::connect(&endpoint).await.unwrap();
        let now = pd.tso().await.unwrap();
        let checkpoint = (now.0 as u64) << 18 | now.1 as u64;
        let feed = format!("{}:redo:{token}", pd.cluster_id);
        let parent = owner
            .assign(&feed, b"redo-create".to_vec(), &owner.local_capture_id)
            .await
            .unwrap();
        let root = std::env::temp_dir().join(format!("redo-create-prefix-{token}"));
        let (_stop, mut control) = crate::worker::Control::new(String::new());
        control.authority = Some(parent);
        control.sorter_dir = root.clone();
        control.downstream = "mysql://root@127.0.0.1:1/unused".into();
        let previous = table();
        assert_eq!(previous.physical.len(), 1);
        let mut info: serde_json::Value = serde_json::from_str(&previous.fingerprint).unwrap();
        info["id"] = (previous.id + 100).into();
        let created = Table::from_value(&info, "test", "created").unwrap();
        assert_ne!(created.physical, previous.physical);
        let mut puller =
            Puller::connect(&mut pd, &[&previous], checkpoint, true, &feed, &mut control)
                .await
                .unwrap();
        let old_row = row(checkpoint + 30, 2);
        puller.pipeline.store.begin().await.unwrap();
        puller.pipeline.push(1, old_row.clone()).await.unwrap();
        puller.pipeline.resolve(&[1], checkpoint + 40);
        puller.pipeline.store.finish().await.unwrap();
        puller.pipeline.acknowledge(checkpoint + 10).await.unwrap();
        let cache =
            Resume::retain_created(puller, &[&previous], &[&previous, &created], &control).unwrap();
        assert_eq!(
            cache.created_physical(),
            &std::collections::BTreeSet::from([created.physical[0]])
        );
        let mut puller = Puller::connect_cached(
            &mut pd,
            &[&previous, &created],
            checkpoint + 10,
            true,
            &feed,
            &mut control,
            Some(cache),
        )
        .await
        .unwrap();
        let old_path = puller
            .source_ranges
            .iter()
            .find(|(span, _)| span.table_id == previous.physical[0])
            .unwrap()
            .1;
        let new_path = puller
            .source_ranges
            .iter()
            .find(|(span, _)| span.table_id == created.physical[0])
            .unwrap()
            .1;
        assert_ne!(old_path, new_path);
        assert_eq!(
            puller.pipeline.region_resolved(old_path).unwrap(),
            checkpoint + 40
        );
        assert_eq!(
            puller.pipeline.region_resolved(new_path).unwrap(),
            checkpoint + 10
        );
        let collector = puller.flow.collector.as_ref().unwrap();
        assert_eq!(collector.cursor(old_path).1, checkpoint + 40);
        assert_eq!(collector.cursor(new_path).1, checkpoint + 10);
        assert_eq!(puller.pipeline.frontier(), checkpoint + 10);
        assert!(puller.pipeline.acknowledge(checkpoint + 20).await.is_err());
        assert_eq!(
            puller
                .pipeline
                .store
                .batch(checkpoint + 30, &[], None)
                .await
                .unwrap(),
            vec![old_row]
        );
        let new_row = row(checkpoint + 20, 3);
        puller.pipeline.store.begin().await.unwrap();
        puller
            .pipeline
            .push(new_path, new_row.clone())
            .await
            .unwrap();
        puller.pipeline.resolve(&[new_path], checkpoint + 40);
        puller.pipeline.store.finish().await.unwrap();
        assert_eq!(puller.pipeline.frontier(), checkpoint + 40);
        assert_eq!(
            puller
                .pipeline
                .store
                .batch(checkpoint + 20, &[], None)
                .await
                .unwrap(),
            vec![new_row]
        );
        puller.pipeline.acknowledge(checkpoint + 40).await.unwrap();
        drop(puller);
        presence.close().await;
        std::fs::remove_dir_all(root).unwrap();
        println!("REDO_CREATE_PREFIX_NATIVE old_domain_retained=true new_domain_starts_at_create=true collector_floors_verified=true premature_ack_rejected=true");
    }
    #[tokio::test]
    async fn ordered_mq_reuse_requires_a_complete_global_raw_prefix() {
        for (hole, retired, known, ready) in [
            (false, 10, true, true),
            (true, 10, true, false),
            (false, 25, true, false),
            (false, 10, false, false),
        ] {
            let (root, table, control, pipeline) = fixture().await;
            let sql_key = Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap();
            let mut mq_key = Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap();
            mq_key.ordered_mq = true;
            assert!(!mq_key.same_interests(&sql_key));
            let mut coverage = if known {
                Coverage::default()
            } else {
                Coverage::unknown()
            };
            let span = Span {
                table_id: table.id,
                start: vec![1],
                end: vec![9],
            };
            if hole {
                coverage.record(&span, 25, 10);
            }
            let cached = Resume::capture(mq_key, pipeline, retired, Some(coverage));
            if !known {
                assert!(cached.is_none());
            } else {
                let mut cached = cached.unwrap();
                assert_eq!(cached.mq_complete_prefix(10), ready);
                assert!(cached.mq_complete_prefix(25));
                assert_eq!(cached.pipeline.checkpoint, 10);
                assert_eq!(cached.pipeline.frontier(), 40);
                assert_eq!(
                    cached.pipeline.store.batch(20, &[], None).await.unwrap(),
                    vec![row(20, 1)]
                );
            }
            std::fs::remove_dir_all(root).unwrap();
        }
    }
    #[tokio::test]
    async fn complete_cached_rows_survive_new_sources_without_advancing_the_sink_prefix() {
        let (root, table, control, pipeline) = fixture().await;
        let key = Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap();
        let cache = Resume::capture(key, pipeline, 10, None).unwrap();
        assert!(crate::sorter::Store::open(
            &root,
            "7:managed:c:f",
            control.sorter.clone(),
            control.stats.clone()
        )
        .await
        .is_err());
        let mut restored = cache
            .take(7, None, &[&table], 10, true, "7:managed:c:f", &control)
            .await
            .unwrap()
            .map(|retained| retained.pipeline)
            .unwrap()
            .rebind_sources(vec![7, 8], 40)
            .await
            .unwrap();
        assert_eq!(restored.checkpoint, 10);
        assert_eq!(restored.frontier(), 40);
        assert_eq!(
            restored.store.batch(20, &[], None).await.unwrap(),
            vec![row(20, 1)]
        );
        assert_eq!(
            restored.store.batch(30, &[], None).await.unwrap(),
            vec![row(30, 2)]
        );
        assert_eq!(restored.store.prewrite_count().unwrap(), 0);
        restored.store.begin().await.unwrap();
        for id in [7, 8] {
            restored
                .push(
                    id,
                    Row {
                        r#type: LogType::Initialized as i32,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        restored.push(7, row(50, 3)).await.unwrap();
        restored.resolve(&[7, 8], 60);
        restored.store.finish().await.unwrap();
        restored.acknowledge(30).await.unwrap();
        assert!(restored.store.first(30).await.unwrap().is_none());
        assert_eq!(
            restored.store.batch(50, &[], None).await.unwrap(),
            vec![row(50, 3)]
        );
        drop(restored);
        let fresh = crate::sorter::Store::open(
            &root,
            "7:managed:c:f",
            control.sorter.clone(),
            control.stats.clone(),
        )
        .await
        .unwrap();
        drop(fresh);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn changed_source_feed_checkpoint_interest_or_recovery_rejects_reuse() {
        for scenario in 0..11 {
            let (root, table, mut control, pipeline) = fixture().await;
            let key = Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap();
            let cache = Resume::capture(key, pipeline, 10, None).unwrap();
            let (mut source, mut feed, mut checkpoint, mut old_values) =
                (7, "7:managed:c:f", 10, true);
            let mut next = table.clone();
            match scenario {
                0 => source = 8,
                1 => feed = "7:managed:c:other",
                2 => checkpoint = 9,
                3 => old_values = false,
                4 => {
                    next.db = "mysql".into();
                    next.name = "tidb_ddl_job".into();
                }
                5 => control.sorter.memory_quota_bytes /= 2,
                6 => {
                    control.recovery.positions.insert(
                        123,
                        crate::ddl_ts::Start {
                            ts: 25,
                            skip_dml: false,
                            skip_syncpoint: false,
                        },
                    );
                }
                7 => next.filtered_data = !next.filtered_data,
                8 => next.deferred_validation = !next.deferred_validation,
                9 => next.physical[0] += 1,
                10 => control.bdr_mode = true,
                _ => unreachable!(),
            };
            assert!(
                cache
                    .take(
                        source,
                        None,
                        &[&next],
                        checkpoint,
                        old_values,
                        feed,
                        &control
                    )
                    .await
                    .unwrap()
                    .map(|retained| retained.pipeline)
                    .is_none(),
                "scenario {scenario}"
            );
            std::fs::remove_dir_all(root).unwrap();
        }
    }
    #[tokio::test]
    async fn partial_range_retirement_cannot_certify_a_complete_cached_prefix() {
        let (root, table, control, pipeline) = fixture().await;
        assert!(Resume::capture(
            Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap(),
            pipeline,
            30,
            None
        )
        .unwrap()
        .take(7, None, &[&table], 10, true, "7:managed:c:f", &control)
        .await
        .unwrap()
        .map(|retained| retained.pipeline)
        .is_none());
        std::fs::remove_dir_all(root).unwrap();
        let (root, table, control, mut pipeline) = fixture().await;
        pipeline.acknowledge(30).await.unwrap();
        let cache = Resume::capture(
            Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap(),
            pipeline,
            30,
            None,
        )
        .unwrap();
        assert!(cache
            .take(7, None, &[&table], 30, true, "7:managed:c:f", &control)
            .await
            .unwrap()
            .map(|retained| retained.pipeline)
            .is_some());
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn historical_cached_rows_do_not_rewind_the_new_collectors_live_handler() {
        let (root, _table, _control, mut pipeline) = fixture().await;
        let span = Span {
            table_id: 1,
            start: vec![0],
            end: vec![255],
        };
        assert!(first_live_commit(&mut pipeline, &span, 10, 40, 40)
            .await
            .unwrap()
            .is_none());
        pipeline.store.begin().await.unwrap();
        pipeline.push(1, row(50, 3)).await.unwrap();
        pipeline.resolve(&[1, 2], 60);
        pipeline.store.finish().await.unwrap();
        assert_eq!(
            first_live_commit(&mut pipeline, &span, 10, 60, 40)
                .await
                .unwrap(),
            Some(50)
        );
        assert_eq!(
            first_live_commit(&mut pipeline, &span, 10, 60, 0)
                .await
                .unwrap(),
            Some(20)
        );
        drop(pipeline);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn open_sorter_transaction_is_never_a_complete_handoff() {
        let (root, table, control, mut pipeline) = fixture().await;
        pipeline.store.begin().await.unwrap();
        pipeline.push(1, row(35, 4)).await.unwrap();
        assert!(Resume::capture(
            Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap(),
            pipeline,
            10,
            None
        )
        .is_none());
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn no_read_ahead_or_wrong_frontier_cannot_supply_an_advanced_source_start() {
        let (root, _table, _control, pipeline) = fixture().await;
        assert!(pipeline.rebind_sources(vec![7, 8], 41).await.is_err());
        // The failed rebind happened before mutation; a new independent
        // fixture checks the empty-prefix case without relying on that value.
        std::fs::remove_dir_all(root).unwrap();
        let (root, table, control, mut pipeline) = fixture().await;
        pipeline.acknowledge(40).await.unwrap();
        assert!(Resume::capture(
            Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap(),
            pipeline,
            40,
            None
        )
        .is_none());
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn durable_sql_prefix_selects_only_unacknowledged_cached_rows() {
        for checkpoint in [9, 20, 25, 30, 40, 41] {
            let (root, table, control, pipeline) = fixture().await;
            let key = Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap();
            let cache = Resume::capture(key, pipeline, 10, None).unwrap();
            let restored = cache
                .take(
                    7,
                    None,
                    &[&table],
                    checkpoint,
                    true,
                    "7:managed:c:f",
                    &control,
                )
                .await
                .unwrap()
                .map(|retained| retained.pipeline);
            if matches!(checkpoint, 9 | 40 | 41) {
                assert!(restored.is_none(), "checkpoint {checkpoint}");
            } else {
                let mut restored = restored
                    .unwrap()
                    .rebind_sources(vec![7, 8], 40)
                    .await
                    .unwrap();
                assert_eq!(restored.checkpoint, checkpoint);
                assert_eq!(restored.frontier(), 40);
                assert!(restored
                    .store
                    .batch(20, &[], None)
                    .await
                    .unwrap()
                    .is_empty());
                assert_eq!(
                    restored.store.batch(30, &[], None).await.unwrap(),
                    if checkpoint < 30 {
                        vec![row(30, 2)]
                    } else {
                        vec![]
                    }
                );
                drop(restored);
            }
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[tokio::test]
    async fn current_catalog_rename_keeps_raw_rows_with_the_same_source_interests() {
        for checkpoint in [10, 25] {
            let (root, table, control, pipeline) = fixture().await;
            let mut schema: serde_json::Value = serde_json::from_str(&table.fingerprint).unwrap();
            schema["cols"][0]["name"] = serde_json::json!({"O":"renamed_id","L":"renamed_id"});
            let next = Table::from_value(&schema, "renamed_db", "renamed_table").unwrap();
            assert_ne!(table.fingerprint, next.fingerprint);
            assert_ne!(table.columns[0].name, next.columns[0].name);
            assert!(super::super::same_subscriptions(
                std::slice::from_ref(&table),
                std::slice::from_ref(&next)
            ));
            let cache = Resume::capture(
                Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap(),
                pipeline,
                10,
                None,
            )
            .unwrap();
            let mut restored = cache
                .take(
                    7,
                    None,
                    &[&next],
                    checkpoint,
                    true,
                    "7:managed:c:f",
                    &control,
                )
                .await
                .unwrap()
                .map(|retained| retained.pipeline)
                .unwrap();
            assert_eq!(restored.checkpoint, checkpoint);
            assert_eq!(restored.frontier(), 40);
            assert_eq!(
                restored.store.batch(30, &[], None).await.unwrap(),
                vec![row(30, 2)]
            );
            drop(restored);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[tokio::test]
    async fn durable_global_prefix_must_cover_every_locally_retired_range() {
        for checkpoint in [10, 24, 25, 30] {
            let (root, table, control, mut pipeline) = fixture().await;
            // The first range retired its row at 20 while the global source
            // checkpoint was still 10. Its high watermark is evidence of a
            // hole, never evidence that the other range was delivered.
            let retired = Span {
                table_id: 1,
                start: vec![0],
                end: vec![2],
            };
            pipeline
                .store
                .acknowledge_span(&retired, 25, |_| {})
                .await
                .unwrap();
            let cache = Resume::capture(
                Key::new(7, None, &[&table], true, "7:managed:c:f", &control).unwrap(),
                pipeline,
                25,
                None,
            )
            .unwrap();
            let restored = cache
                .take(
                    7,
                    None,
                    &[&table],
                    checkpoint,
                    true,
                    "7:managed:c:f",
                    &control,
                )
                .await
                .unwrap()
                .map(|retained| retained.pipeline);
            if checkpoint < 25 {
                assert!(
                    restored.is_none(),
                    "checkpoint {checkpoint} leaves an uncovered hole"
                );
            } else {
                let mut restored = restored.unwrap();
                assert_eq!(restored.checkpoint, checkpoint);
                assert!(restored
                    .store
                    .batch(20, &[], None)
                    .await
                    .unwrap()
                    .is_empty());
                assert_eq!(
                    restored.store.batch(30, &[], None).await.unwrap(),
                    if checkpoint < 30 {
                        vec![row(30, 2)]
                    } else {
                        vec![]
                    }
                );
                drop(restored);
            }
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[tokio::test]
    async fn keyspace_identity_rejects_retained_rows_from_another_namespace() {
        use super::super::keyspace::Identity;
        let scope = |id| {
            Some(Identity {
                name: format!("keyspace-{id}"),
                id,
            })
        };
        for (saved, next) in [
            (scope(1), scope(2)),
            (None, scope(0)),
            (scope(0), None),
            (scope(1), scope(1)),
        ] {
            let same = saved == next;
            let (root, table, control, pipeline) = fixture().await;
            let key = Key::new(7, saved, &[&table], true, "7:managed:c:f", &control).unwrap();
            let cache = Resume::capture(key, pipeline, 10, None).unwrap();
            let result = cache
                .take(7, next, &[&table], 10, true, "7:managed:c:f", &control)
                .await
                .unwrap();
            assert_eq!(result.is_some(), same, "cross-keyspace cache reuse");
            if let Some(mut result) = result {
                assert_eq!(result.pipeline.checkpoint, 10);
                assert_eq!(
                    result
                        .pipeline
                        .store
                        .batch(20, &[], None)
                        .await
                        .unwrap()
                        .len(),
                    1
                );
            }
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    mod span_checkpoint_test {
        //! Real SQL recovery boundaries and real source rebind, with committed raw input.
        use super::*;
        use serde_json::{json, Value};
        use sqlx::Connection;
        use std::path::PathBuf;

        struct Fixture {
            _listener: tokio::net::TcpListener,
            pd: Pd,
            down: sqlx::MySqlConnection,
            presence: crate::presence::Presence,
            parent: crate::presence::Authority,
            table: Table,
            feed: String,
            root: PathBuf,
            checkpoint: u64,
            whole: Span,
            left: Span,
            right: Span,
            middle: Vec<u8>,
            control: crate::worker::Control,
        }
        impl Fixture {
            async fn new(kind: &str) -> Self {
                let endpoint = std::env::var("SPAN_PREFIX_TEST_PD").unwrap();
                let target = std::env::var("SPAN_PREFIX_TEST_TARGET").unwrap();
                let token = uuid::Uuid::new_v4().simple().to_string();
                // Keep the transport open without emitting frames. Tests commit their
                // own complete raw input; a refused socket must not fail the collector
                // before the extension entry can register its new source path.
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = listener.local_addr().unwrap().to_string();
                let (failed, _) = tokio::sync::watch::channel(false);
                let mut presence = crate::presence::Presence::register(
                    &endpoint,
                    &format!("prefix-{token}"),
                    &address,
                    failed,
                )
                .await
                .unwrap();
                assert!(presence.try_lead().await.unwrap());
                let owner = presence.authority().unwrap();
                let mut pd = Pd::connect(&endpoint).await.unwrap();
                let (physical, logical) = pd.tso().await.unwrap();
                let checkpoint = (physical as u64) << 18 | logical as u64;
                let feed = format!("{}:managed:{token}:{kind}", pd.cluster_id);
                let parent = owner
                    .assign(&feed, b"prefix".to_vec(), &owner.local_capture_id)
                    .await
                    .unwrap();
                let value: Value = serde_json::from_str(include_str!(
                    "../../../tests/fixtures/add-column-job.json"
                ))
                .unwrap();
                let table =
                    Table::from_value(&value["binlog"]["TableInfo"], "test", "items").unwrap();
                let (start, end) = table.spans().remove(0);
                let mut middle = table.prefix.clone();
                middle.extend_from_slice(&((5u64) ^ (1 << 63)).to_be_bytes());
                let middle = crate::codec::comparable(&middle);
                let whole = Span {
                    table_id: table.id,
                    start: start.clone(),
                    end: end.clone(),
                };
                let left = Span {
                    table_id: table.id,
                    start,
                    end: middle.clone(),
                };
                let right = Span {
                    table_id: table.id,
                    start: middle.clone(),
                    end,
                };
                let root = std::env::temp_dir().join(format!("span-prefix-{token}"));
                let (_stop, mut control) = crate::worker::Control::new(String::new());
                control.authority = Some(parent.clone());
                control.downstream = target.clone();
                control.span_sinks = true;
                control.sorter_dir = root.clone();
                let mut down = crate::sql_sink::connect(&target).await.unwrap();
                crate::worker::metadata(&mut down).await.unwrap();
                sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,?,?)")
                    .bind(&feed)
                    .bind(checkpoint)
                    .bind("{}")
                    .execute(&mut down)
                    .await
                    .unwrap();
                Self {
                    _listener: listener,
                    pd,
                    down,
                    presence,
                    parent,
                    table,
                    feed,
                    root,
                    checkpoint,
                    whole,
                    left,
                    right,
                    middle,
                    control,
                }
            }
            fn raw(&self, id: u64, offset: u64) -> Row {
                let mut key = self.table.prefix.clone();
                key.extend_from_slice(&(id ^ (1 << 63)).to_be_bytes());
                Row {
                    r#type: LogType::Committed as i32,
                    op_type: 1,
                    key,
                    value: vec![id as u8],
                    old_value: vec![0],
                    start_ts: self.checkpoint + offset - 1,
                    commit_ts: self.checkpoint + offset,
                    ..Default::default()
                }
            }
            async fn connect(&mut self, resume: Option<Resume>, checkpoint: u64) -> Puller {
                Puller::connect_cached(
                    &mut self.pd,
                    &[&self.table],
                    checkpoint,
                    true,
                    &self.feed,
                    &mut self.control,
                    resume,
                )
                .await
                .unwrap()
            }
            async fn seed(&mut self, floor: u64) -> Puller {
                if floor > 0 {
                    self.control.recovery.positions.insert(
                        self.table.id,
                        crate::ddl_ts::Start {
                            ts: self.checkpoint + floor,
                            ..Default::default()
                        },
                    );
                }
                let mut puller = self.connect(None, self.checkpoint).await;
                puller.pipeline.store.begin().await.unwrap();
                if floor < 10 {
                    puller.pipeline.push(1, self.raw(1, 10)).await.unwrap();
                }
                puller.pipeline.push(1, self.raw(9, 30)).await.unwrap();
                puller.pipeline.resolve(&[1], self.checkpoint + 40);
                puller.pipeline.store.finish().await.unwrap();
                puller
            }
            async fn bounds(&mut self, values: Vec<(Span, u64)>) {
                sqlx::query("DELETE FROM tidb_cdc.span_checkpoints WHERE feed=?")
                    .bind(&self.feed)
                    .execute(&mut self.down)
                    .await
                    .unwrap();
                for (index, (span, offset)) in values.into_iter().enumerate() {
                    sqlx::query("INSERT INTO tidb_cdc.span_checkpoints(feed,span,table_id,start_key,end_key,ts,schema_hash) VALUES(?,?,?,?,?,?,?)").bind(&self.feed).bind(format!("proof-{index}")).bind(span.table_id).bind(&span.start).bind(&span.end).bind(self.checkpoint+offset).bind([0u8;32].as_slice()).execute(&mut self.down).await.unwrap();
                }
            }
            async fn fresh(&mut self) -> u64 {
                let checkpoint: u64 =
                    sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                        .bind(&self.feed)
                        .fetch_one(&mut self.down)
                        .await
                        .unwrap();
                self.control.recovery = Default::default();
                self.control.recovery.span_boundaries =
                    crate::span_sink::boundaries(&mut self.down, &self.feed, checkpoint)
                        .await
                        .unwrap();
                checkpoint
            }
            async fn native_floor(&mut self, offset: u64) {
                let identity = crate::ddl_ts::Identity::managed(
                    Some(&self.parent),
                    &self.feed,
                    &self.control.downstream,
                )
                .unwrap()
                .unwrap();
                crate::ddl_ts::create(&mut self.down).await.unwrap();
                let finished = !self.feed.ends_with("original-floor-skip-flag");
                sqlx::query("INSERT INTO tidb_cdc.ddl_ts_v1(ticdc_cluster_id,changefeed,ddl_ts,table_id,finished,is_syncpoint) VALUES(?,?,?,?,?,FALSE) ON DUPLICATE KEY UPDATE ddl_ts=VALUES(ddl_ts),finished=VALUES(finished),is_syncpoint=FALSE")
            .bind(&identity.cluster).bind(&identity.changefeed).bind((self.checkpoint+offset).to_string()).bind(self.table.id).bind(finished).execute(&mut self.down).await.unwrap();
                let r = crate::ddl_ts::table_recovery(
                    &mut self.down,
                    Some(&identity),
                    &[self.table.id],
                    &[self.checkpoint as i64],
                    false,
                )
                .await
                .unwrap()[0];
                assert_eq!(r.ts as u64, self.checkpoint + offset - u64::from(!finished));
                self.control.recovery.positions.insert(
                    self.table.id,
                    crate::ddl_ts::Start {
                        ts: r.ts as u64,
                        skip_dml: r.skip_dml,
                        skip_syncpoint: r.skip_syncpoint,
                    },
                );
            }
            async fn root_unchanged(&mut self, expected: u64) {
                let checkpoint: u64 =
                    sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                        .bind(&self.feed)
                        .fetch_one(&mut self.down)
                        .await
                        .unwrap();
                assert_eq!(checkpoint, expected);
                self.parent.check().await.unwrap();
            }
            async fn close(mut self) {
                self.down.close().await.unwrap();
                self.presence.close().await;
                std::fs::remove_dir_all(&self.root).unwrap();
            }
        }

        #[tokio::test]
        #[ignore = "requires disposable SPAN_PREFIX_TEST_TARGET and bootstrapped independent SPAN_PREFIX_TEST_PD"]
        async fn fresh_sql_span_coverage_reuses_only_complete_source_prefixes() {
            let mut results = Vec::new();
            for case in [
                "covered-retirement",
                "covered-to-last-row",
                "empty-retirement",
                "overlap",
                "gap",
                "stale-piece",
                "wrong-table",
                "wrong-range",
                "root-regressed",
                "original-floor-covered",
                "original-floor-gap",
                "original-floor-low",
                "original-floor-forgotten-control",
                "original-floor-native-start",
                "original-floor-skip-flag",
                "second-reuse-covered",
                "second-reuse-lost",
            ] {
                let mut f = Fixture::new(case).await;
                let original =
                    case.starts_with("original-floor") || case.starts_with("second-reuse");
                let mut puller = f.seed(if original { 25 } else { 0 }).await;
                if case == "empty-retirement" {
                    let span = Span {
                        table_id: f.table.id,
                        start: crate::codec::comparable(&f.raw(3, 10).key),
                        end: crate::codec::comparable(&f.raw(4, 10).key),
                    };
                    puller
                        .acknowledge_span(&span, f.checkpoint + 25)
                        .await
                        .unwrap();
                } else if !original {
                    puller
                        .acknowledge_span(&f.left, f.checkpoint + 25)
                        .await
                        .unwrap();
                    assert!(puller
                        .pipeline
                        .store
                        .batch(f.checkpoint + 10, &[], None)
                        .await
                        .unwrap()
                        .is_empty());
                }
                if case == "original-floor-forgotten-control" {
                    f.control.recovery = Default::default();
                }
                let cached = Resume::retain(puller, &[&f.table], &f.control)
                    .expect("complete committed prefix was not retained");
                let bounds = match case {
                    "covered-retirement" => vec![(f.left.clone(), 25)],
                    "covered-to-last-row" => vec![(f.left.clone(), 10)],
                    "empty-retirement" => vec![],
                    "overlap" => {
                        let mut edge = f.middle.clone();
                        edge.push(0);
                        vec![
                            (
                                Span {
                                    end: edge,
                                    ..f.left.clone()
                                },
                                25,
                            ),
                            (f.left.clone(), 26),
                        ]
                    }
                    "gap" => {
                        let mut end = f.left.start.clone();
                        end.push(0);
                        vec![(
                            Span {
                                end,
                                ..f.left.clone()
                            },
                            25,
                        )]
                    }
                    "stale-piece" => vec![(f.left.clone(), 9)],
                    "wrong-table" => vec![(
                        Span {
                            table_id: f.table.id + 1,
                            ..f.left.clone()
                        },
                        25,
                    )],
                    "wrong-range" => vec![(f.right.clone(), 25)],
                    "original-floor-gap" => vec![(f.left.clone(), 25)],
                    "original-floor-low" => vec![(f.whole.clone(), 24)],
                    "original-floor-forgotten-control"
                    | "original-floor-native-start"
                    | "original-floor-skip-flag" => vec![],
                    _ => vec![(f.whole.clone(), 25)],
                };
                f.bounds(bounds).await;
                if case == "root-regressed" {
                    sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=? WHERE feed=?")
                        .bind(f.checkpoint - 1)
                        .bind(&f.feed)
                        .execute(&mut f.down)
                        .await
                        .unwrap();
                }
                let checkpoint = f.fresh().await;
                if matches!(
                    case,
                    "original-floor-native-start" | "original-floor-skip-flag"
                ) {
                    f.native_floor(25).await;
                }
                let mut restored = f.connect(Some(cached), checkpoint).await;
                let expected = matches!(
                    case,
                    "covered-retirement"
                        | "covered-to-last-row"
                        | "empty-retirement"
                        | "overlap"
                        | "original-floor-covered"
                        | "original-floor-native-start"
                        | "second-reuse-covered"
                        | "second-reuse-lost"
                );
                if (restored.cached_through == f.checkpoint + 40) != expected {
                    f.root_unchanged(checkpoint).await;
                    drop(restored);
                    f.close().await;
                    panic!("fresh SQL span coverage must preserve the complete cached prefix only when every missing interval is covered: {case}");
                }
                if expected {
                    if case == "empty-retirement" {
                        assert_eq!(
                            restored
                                .pipeline
                                .store
                                .batch(f.checkpoint + 10, &[], None)
                                .await
                                .unwrap(),
                            vec![f.raw(1, 10)]
                        );
                    }
                    assert_eq!(restored.pipeline.checkpoint, checkpoint);
                    assert_eq!(
                        restored
                            .pipeline
                            .store
                            .batch(f.checkpoint + 30, &[], None)
                            .await
                            .unwrap(),
                        vec![f.raw(9, 30)]
                    );
                }
                if case.starts_with("second-reuse") {
                    let cached = Resume::retain(restored, &[&f.table], &f.control).unwrap();
                    if case == "second-reuse-lost" {
                        f.bounds(vec![]).await;
                    }
                    let checkpoint = f.fresh().await;
                    restored = f.connect(Some(cached), checkpoint).await;
                    assert_eq!(
                        restored.cached_through == f.checkpoint + 40,
                        case == "second-reuse-covered",
                        "original subscription floor must survive another cache reuse: {case}"
                    );
                }
                f.root_unchanged(checkpoint).await;
                drop(restored);
                results.push(json!({"case":case,"accepted":expected,"root_checkpoint_unchanged":true,"fresh_parent_valid":true}));
                f.close().await;
            }
            println!(
                "SPAN_PREFIX_RESULT {}",
                json!({"completed":true,"cases":results,"range_sql_coverage_required":true,"initial_subscription_floor_required":true,"original_floor_survives_reuse":true,"source_cache_never_advances_sql_root":true})
            );
        }

        #[tokio::test]
        #[ignore = "requires disposable SPAN_PREFIX_TEST_TARGET and bootstrapped independent SPAN_PREFIX_TEST_PD"]
        async fn failed_range_retirement_does_not_leave_an_untracked_source_hole() {
            let mut f = Fixture::new("failed-retirement").await;
            let mut puller = f.connect(None, f.checkpoint).await;
            puller.pipeline.store.begin().await.unwrap();
            for id in 0..600 {
                puller.pipeline.push(1, f.raw(id, 10)).await.unwrap();
            }
            puller.pipeline.resolve(&[1], f.checkpoint + 40);
            puller.pipeline.store.finish().await.unwrap();
            // The first bounded deletion commits, then a later deletion fails. The
            // source cache must remember the entire attempted retirement before await.
            puller.pipeline.store.fail_cleanup_after(1);
            assert!(puller
                .acknowledge_span(&f.whole, f.checkpoint + 25)
                .await
                .is_err());
            let left = puller.pipeline.store.pending_count();
            assert!(
                left > 0 && left < 600,
                "the cleanup failure must leave a real committed hole"
            );
            let cached = Resume::retain(puller, &[&f.table], &f.control)
                .expect("completed prefix should remain classifiable after failed cleanup");
            let checkpoint = f.fresh().await;
            let restored = f.connect(Some(cached), checkpoint).await;
            let cached_through = restored.cached_through;
            f.root_unchanged(checkpoint).await;
            drop(restored);
            f.close().await;
            assert_eq!(
                cached_through, 0,
                "failed retirement must not lend an unproven incomplete source prefix"
            );
            println!(
                "FAILED_RETIREMENT_RESULT {}",
                json!({"completed":true,"real_partial_deletion":true,"uncovered_source_cache_rejected":true,"root_checkpoint_unchanged":true})
            );
        }

        #[tokio::test]
        #[ignore = "requires disposable SPAN_PREFIX_TEST_TARGET and bootstrapped independent SPAN_PREFIX_TEST_PD"]
        async fn newly_extended_sources_do_not_inherit_an_older_cache_frontier() {
            let mut f = Fixture::new("extension-floor").await;
            let puller = f.seed(0).await;
            let cache = Resume::retain(puller, &[&f.table], &f.control).unwrap();
            let checkpoint = f.fresh().await;
            let mut puller = f.connect(Some(cache), checkpoint).await;
            assert_eq!(puller.cached_through, f.checkpoint + 40);
            let mut schema: Value = serde_json::from_str(&f.table.fingerprint).unwrap();
            schema["id"] = json!(f.table.id + 2);
            schema["name"] = json!({"O":"expanded","L":"expanded"});
            let added = Table::from_value(&schema, "test", "expanded").unwrap();
            f.control.recovery.positions.insert(
                added.id,
                crate::ddl_ts::Start {
                    ts: f.checkpoint + 25,
                    ..Default::default()
                },
            );
            assert!(puller
                .extend(&[&f.table, &added], checkpoint, &[], &mut f.control)
                .await
                .unwrap());
            assert!(puller
                .source_ranges
                .iter()
                .any(|(span, _)| span.table_id == added.id));
            let mut row = f.raw(9, 30);
            row.key = added.prefix.clone();
            row.key.extend_from_slice(&(9u64 ^ (1 << 63)).to_be_bytes());
            puller.pipeline.store.begin().await.unwrap();
            puller.pipeline.push(2, row).await.unwrap();
            puller.pipeline.resolve(&[2], f.checkpoint + 40);
            puller.pipeline.store.finish().await.unwrap();
            assert_eq!(puller.pipeline.frontier(), f.checkpoint + 40);
            let missing_tracked = !puller.coverage.covered(&[], checkpoint);
            f.control.recovery = Default::default();
            let cache = Resume::retain(puller, &[&f.table, &added], &f.control).unwrap();
            let checkpoint = f.fresh().await;
            let restored = Puller::connect_cached(
                &mut f.pd,
                &[&f.table, &added],
                checkpoint,
                true,
                &f.feed,
                &mut f.control,
                Some(cache),
            )
            .await
            .unwrap();
            let rejected = restored.cached_through == 0;
            f.root_unchanged(checkpoint).await;
            drop(restored);
            f.close().await;
            assert!(missing_tracked&&rejected,"new source extension must retain its actual subscription floor independently of the older cache frontier");
            println!(
                "EXTENSION_PREFIX_RESULT {}",
                json!({"completed":true,"old_prefix_was_reused":true,"new_subscription_floor_retained":true,"uncovered_extended_prefix_rejected":true,"root_checkpoint_unchanged":true})
            );
        }
    }
}
