//! Physical-table recovery boundaries. The source DDL catalog still advances
//! from the durable global checkpoint; each data span can already be ahead.
use super::*;
use crate::compat::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Start {
    pub ts: u64,
    pub skip_dml: bool,
    pub skip_syncpoint: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct Startup {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub ranges: BTreeMap<String, Start>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub range_blocks: BTreeMap<String, super::merge::Block>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub span_boundaries: Vec<crate::span_sink::Boundary>,
    /// Older writers could commit individual source transactions ahead of the root.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub legacy_commits: bool,
    pub positions: BTreeMap<i64, Start>,
    #[serde(default)]
    pub historical_intents: BTreeSet<u64>,
    #[serde(default)]
    pub pending_syncpoint: Option<crate::syncpoint::Pending>,
}

impl Start {
    pub fn skips_dml(&self, ts: u64) -> bool {
        self.skip_dml && self.ts.checked_add(1) == Some(ts)
    }
}

impl Startup {
    pub async fn load(
        config: &crate::worker::Config,
        spec: &crate::filter::Spec,
        feed: &str,
        pd: &mut crate::source::Pd,
        tables: &[Table],
        checkpoint: u64,
        control: &mut Control,
    ) -> Result<Self> {
        if config.mq.is_some() {
            return Ok(Self::default());
        }
        let mut legacy_commits = false;
        let span_boundaries = if !config.native_sql() && config.authority.is_some() {
            let pool = control.control_pool().await?;
            let mut session = crate::sql_control::Session::open(
                pool,
                control.authority.as_ref(),
                feed,
                format!("{feed}/span-startup"),
            )
            .await?;
            legacy_commits = sqlx::query_scalar::<_, i64>(
                "SELECT EXISTS(SELECT 1 FROM tidb_cdc.dml_commits WHERE feed=? AND ts>? AND done=1)",
            ).bind(feed).bind(checkpoint).fetch_one(&mut *session).await? != 0;
            let result = crate::span_sink::boundaries(&mut session, feed, checkpoint).await?;
            session.finish().await?;
            result
        } else {
            Vec::new()
        };
        let Some(identity) = Identity::managed_scoped(
            config.authority.as_ref(),
            feed,
            &config.downstream,
            config.keyspace.as_ref(),
        )?
        else {
            return Ok(Self {
                span_boundaries,
                legacy_commits,
                ..Self::default()
            });
        };
        let mut ids = tables
            .iter()
            .flat_map(|t| t.physical.iter().copied())
            .chain([0])
            .collect::<BTreeSet<_>>();
        let pool = control.control_pool().await?;
        let mut session = crate::sql_control::Session::open(
            pool.clone(),
            control.authority.as_ref(),
            feed,
            format!("{feed}/native-startup"),
        )
        .await?;
        let initial_ids = ids.iter().copied().collect::<Vec<_>>();
        let mut initial = table_recovery(
            &mut session,
            Some(&identity),
            &initial_ids,
            &vec![checkpoint as i64; initial_ids.len()],
            false,
        )
        .await?;
        let pending_syncpoint = if config.native_sql() {
            crate::syncpoint::native_pending(config, feed)
                .await?
                .filter(|p| p.ts >= checkpoint)
        } else {
            crate::syncpoint::pending(&mut session, feed).await?
        };
        if let Some(pending) = pending_syncpoint {
            for entry in &mut initial {
                *entry = pending.merge(*entry);
            }
        }
        session.finish().await?;
        let trigger = initial[initial_ids.iter().position(|id| *id == 0).unwrap()];
        let mut retired = BTreeSet::new();
        if trigger.ts > checkpoint as i64 {
            let owner = format!("{feed}/native-startup-snapshot");
            let snapshot =
                crate::catalog::snapshot(config, spec, pd, &owner, trigger.ts as u64).await;
            let released = pd.release(&owner).await;
            let snapshot = snapshot?;
            released?;
            let future = snapshot
                .tables
                .iter()
                .map(|t| Table::from_value(t, "", ""))
                .collect::<Result<Vec<_>>>()?;
            let future_ids = future
                .iter()
                .flat_map(|t| t.physical.iter().copied())
                .collect::<BTreeSet<_>>();
            retired.extend(
                ids.iter()
                    .filter(|id| **id > 0 && !future_ids.contains(id))
                    .copied(),
            );
            ids.extend(future_ids);
        }
        let ids = ids.into_iter().collect::<Vec<_>>();
        let recovery = if ids == initial_ids {
            initial
        } else {
            let mut session = crate::sql_control::Session::open(
                pool,
                control.authority.as_ref(),
                feed,
                format!("{feed}/native-startup/positions"),
            )
            .await?;
            let mut recovery = table_recovery(
                &mut session,
                Some(&identity),
                &ids,
                &vec![checkpoint as i64; ids.len()],
                false,
            )
            .await?;
            if let Some(pending) = pending_syncpoint {
                for entry in &mut recovery {
                    *entry = pending.merge(*entry);
                }
            }
            session.finish().await?;
            let observed = recovery[ids.iter().position(|id| *id == 0).unwrap()];
            ensure!(
                observed == trigger,
                "native table-trigger recovery changed during source snapshot lookup"
            );
            recovery
        };
        let mut result = Self {
            span_boundaries,
            legacy_commits,
            pending_syncpoint,
            ..Self::default()
        };
        for (id, mut entry) in ids.into_iter().zip(recovery) {
            if retired.contains(&id) && entry.ts < trigger.ts {
                entry = trigger;
            }
            ensure!(entry.ts >= 0, "negative native recovery timestamp");
            if entry.ts as u64 > checkpoint || entry.skip_dml || entry.skip_syncpoint {
                result.positions.insert(
                    id,
                    Start {
                        ts: entry.ts as u64,
                        skip_dml: entry.skip_dml,
                        skip_syncpoint: entry.skip_syncpoint,
                    },
                );
            }
        }
        result
            .load_ranges(config, feed, checkpoint, tables, &identity, control)
            .await?;
        if !result.positions.is_empty() {
            log::info!(
                "native table startup feed={feed} checkpoint={checkpoint} boundaries={:?}",
                result.positions
            );
        }
        Ok(result)
    }

    async fn load_ranges(
        &mut self,
        config: &crate::worker::Config,
        feed: &str,
        checkpoint: u64,
        tables: &[Table],
        identity: &Identity,
        control: &mut Control,
    ) -> Result<()> {
        let Some(authority) = config.authority.as_ref() else {
            return Ok(());
        };
        let (plan, _) = crate::source::layout::Plan::load(authority, feed).await?;
        if plan.merges.is_empty() {
            return Ok(());
        }
        let native = if config.native_sql() {
            Some(
                crate::catalog::native::read(config, feed)
                    .await?
                    .context("missing native catalog")?,
            )
        } else {
            None
        };
        let pool = control.control_pool().await?;
        let mut session = crate::sql_control::Session::open(
            pool,
            Some(authority),
            feed,
            format!("{feed}/merge-startup"),
        )
        .await?;
        for table in tables.iter().filter(|t| t.present()) {
            let Some(layout) = plan
                .tables
                .get(&table.id)
                .filter(|l| l.physical == table.physical)
            else {
                continue;
            };
            for replica in &layout.spans {
                let id = crate::span_sink::identity(table.id, &replica.id, &replica.span);
                let Some(parents) = plan.merges.get(&id) else {
                    continue;
                };
                ensure!(
                    parents.len() >= 2
                        && parents
                            .iter()
                            .all(|p| p.span.table_id == replica.span.table_id)
                        && parents[0].span.start == replica.span.start
                        && parents.windows(2).all(|p| p[0].span.end == p[1].span.start)
                        && parents.last().unwrap().span.end == replica.span.end,
                    "merged startup parents do not cover the assigned range"
                );
                let mut cursors = Vec::new();
                let mut states = Vec::new();
                for parent in parents {
                    let (cursor, pending) = if let Some(state) = &native {
                        // The native catalog intent is committed after all
                        // ranges drain. There are no per-span SQL cursors.
                        (None, state.pending_for(parent.span.table_id))
                    } else {
                        let parent_id =
                            crate::span_sink::identity(table.id, &parent.id, &parent.span);
                        let cursor: Option<u64> = sqlx::query_scalar(
                            "SELECT ts FROM tidb_cdc.span_checkpoints WHERE feed=? AND span=?",
                        )
                        .bind(feed)
                        .bind(&parent_id)
                        .fetch_optional(&mut *session)
                        .await?;
                        let pending: Option<u64> = sqlx::query_scalar(
                            "SELECT b.ts FROM tidb_cdc.span_blocks b JOIN tidb_cdc.pending_ddl d ON b.feed=d.feed AND b.ts=d.ts WHERE b.feed=? AND b.span=?",
                        ).bind(feed).bind(&parent_id).fetch_optional(&mut *session).await?;
                        (cursor, pending)
                    };
                    cursors.push(cursor.unwrap_or(checkpoint).max(checkpoint));
                    states.push(
                        pending
                            .map(|ts| super::merge::Block {
                                ts,
                                syncpoint: false,
                            })
                            .or_else(|| {
                                // The feed marker is saved only after every
                                // child acknowledges this prefix. Empty ranges
                                // can lack a SQL cursor, but share that proof.
                                self.pending_syncpoint.map(|p| super::merge::Block {
                                    ts: p.ts,
                                    syncpoint: true,
                                })
                            }),
                    );
                }
                let candidate =
                    super::merge::Candidate::new(*cursors.iter().min().unwrap(), &states);
                if let Some(pending) = candidate.pending {
                    self.range_blocks.insert(id.clone(), pending);
                    log::info!("merge dispatcher uses pending block event to calculate start ts feed={feed} mergedDispatcher={id} pendingCommitTs={} pendingIsSyncPoint={} startTs={} skipSyncpointAtStartTs={} skipDMLAsStartTs={}", pending.ts, pending.syncpoint, candidate.start.ts, candidate.start.skip_syncpoint, candidate.start.skip_dml);
                }
                let recovery = table_recovery(
                    &mut session,
                    Some(identity),
                    &[replica.span.table_id],
                    &[candidate.start.ts as i64],
                    false,
                )
                .await?[0];
                ensure!(recovery.ts >= 0, "negative merged range recovery timestamp");
                self.ranges.insert(id, candidate.recover(recovery));
            }
        }
        session.finish().await?;
        Ok(())
    }

    pub fn range_start(
        &self,
        table: i64,
        replica: &str,
        span: &crate::source::Span,
        checkpoint: u64,
    ) -> Start {
        let table_start = self
            .positions
            .get(&span.table_id)
            .copied()
            .unwrap_or(Start {
                ts: checkpoint,
                ..Default::default()
            });
        let range_start = self
            .ranges
            .get(&crate::span_sink::identity(table, replica, span))
            .copied()
            .unwrap_or_else(|| {
                let ts = crate::span_sink::delivered_floor(&self.span_boundaries, span, checkpoint);
                if ts > checkpoint {
                    // A SQL data prefix is inclusive through ts. The native
                    // skip flag instead suppresses DML at ts+1 for DDL T-1.
                    Start {
                        ts,
                        ..Default::default()
                    }
                } else {
                    Start::default()
                }
            });
        let start = if range_start.ts > table_start.ts {
            range_start
        } else if range_start.ts == table_start.ts {
            Start {
                skip_dml: range_start.skip_dml || table_start.skip_dml,
                skip_syncpoint: range_start.skip_syncpoint || table_start.skip_syncpoint,
                ..table_start
            }
        } else {
            table_start
        };
        if start.ts < checkpoint {
            Start {
                ts: checkpoint,
                ..Default::default()
            }
        } else {
            start
        }
    }

    pub fn for_range(
        &self,
        table: i64,
        replica: &str,
        span: &crate::source::Span,
        checkpoint: u64,
    ) -> Self {
        let mut result = self.clone();
        result.positions.insert(
            span.table_id,
            self.range_start(table, replica, span, checkpoint),
        );
        result.ranges.clear();
        result
    }

    /// Catalog calls DDL participants only after committing its intent together
    /// with DML through T. Carry that inclusive data proof into the actual
    /// assigned recovery state, even if the range was already on this capture.
    pub fn for_ddl_participant(
        &self,
        table: i64,
        replica: &str,
        span: &crate::source::Span,
        ts: u64,
    ) -> Result<Self> {
        ensure!(ts > 1, "invalid DDL participant timestamp");
        let mut result = self.for_range(table, replica, span, ts - 1);
        let start = result.positions.get_mut(&span.table_id).unwrap();
        // ddl_ts_v1 can already report the SQL write at T while a merged
        // participant still owes its PASS. Reopen just that barrier. Both
        // positions exclude DML through T. Preserve any later recovery.
        if start.ts == ts
            && !start.skip_dml
            && !start.skip_syncpoint
            && self
                .range_blocks
                .get(&crate::span_sink::identity(table, replica, span))
                .is_some_and(|block| !block.syncpoint && block.ts == ts)
        {
            start.ts -= 1;
        }
        if start.ts == ts - 1 {
            start.skip_dml = true;
        }
        Ok(result)
    }

    pub fn accepts(&self, row: &crate::cdcpb::event::Row) -> bool {
        if self.span_boundaries.iter().any(|b| !b.accepts(row)) {
            return false;
        }
        if row.key.len() < 11 || row.key[0] != b't' || &row.key[9..11] != b"_r" {
            return true; // Existing row/key validation reports malformed input.
        }
        let id = (u64::from_be_bytes(row.key[1..9].try_into().unwrap()) ^ (1 << 63)) as i64;
        self.positions
            .get(&id)
            .is_none_or(|start| row.commit_ts > start.ts && !start.skips_dml(row.commit_ts))
    }

    pub fn position(&self, id: i64, checkpoint: u64) -> u64 {
        self.positions
            .get(&id)
            .map_or(checkpoint, |p| p.ts.max(checkpoint))
    }

    pub fn deferred(&self, table: &Table, through: u64) -> bool {
        let ids = if table.present() {
            table.physical.as_slice()
        } else {
            &[0]
        };
        ids.iter().any(|id| {
            self.positions
                .get(id)
                .is_some_and(|p| p.ts > through || p.ts == through && p.skip_dml)
        })
    }

    pub fn covered(&self, plan: &Plan, ts: u64) -> bool {
        if plan.ids.contains(&0) && self.positions.get(&0).is_some_and(|p| p.ts >= ts) {
            return true;
        }
        let retained = plan
            .ids
            .iter()
            .filter(|id| **id > 0 && !plan.dropped.contains(id))
            .collect::<Vec<_>>();
        !retained.is_empty()
            && retained
                .iter()
                .all(|id| self.positions.get(id).is_some_and(|p| p.ts >= ts))
    }

    pub fn replaying(&self, plan: &Plan, ts: u64) -> bool {
        plan.ids.iter().any(|id| {
            self.positions
                .get(id)
                .is_some_and(|p| p.skip_dml && p.ts.checked_add(1) == Some(ts))
        })
    }

    pub fn historical(&self, plan: &Plan, ts: u64, replay: bool) -> bool {
        self.covered(plan, ts)
            && (!replay
                || self.historical_intents.contains(&ts)
                || plan
                    .ids
                    .iter()
                    .any(|id| self.positions.get(id).is_some_and(|p| p.ts > ts)))
    }

    pub fn subset(&self, tables: &[&Table]) -> Self {
        Self {
            ranges: self.ranges.clone(),
            legacy_commits: self.legacy_commits,
            range_blocks: self.range_blocks.clone(),
            span_boundaries: crate::span_sink::retained_for(&self.span_boundaries, tables),
            positions: self
                .positions
                .iter()
                .filter(|(id, _)| tables.iter().any(|t| t.physical.contains(id)))
                .map(|(id, p)| (*id, *p))
                .collect(),
            historical_intents: BTreeSet::new(),
            pending_syncpoint: None,
        }
    }

    pub fn prune(&mut self, checkpoint: u64) {
        self.range_blocks.retain(|_, p| p.ts > checkpoint);
        self.ranges.retain(|_, p| {
            p.ts > checkpoint || p.ts == checkpoint && (p.skip_dml || p.skip_syncpoint)
        });
        self.span_boundaries.retain(|b| b.ts > checkpoint);
        if self.pending_syncpoint.is_some_and(|p| p.ts <= checkpoint) {
            self.pending_syncpoint = None;
        }
        self.historical_intents.retain(|ts| *ts > checkpoint);
        self.positions.retain(|_, p| {
            p.ts > checkpoint || p.ts == checkpoint && (p.skip_dml || p.skip_syncpoint)
        });
    }
}

#[cfg(test)]
mod range_cursor_tests {
    use super::*;

    #[test]
    fn ddl_participant_filters_committed_tso_even_when_placement_did_not_change() {
        let mut prefix = vec![b't'];
        prefix.extend_from_slice(&(7_u64 ^ (1 << 63)).to_be_bytes());
        prefix.extend_from_slice(b"_r");
        let span = crate::source::Span {
            table_id: 7,
            start: vec![1],
            end: vec![2],
        };
        let recovery = Startup::default();
        let row = |commit_ts| crate::cdcpb::event::Row {
            key: prefix.clone(),
            commit_ts,
            ..Default::default()
        };
        // Raising a plain data floor to T-1 is insufficient: the root intent
        // has also already committed DML at T, which must not replay.
        assert!(recovery.for_range(7, "same", &span, 19).accepts(&row(20)));
        let participant = recovery.for_ddl_participant(7, "same", &span, 20).unwrap();
        let restored: Startup =
            serde_json::from_slice(&serde_json::to_vec(&participant).unwrap()).unwrap();
        assert_eq!(restored.position(7, 0), 19);
        assert!(!restored.accepts(&row(19)));
        assert!(!restored.accepts(&row(20)));
        assert!(restored.accepts(&row(21)));
        assert!(recovery.for_ddl_participant(7, "same", &span, 0).is_err());
        assert!(recovery.for_ddl_participant(7, "same", &span, 1).is_err());
    }

    #[test]
    fn merged_participant_reopens_only_its_unacknowledged_ddl() {
        let span = crate::source::Span {
            table_id: 7,
            start: vec![1],
            end: vec![3],
        };
        let mut recovery = Startup::default();
        let written = Start {
            ts: 20,
            ..Default::default()
        };
        recovery.positions.insert(7, written);
        let id = crate::span_sink::identity(7, "merged", &span);
        recovery.ranges.insert(id.clone(), written);
        recovery.range_blocks.insert(
            id.clone(),
            super::super::merge::Block {
                ts: 20,
                syncpoint: false,
            },
        );
        let participant = |state: &Startup, replica: &str| {
            state
                .for_ddl_participant(7, replica, &span, 20)
                .unwrap()
                .positions[&7]
        };
        assert_eq!(
            participant(&recovery, "merged"),
            Start {
                ts: 19,
                skip_dml: true,
                skip_syncpoint: false
            }
        );
        assert_eq!(recovery.range_start(7, "merged", &span, 19), written);
        assert_eq!(participant(&recovery, "sibling"), written);
        recovery.range_blocks.get_mut(&id).unwrap().syncpoint = true;
        assert_eq!(participant(&recovery, "merged"), written);
        recovery.range_blocks.get_mut(&id).unwrap().syncpoint = false;
        recovery.positions.get_mut(&7).unwrap().ts = 21;
        assert_eq!(participant(&recovery, "merged").ts, 21);
    }

    #[test]
    fn ddl_participant_retains_later_progress_and_equal_boundary_flags() {
        let span = crate::source::Span {
            table_id: 7,
            start: vec![1],
            end: vec![2],
        };
        let mut recovery = Startup::default();
        recovery.positions.insert(
            7,
            Start {
                ts: 30,
                skip_syncpoint: true,
                skip_dml: false,
            },
        );
        recovery.positions.insert(
            8,
            Start {
                ts: 40,
                ..Default::default()
            },
        );
        let later = recovery.for_ddl_participant(7, "same", &span, 20).unwrap();
        assert_eq!(later.positions, recovery.positions);
        recovery.positions.get_mut(&7).unwrap().ts = 19;
        let equal = recovery.for_ddl_participant(7, "same", &span, 20).unwrap();
        assert_eq!(
            equal.positions[&7],
            Start {
                ts: 19,
                skip_dml: true,
                skip_syncpoint: true
            }
        );
        assert_eq!(equal.positions[&8], recovery.positions[&8]);
    }

    #[test]
    fn ordinary_sql_prefix_keeps_the_next_logical_tso_and_native_ddl_flags_remain_distinct() {
        let mut prefix = vec![b't'];
        prefix.extend_from_slice(&(7_u64 ^ (1 << 63)).to_be_bytes());
        prefix.extend_from_slice(b"_r");
        let span = crate::source::Span {
            table_id: 7,
            start: crate::codec::comparable(&prefix),
            end: crate::codec::comparable(&[&prefix[..10], b"s"].concat()),
        };
        let mut recovery = Startup {
            span_boundaries: vec![crate::span_sink::Boundary {
                span: span.clone(),
                ts: 100,
            }],
            ..Default::default()
        };
        let restored = recovery.range_start(7, "ordinary", &span, 10);
        assert_eq!(restored.ts, 100);
        assert!(!restored.skips_dml(101));
        let bounded = recovery.for_range(7, "ordinary", &span, 10);
        let mut key = prefix;
        key.extend_from_slice(&(1_u64 << 63).to_be_bytes());
        let row = |commit_ts| crate::cdcpb::event::Row {
            key: key.clone(),
            commit_ts,
            ..Default::default()
        };
        assert!(!bounded.accepts(&row(100)));
        assert!(bounded.accepts(&row(101)));
        // A pending DDL at 100 still chooses 99 and filters DML at 100,
        // independently of a durable data prefix covering that same range.
        recovery.ranges.insert(
            crate::span_sink::identity(7, "merged", &span),
            Start {
                ts: 99,
                skip_dml: true,
                ..Default::default()
            },
        );
        let merged = recovery.range_start(7, "merged", &span, 10);
        assert_eq!(merged.ts, 99);
        assert!(merged.skips_dml(100));
        assert!(!merged.skips_dml(101));
    }
}
