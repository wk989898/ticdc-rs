//! Split one local span delivery into disjoint InnoDB transactions. The
//! dispatcher's acknowledgement still covers the entire original interval.
use super::*;
use crate::{source::Span, sql_compaction::PlannedRows};

pub(super) struct Inserts {
    pub(super) role: String,
    pub(super) chunks: Vec<Mutex<Option<PlannedRows>>>,
}

impl Rows<'_> {
    pub(crate) async fn try_span_inserts(
        &mut self,
        down: &mut MySqlConnection,
        control: &mut Control,
        pd: &mut Pd,
        config: &Config,
        tables: Arc<Vec<Arc<Table>>>,
        span: &Span,
    ) -> Result<bool> {
        let Some(cache) = control.sql_writer.local_inserts.as_ref() else {
            return Ok(false);
        };
        // Only one whole-table lane can borrow the spare workers. A split
        // table or a second dispatcher might otherwise also hold pool slots.
        let [table] = self.tables else {
            return Ok(false);
        };
        if cache.len() < 32_768
            || !control.native_sql()
            || !self.post_flush_progress()
            || control.checkpoint_override
            || control.bdr_mode
            // for_range always installs this span's baseline. The cache
            // accepted every row, but an outstanding DDL needs full recovery.
            || control.recovery.positions.iter().any(|(&id, start)| {
                id != table.id || start.ts > self.checkpoint || start.skip_dml || start.skip_syncpoint
            })
            || !control.recovery.range_blocks.is_empty()
            || control.recovery.pending_syncpoint.is_some()
            || !down.server_version_text().starts_with("8.")
            || !control.sql_transport.needs_range_size()
            || cfg!(feature = "failpoints")
            || !eligible(table, control)?
            || table.spans().iter().all(|(lo, hi)| *lo != span.start || *hi != span.end)
            || sql_batch::commit_limits(&crate::compat::uri::Uri::parse(&config.downstream)?)?
                != Default::default()
        {
            return Ok(false);
        }
        let pool = control.sql_transport.pool().context("missing span pool")?;
        let memory = control.sorter.memory_quota_bytes;
        let width = (pool.capacity().saturating_sub(1) as usize)
            .min(4)
            .min((memory >> 28) as usize);
        if width < 2 {
            return Ok(false);
        }
        let Some(cuts) = cache.insert_cuts(width, table.id) else {
            return Ok(false);
        };
        if sql_batch::tidb(down, control).await {
            return Ok(false);
        }
        let Some(window) = self
            .preflight(down, &BTreeSet::from([0]), control, Some(table))
            .await?
        else {
            return Ok(false);
        };
        let mut plan = Schedule::new(0, memory, 1);
        let mut cache = control.sql_writer.local_inserts.take().unwrap();
        let mut chunks = Vec::with_capacity(cuts.len());
        for (count, ts) in cuts {
            plan.steps.push(Step {
                ts,
                depends: 0,
                tables: BTreeSet::from([0]),
                rows: count,
                page: None,
                committed: Completion::default(),
            });
            chunks.push(Mutex::new(Some(cache.take_prefix(count))));
        }
        let width = width.min(chunks.len());
        let role = control
            .sql_writer
            .role
            .clone()
            .context("missing span role")?;
        log::debug!(
            "parallel span inserts feed={} workers={width} batches={}",
            self.feed,
            chunks.len()
        );
        let (_owner, owner) = watch::channel(());
        let range = Arc::new(Range {
            inserts: Some(Inserts { role, chunks }),
            plan: Arc::new(plan),
            window,
            tables,
            physical: HashMap::new(),
            jobs: self.jobs.clone(),
            feed: self.feed.to_owned(),
            checkpoint: self.checkpoint,
            width,
            owner,
        });
        self.execute_range(down, control, pd, config, range).await
    }
}
