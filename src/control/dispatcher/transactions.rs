//! Independent ranges can execute uncommitted DML concurrently. Only an
//! acknowledged predecessor releases the next request's terminal frame.
use super::*;
use tokio::sync::oneshot;

// Bound the number of simultaneous HTTP streams and private receiver sorters.
// Keep the role stride fixed when the configured dispatcher count changes.
pub(super) const MAX_WRITERS: u32 = crate::sql_transport::MAX_TRANSACTION_DISPATCHERS;

// The first byte is an invalid protobuf field tag. An older receiver fails
// closed rather than treating the prepare marker as authorization to commit.
const PREPARE: &[u8] = b"\0txn-prepare-v1";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Prepare {
    pub lanes: usize,
    pub tables: BTreeSet<i64>,
}

impl Prepare {
    fn frame(&self) -> Result<Bytes> {
        let mut data = PREPARE.to_vec();
        serde_json::to_writer(&mut data, self)?;
        encode(&data)
    }

    pub(super) fn parse(data: &[u8]) -> Result<Option<Self>> {
        let Some(payload) = data.strip_prefix(PREPARE) else {
            return Ok(None);
        };
        ensure!(payload.len() <= 256, "oversized transaction prepare marker");
        let plan: Self = serde_json::from_slice(payload)?;
        ensure!(
            (2..=4).contains(&plan.lanes) && (1..=8).contains(&plan.tables.len()),
            "invalid transaction prepare marker"
        );
        Ok(Some(plan))
    }
}

pub(super) struct Handoff {
    pub marker: Option<Bytes>,
    pub wait: Option<oneshot::Receiver<()>>,
}

pub(super) fn target(mut captures: Vec<(String, String)>, writer: u32) -> Result<Target> {
    ensure!(
        !captures.is_empty(),
        "no schedulable transaction dispatcher"
    );
    captures.sort_unstable();
    let (capture, address) = captures.swap_remove(writer as usize % captures.len());
    Ok(Target { capture, address })
}

fn ranges(stamps: &[u64], workers: u32, next: &mut u32) -> Vec<(u32, u64)> {
    // Split only between commits. Rotate even single-transaction windows.
    // A one-commit range cannot overlap any DML. Keep short bursts together
    // and fan out larger windows while leaving at least two commits per range.
    let count = if stamps.len() <= MAX_WRITERS as usize {
        usize::from(!stamps.is_empty())
    } else {
        (stamps.len() / 2).min(workers as usize)
    };
    (1..=count)
        .map(|i| {
            let writer = *next % workers;
            *next = (writer + 1) % workers;
            (writer, stamps[i * stamps.len() / count - 1])
        })
        .collect()
}

pub(super) async fn flush(
    config: &Config,
    feed: &str,
    catalog: &Catalog,
    jobs: &Table,
    ts: u64,
    pipeline: &mut crate::pipeline::Pipeline,
    control: &mut Control,
) -> Result<bool> {
    if ts == pipeline.checkpoint {
        return Ok(false);
    }
    let transport = crate::sql_transport::Spec::parse(&config.downstream)?;
    // The MySQL pool has one additional slot reserved for statement preparation.
    let budget = transport.dml_connections(false) - 1;
    let workers = budget
        .min(u64::from(transport.transaction_dispatchers))
        .min(config.sorter.memory_quota_bytes >> 20)
        .min(config.sorter.disk_budget() >> 20)
        .max(1) as u32;
    let check_overlap = workers > 1
        && budget >= 4
        && transport.multi
        && config.allow_missing_targets
        && config.syncpoint.is_none()
        && !config.bdr_mode
        && !config.checkpoint_override
        && control.recovery.positions.is_empty();
    let (stamps, independent) =
        pipeline
            .store
            .transaction_window(pipeline.checkpoint, ts, &jobs.prefix, check_overlap)?;
    if stamps.is_empty() {
        return Ok(false);
    }
    ensure!(stamps.last() == Some(&ts), "incomplete transaction window");
    // Check the actual split before authorizing overlap. Repeated keys
    // inside a range are already serialized by its SQL dependency graph.
    let candidates = if independent.is_some() && stamps.len() > MAX_WRITERS as usize {
        workers.min((budget / 2) as u32)
    } else {
        workers
    };
    let mut next = control.next_txn_writer;
    let proposed = ranges(&stamps, candidates, &mut next);
    let overlap =
        independent.and_then(|keys| keys.disjoint_tables(proposed.iter().map(|&(_, end)| end)));
    let ranges = if overlap.is_none() && candidates != workers {
        ranges(&stamps, workers, &mut control.next_txn_writer)
    } else {
        control.next_txn_writer = next;
        proposed
    };
    let marker = match overlap {
        Some(tables) if ranges.len() > 1 => Some(
            Prepare {
                lanes: (budget as usize / ranges.len()).min(4),
                tables,
            }
            .frame()?,
        ),
        _ => None,
    };
    let mut config = config.clone();
    // Empty receiver sorters keep their block caches between requests. Budget
    // memory across all slots even when short windows rotate one at a time.
    config.sorter.memory_quota_bytes /= u64::from(workers);
    // A single oversized transaction must still be able to spill on its own.
    config.sorter.disk_quota_bytes /= ranges.len() as u64;
    let config = &config;
    if control.ordered_client.is_none() {
        control.ordered_client = Some(http_client(&config.tls)?);
    }
    let client = control.ordered_client.as_ref().unwrap();
    let mut requests = Vec::new();
    let mut checkpoint = pipeline.checkpoint;
    let mut predecessor = None;
    let catalog = SharedCatalog::from(catalog.clone());
    for (writer, end) in ranges {
        let catalog = catalog.clone();
        let mut input = pipeline.reader(config.sorter.memory_quota_bytes).await?;
        input.checkpoint = checkpoint;
        checkpoint = end;
        let mut child = control.fork(config, config.sorter.memory_quota_bytes);
        let (ack, wait) = oneshot::channel();
        let handoff = Handoff {
            wait: predecessor.replace(wait),
            marker: marker.clone(),
        };
        requests.push(async move {
            dispatch(
                config,
                feed,
                catalog,
                jobs,
                end,
                Some(&mut input),
                0,
                Operation::Transactions { writer },
                None,
                &mut child,
                Some(client),
                Some(handoff),
            )
            .await?;
            // The predecessor's ACK is required even for speculative ranges.
            // Only a contiguous prefix may reach the Coordinator.
            if config.sql_progress.is_some() {
                child.publish_checkpoint(end);
            }
            // Dropping the sender on any error leaves the successor uncommitted.
            let _ = ack.send(());
            Ok::<_, anyhow::Error>(())
        });
    }
    futures_util::future::try_join_all(requests).await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_on_commit_boundaries_and_rotate_short_windows() {
        let mut next = 0;
        assert_eq!(
            ranges(&[11, 13, 20, 42, 53, 54], 3, &mut next),
            [(0, 13), (1, 42), (2, 54)]
        );
        assert_eq!(ranges(&[55], 3, &mut next), [(0, 55)]);
        assert_eq!(ranges(&[57, 60], 3, &mut next), [(1, 60)]);
        assert_eq!(ranges(&[63, 64], 1, &mut next), [(0, 64)]);
        assert!(ranges(&[], 3, &mut next).is_empty());
    }

    #[test]
    fn transaction_dispatcher_count_is_preserved_only_for_the_scheduler() -> Result<()> {
        use crate::sql_transport::Spec;
        let raw = "mysql://root@127.0.0.1:3306?worker-count=16";
        assert_eq!(Spec::parse(raw)?.transaction_dispatchers, 4);
        for value in ["0", "5", "bad", "-1"] {
            assert!(Spec::parse(&format!("{raw}&transaction-dispatcher-count={value}")).is_err());
        }
        let uri = format!("{raw}&transaction-dispatcher-count=1");
        if !crate::sorter::SORTER_TXN {
            assert!(Spec::parse(&uri).is_err());
            return Ok(());
        }
        let projected = crate::sql_batch::project(&uri, &serde_json::Value::Null)?;
        let spec = Spec::parse(&projected)?;
        assert_eq!(spec.transaction_dispatchers, 1);
        assert_eq!(spec.dml_connections(false), 17);
        assert!(!crate::sql_sink::driver_uri(&projected)?.contains("transaction-dispatcher-count"));
        let stamps = (1..=256).collect::<Vec<_>>();
        let mut next = 3;
        assert_eq!(
            ranges(&stamps, spec.transaction_dispatchers, &mut next),
            [(0, 256)]
        );
        assert_eq!(next, 0);
        Ok(())
    }

    #[test]
    fn writer_placement_is_stable_across_capture_list_order() -> Result<()> {
        let mut captures = vec![("b".into(), "two".into()), ("a".into(), "one".into())];
        assert_eq!(target(captures.clone(), 0)?.capture, "a");
        captures.reverse();
        assert_eq!(target(captures.clone(), 1)?.capture, "b");
        assert_eq!(target(captures, 2)?.capture, "a");
        assert!(target(vec![], 0).is_err());
        let role = |writer| lane_key("f", &Operation::Transactions { writer });
        assert_ne!(role(0), role(1));
        assert_ne!(role(0), lane_key("f", &Operation::Rows));
        Ok(())
    }

    #[tokio::test]
    async fn prepare_marker_cannot_replace_the_terminal_frame() -> Result<()> {
        let plan = Prepare {
            lanes: 4,
            tables: BTreeSet::from([123, 456]),
        };
        let marker = plan.frame()?;
        let parsed = Prepare::parse(&marker[4..])?.unwrap();
        assert_eq!(parsed.lanes, 4);
        assert_eq!(parsed.tables, plan.tables);
        assert!(Prepare::parse(b"\x08\x01")?.is_none());
        assert!(Prepare::parse(PREPARE).is_err());
        assert!(Prepare::parse(&[PREPARE, &[0; 257]].concat()).is_err());
        for (lanes, n) in [(1, 1), (5, 1), (2, 0), (2, 9)] {
            let bad = Prepare {
                lanes,
                tables: (0..n).collect(),
            }
            .frame()?;
            assert!(Prepare::parse(&bad[4..]).is_err());
        }

        let terminal = encode(&[])?;
        for (suffix, valid) in [
            (vec![], false),
            (vec![marker.clone()], false),
            (vec![terminal.clone(), marker.clone()], false),
            (vec![terminal], true),
        ] {
            let chunks = std::iter::once(marker.clone())
                .chain(suffix)
                .map(Ok::<_, String>);
            let mut frames = Frames::new(futures_util::stream::iter(chunks));
            assert!(Prepare::parse(&frames.next(MAX_FRAME).await?)?.is_some());
            assert_eq!(
                frames.next(0).await.is_ok() && frames.finish().await.is_ok(),
                valid
            );
        }
        Ok(())
    }
}
