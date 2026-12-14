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
            "../../../../../tests/fixtures/add-column-job.json"
        ))
        .unwrap();
        let table = Table::from_value(&value["binlog"]["TableInfo"], "test", "items").unwrap();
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
        let original = case.starts_with("original-floor") || case.starts_with("second-reuse");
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
