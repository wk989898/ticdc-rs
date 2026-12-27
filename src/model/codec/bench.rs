//! CPU-only microbenchmarks. Run with --release --ignored --nocapture --test-threads=1.
use super::*;
use crate::{cdcpb::event::Row, mq_route};
use serde_json::json;
use std::{hint::black_box, time::Instant};

pub(super) fn fixture(width: usize, sparse: bool) -> Result<(Table, Row)> {
    let mut schema = serde_json::from_str::<Value>(include_str!(
        "../../../tests/fixtures/sql-batch-native.json"
    ))?["tables"]["pk"]
        .take();
    let template = schema["cols"][2].clone();
    for i in 3..width {
        let mut column = template.clone();
        column["id"] = json!(i + 1);
        column["offset"] = json!(i);
        column["name"] = json!({"O":format!("c{i}"),"L":format!("c{i}")});
        schema["cols"].as_array_mut().unwrap().push(column);
    }
    schema["max_col_id"] = json!(width);
    let table = Table::from_value(&schema, "bench", "items")?;
    let mut key = table.prefix.clone();
    key.extend_from_slice(&(42u64 ^ (1 << 63)).to_be_bytes());
    let image = |seed: u8| {
        let large = width > 255;
        let (ids, nulls): (Vec<_>, Vec<_>) = (2..=width).partition(|i| !sparse || i % 3 != 0);
        let mut raw = vec![128, u8::from(large)];
        raw.extend_from_slice(&(ids.len() as u16).to_le_bytes());
        raw.extend_from_slice(&(nulls.len() as u16).to_le_bytes());
        for &id in ids.iter().chain(&nulls) {
            raw.extend_from_slice(&(id as u32).to_le_bytes()[..if large { 4 } else { 1 }]);
        }
        for end in 1..=ids.len() {
            raw.extend_from_slice(&(end as u32).to_le_bytes()[..if large { 4 } else { 2 }]);
        }
        raw.extend((0..ids.len()).map(|i| seed.wrapping_add(i as u8)));
        raw
    };
    Ok((
        table,
        Row {
            key,
            value: image(1),
            old_value: image(2),
            op_type: 1,
            commit_ts: 42,
            ..Default::default()
        },
    ))
}

fn measure<T>(name: &str, width: usize, iterations: usize, mut f: impl FnMut() -> T) {
    for _ in 0..32 {
        black_box(f());
    }
    let mut samples = [0u128; 7];
    for elapsed in &mut samples {
        let start = Instant::now();
        for _ in 0..iterations {
            black_box(f());
        }
        *elapsed = start.elapsed().as_nanos() / iterations as u128;
    }
    samples.sort_unstable();
    println!(
        "codec_bench {name} width={width} median_ns={} iterations={iterations}",
        samples[3]
    );
}

#[test]
#[ignore = "CPU microbenchmark, use --release --nocapture --test-threads=1"]
fn codec_throughput() -> Result<()> {
    let router = mq_route::Spec {
        case_sensitive: true,
        rules: vec![mq_route::Rule {
            matcher: vec!["*.*".into()],
            topic: String::new(),
            partition: "columns".into(),
            index: String::new(),
            columns: vec!["u".into()],
        }],
    }
    .compile(false)?;
    for width in [8, 64, 256] {
        let (table, row) = fixture(width, false)?;
        let (_, sparse) = fixture(width, true)?;
        let n = 300_000 / width;
        for (name, raw) in [("wire", &row.value), ("wire_nulls", &sparse.value)] {
            assert_eq!(table.wire_values(&row.key, raw)?.len(), width);
            measure(name, width, n, || {
                table.wire_values(&row.key, black_box(raw)).unwrap()
            });
        }
        measure("sql", width, n, || {
            table
                .decode(black_box(&row.value), table.handle(&row.key).unwrap())
                .unwrap()
        });
        let plans = crate::mq::plans::Plans::default();
        let plan = router.cached_plan(&table, &plans)?;
        let mut buffers = TypedBuffers::default();
        let mut open = crate::open::RowEncoder::new(&table, None, &plans);
        measure("route_open_update", width, n / 8, || {
            let images = buffers.decode(&table, black_box(&row)).unwrap();
            let partition = plan
                .partition(images.routing_values().unwrap(), row.commit_ts)
                .unwrap();
            (partition, open.row(&row, images).unwrap().unwrap())
        });
        let cfg = crate::debezium::Config::default();
        let encoder = crate::debezium::RowEncoder::new(&table, &cfg, None, &plans)?;
        measure("debezium_update", width, n / 64, || {
            encoder
                .row(&row, buffers.decode(&table, black_box(&row)).unwrap())
                .unwrap()
                .unwrap()
        });
    }
    Ok(())
}

/// Include plan lookup and construction in the timed loop to expose the
/// fixed cost of small batches. Each operation is a single UPDATE batch.
#[test]
#[ignore = "CPU microbenchmark, use --release --nocapture --test-threads=1"]
fn codec_single_row_batches() -> Result<()> {
    use crate::mq::plans::{Cache, Plans};
    let router = mq_route::Spec {
        case_sensitive: true,
        rules: vec![mq_route::Rule {
            matcher: vec!["*.*".into()],
            topic: String::new(),
            partition: "columns".into(),
            index: String::new(),
            columns: vec!["u".into()],
        }],
    }
    .compile(false)?;
    for width in [8, 64, 256] {
        let (table, row) = fixture(width, false)?;
        let dbz = crate::debezium::Config::default();
        let canal = crate::canal::Config::default();
        let simple = crate::simple::Config::default();
        for protocol in ["open", "debezium", "canal", "simple"] {
            let cache = Cache::default();
            for mode in ["fresh", "reuse"] {
                measure(
                    &format!("{protocol}_{mode}"),
                    width,
                    8000 / width,
                    || -> () {
                        let fresh;
                        let cached;
                        let plans = if mode == "fresh" {
                            fresh = Plans::default();
                            &fresh
                        } else {
                            cached = cache.get(black_box(&table));
                            &*cached
                        };
                        if matches!(protocol, "open" | "debezium") {
                            let mut buffers = TypedBuffers::default();
                            let images = buffers.decode(&table, black_box(&row)).unwrap();
                            let plan = router.cached_plan(&table, plans).unwrap();
                            black_box(
                                plan.kafka_index(
                                    images.routing_values().unwrap(),
                                    row.commit_ts,
                                    16,
                                )
                                .unwrap(),
                            );
                            if protocol == "open" {
                                let mut encoder = crate::open::RowEncoder::new(&table, None, plans);
                                black_box(encoder.row(&row, images).unwrap().unwrap());
                            } else {
                                let encoder =
                                    crate::debezium::RowEncoder::new(&table, &dbz, None, plans)
                                        .unwrap();
                                black_box(encoder.row(&row, images).unwrap().unwrap());
                            }
                            return;
                        }
                        let mut buffers = WireBuffers::default();
                        let images = buffers.decode(&table, black_box(&row)).unwrap();
                        let plan = router.cached_plan(&table, plans).unwrap();
                        black_box(
                            plan.kafka_index(images.routing_values().unwrap(), row.commit_ts, 16)
                                .unwrap(),
                        );
                        match protocol {
                            "canal" => {
                                let encoder =
                                    crate::canal::RowEncoder::new(&table, &canal, None, plans)
                                        .unwrap();
                                black_box(
                                    encoder.event(&row, images, usize::MAX).unwrap().unwrap(),
                                );
                            }
                            _ => {
                                black_box(
                                    crate::simple::decoded_row(
                                        &table,
                                        &row,
                                        images,
                                        &simple,
                                        usize::MAX,
                                        None,
                                        plans,
                                    )
                                    .unwrap()
                                    .unwrap(),
                                );
                            }
                        }
                    },
                );
            }
        }
    }
    Ok(())
}

/// Include borrowed VARCHARs and escaping, which integer-only inputs miss.
#[test]
#[ignore = "CPU microbenchmark, use --release --nocapture --test-threads=1"]
fn codec_text_updates() -> Result<()> {
    for width in [8, 64, 256] {
        let (table, mut row) = fixture(width, false)?;
        let mut schema: Value = serde_json::from_str(&table.fingerprint)?;
        for col in &mut schema["cols"].as_array_mut().unwrap()[1..] {
            col["type"]["Tp"] = json!(253);
            col["type"]["Charset"] = json!("utf8mb4");
            col["type"]["Collate"] = json!("utf8mb4_bin");
            col["type"]["Flen"] = json!(128);
        }
        let table = Table::from_value(&schema, "bench", "items")?;
        let image = |seed: &str| {
            let text = format!("{seed} <&> \"文字\" {}", "x".repeat(100));
            let mut raw = vec![128, 1];
            raw.extend_from_slice(&((width - 1) as u16).to_le_bytes());
            raw.extend_from_slice(&0u16.to_le_bytes());
            for id in 2..=width {
                raw.extend_from_slice(&(id as u32).to_le_bytes());
            }
            for i in 1..width {
                raw.extend_from_slice(&((i * text.len()) as u32).to_le_bytes());
            }
            for _ in 1..width {
                raw.extend_from_slice(text.as_bytes());
            }
            raw
        };
        row.value = image("new");
        row.old_value = image("old");
        let plans = crate::mq::plans::Plans::default();
        let mut open = crate::open::RowEncoder::new(&table, None, &plans);
        let cfg = crate::debezium::Config::default();
        let dbz = crate::debezium::RowEncoder::new(&table, &cfg, None, &plans)?;
        let mut buffers = TypedBuffers::default();
        measure("open_text_update", width, 28000 / width, || {
            open.row(&row, buffers.decode(&table, black_box(&row)).unwrap())
                .unwrap()
                .unwrap()
        });
        measure("debezium_text_update", width, 28000 / width, || {
            dbz.row(&row, buffers.decode(&table, black_box(&row)).unwrap())
                .unwrap()
                .unwrap()
        });
    }
    Ok(())
}
