# Tests

- Rust unit tests live alongside the modules they exercise under [src](../src/).
  Unit tests and focused scenarios share test data under [tests/fixtures](fixtures/).
- [Integration tests](integration_tests/README.md) run the replication pipeline with private local Classic or Next Generation clusters.
- [Focused scenarios](scenarios/) exercise specific behaviors and keep scenario-only data under
  [scenarios/fixtures](scenarios/fixtures/). Scenarios that expect an existing cluster use PD on port 2379,
  source TiDB on 4000 and 10080, and downstream TiDB on 4001 by default. Scenarios that support
  `PORT_OFFSET` can shift those ports together.

Run unit tests with `make test`. Rust skips tests marked `#[ignore]` by default.
Most need isolated services, external tools or recorded inputs. Some write to SQL
or etcd, or change the GC safe point. The [scenario scripts](scenarios/) select
individual tests and supply their environment. Benchmarks and subprocess helpers
also use this marker.

List the skipped tests for the default build with `cargo test --locked -- --ignored --list`.
Check each test's `#[ignore]` annotation for its prerequisites before running it.

## Focused checks

```sh
cargo test --locked --features failpoints,pprof -- --test-threads=1 failpoint pprof
make verify-integration
python3 -B tests/scenarios/run.py --list
python3 -B tests/scenarios/run.py integration-resource-test.py
```

## Row codec microbenchmarks

Run the ignored benchmark on an otherwise idle host. Use the same Rust toolchain, build profile,
features and CPU for both runs.

```sh
cargo test --locked --release codec_throughput -- --ignored --nocapture --test-threads=1
```

Each line reports the median nanoseconds per operation over seven samples after warm-up.
The inputs contain 8, 64 or 256 integer columns. The 256-column case uses large row v2 offsets.
`wire` and `wire_nulls` project one row into wire values, with every third stored column NULL in
the second case. `sql` decodes one row into SQL literals. `route_open_update` includes decoding
both images, column dispatch and Open Protocol framing. `debezium_update` includes both images
and Debezium JSON with schemas enabled. Batch setup is outside the timed loop. These measurements
exclude broker I/O, transaction scheduling and checkpoint advancement.

To measure the text path, use the VARCHAR benchmark.

```sh
cargo test --locked --release codec_text_updates -- --ignored --nocapture --test-threads=1
```

Each UPDATE has an integer handle and 7, 63 or 255 VARCHAR fields with UTF-8,
quotes and HTML characters. Both protocols decode the two row images and encode
the message with a warm plan. Open and Debezium can borrow plain UTF-8 from
ordered row-v2 input. Binary data, non-canonical layouts, defaults and legacy
rows still use the conversion paths required by the protocol. The text timings
exclude routing. To compare with an older revision, use the same fixture and
the row buffer type used by that revision's encoder.

To include per-batch costs, run the single-row benchmark.

```sh
cargo test --locked --release codec_single_row_batches -- --ignored --nocapture --test-threads=1
```

Each operation decodes one UPDATE, routes it to a Kafka partition and encodes it.
The `fresh` case initializes a new plan on each operation. The `reuse` case includes
the sink cache lookup against the same table version, after warm-up. Compare the two
cases within one build to measure the cost of rebuilding a plan. To compare revisions,
compare the same mode at the same width. Alternate the run order and use the median
across runs. Each mode uses the live encoder's row buffers. Both exclude broker I/O
and schema registry requests. Workloads that alternate among more than 64 active
table versions per sink can see fewer hits.

Open caches escaped column names and metadata in table order. Debezium caches
column offsets in JSON key order. Run the byte comparisons and the Kafka wide
table case when changing either projection. The integration case updates large
text, binary and JSON values across an ADD COLUMN.

```sh
cargo test --locked cached_prefixes_match_ordered_row_bytes
cargo test --locked streamed_images_match_sorted_payload_bytes
make integration SINK=kafka CASES=wide_table
```

Canal JSON and Simple JSON share sorted column offsets and serialize integer and
text datums directly. Canal still determines JDBC types per row, since unsigned
values can cross a type boundary. Simple uses the same escaping as Debezium.
Run the following checks for these paths.

```sh
cargo test --locked cached_columns_preserve_per_row_unsigned_types_and_changed_values
cargo test --locked typed_and_snapshot_rows_preserve_escaped_bytes_and_schema_version
```

## Kafka replication timing

After [setting up the Classic cluster binaries](integration_tests/README.md),
build a release binary and run the same case for each revision.

```sh
make release
make integration SINK=kafka CASES=codec_throughput \
  INTEGRATION_ARGS="--binary $PWD/target/release/ticdc-rs --timeout 520"
```

The case runs Canal JSON and Simple JSON on separate topics with one partition.
Each table has a BIGINT primary key, a revision and 24 VARCHAR columns. After
1,500 warm-up inserts, three waves each update all rows in batches of 100.
Every wave compares the full upstream and downstream rows outside the timer.

Each `codec_e2e` line in `runner.log` reports the upstream write time (`write_s`)
and time from the first write until all downstream rows reach the expected
revision (`total_s`, polled every 100 ms). Throughput uses `total_s`. Kafka,
the consumer and downstream writes all contribute to this measurement. Use
the microbenchmarks above to isolate CPU costs. The case checks correctness
without imposing a throughput threshold.

## Failpoints

Build with `cargo build --locked --features failpoints` to inject faults through
`TICDC_RS_FAILPOINTS` or `/debug/failpoints`. To include [CPU profiling](../design/operations.md#cpu-profiling),
use `--features failpoints,pprof`.

## Native SQL catalog recovery

Point `BLACKHOLE_TEST_PD` at an isolated test PD with embedded etcd. The four
ignored tests register temporary captures and write real history records.
They cover interrupted staging, snapshots larger than 1 MiB, stale writers,
DDL replay, cache recovery, competing uploads, rotation, removal, coordinator
takeover during a checkpoint override and bootstrap with unavailable chunks.

```sh
BLACKHOLE_TEST_PD=http://127.0.0.1:2379 cargo test --locked versioned_catalog_recovers -- --ignored
```

The GC lease tests use the same environment variable and require an isolated
Classic cluster with a registered TiKV store. A standalone PD can serve etcd
requests but returns `cluster is not bootstrapped` for GC safe point updates.
Run each lease test on a fresh cluster because it changes the GC safe point.
For the selection transaction test set `SELECTION_TEST_DOWNSTREAM` to a
disposable MySQL DSN.

```sh
cargo test --locked gc_ttl_reaches_native_leases -- --ignored
cargo test --locked queued_gc_errors_do_not_block -- --ignored
cargo test --locked sql_selection_replacement -- --ignored
```

For end-to-end checkpoint recovery, include `pd-ctl` in the [integration
bundle](integration_tests/README.md) and enable failpoints on the server.
The checkpoint override case also creates a wide catalog on both sides and
verifies delivery of a row committed after the requested checkpoint. A second
feed exercises a checkpoint override with BDR, a source-side delete filter
and a renamed target table.

```sh
cargo build --locked --features failpoints
make integration SINK=mysql CASES='changefeed_resume_with_checkpoint_ts bootstrap_retry_after_error' INTEGRATION_ARGS="--binary $PWD/target/debug/ticdc-rs"
```
