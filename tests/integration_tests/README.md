# Local integration tests

The suite exercises ticdc-rs against local TiDB clusters. Python cases start the services, write a workload,
and check replication. Kafka, Pulsar, and object storage cases use the repository's Python consumers with the
ticdc-rs protocol decoders. Table comparisons use PingCAP's `sync_diff_inspector` executable.

## Run

Use Linux with Docker, Python 3.11 or later, and the project's Rust build prerequisites.
Install [TiUP](https://docs.pingcap.com/tidb/stable/tiup-overview/#install-tiup) and make sure `tiup` is on
your `PATH`. Run these commands from the repository root.

```sh
make verify-integration
make integration-prepare
make integration-list SINK=mysql
make integration SINK=mysql CASES=simple
```

By default, `make integration-prepare` runs `tiup install pd tikv tidb tiflash sync-diff-inspector` and lets TiUP select the versions.
It copies the executables and TiFlash shared libraries into `target/integration-bin/default/` for Docker.
Subsequent runs reuse that directory. To prepare only the binaries, run `make integration-binaries`.
To pin a release, export `UPSTREAM_VERSION` before both preparation and execution.
Pinned releases use separate directories under `target/integration-bin/<version>/`.

To skip TiUP, export `UPSTREAM_BIN_DIR` before both commands. This directory takes precedence over
`UPSTREAM_VERSION` and must contain `pd-server`, `tikv-server`, `tidb-server`, `sync_diff_inspector`, `tiflash`, and TiFlash's shared
libraries. Docker mounts only the bundle, so any symlinks must resolve inside it. To override the directory
for one run, pass `--bin-dir PATH` after `--` to the Python runner.

The Classic `native_*` handoff cases need the Go TiCDC binary as `native-cdc` in that directory.
Build `./cmd/cdc` from pingcap/ticdc (tested at `d1c1577af`). The case starts Go with
`TICDC_NEWARCH=true`, then starts ticdc-rs against the same PD after Go exits.

- `make integration SINK=mysql CASES=native_cutover` checks running, paused and redo feeds,
  downtime DDL and DML, a pre-seeded second TiDB target, and a Rust restart. Rust also
  reads the Go redo metadata and compares checksums of the original files after restart.
- `native_region_recovery` hands a low-latency feed from Go to Rust, then splits
  two active TiKV Regions. It verifies new subscriptions, unchanged feed identity,
  checkpoint progress and ordered rows across the split boundaries. The measured
  delay includes PD lookup and scheduling and is reported for comparison.
- `native_commit_recovery` kills Go after a durable checkpoint, waits for the capture
  lease to expire, and freezes coordinator checkpoint publication during Rust takeover.
  It observes committed SQL through another connection, kills the Rust owner,
  checks the saved PD checkpoint, writes more changes and restarts with a fresh data
  directory. It checks the feed ID, final rows, unique key reuse, MVCC versions of an
  unchanged replayed insert and a downstream-only sentinel, and durable progress.
- `make integration SINK=mysql CASES=native_expression` replays the same inserts, updates
  and deletes on both sides of the handoff. It compares the delivered rows at each checkpoint,
  with upstream SQL and status access disabled on the Rust side.
- `native_predicates` compares the actual row IDs for ten inherited filters with a fixed
  expected set and with Go. It covers case and space sensitivity, UTF-8 LIKE, TEXT,
  conditional expressions, JSON type precedence, array paths and fractional DATETIME.
- `make integration SINK=kafka CASES='native_cutover broker_pd_checkpoint'` checks
  Debezium messages and start timestamps without a downstream SQL registry. Both need
  `kafka_dump` from the Go repository, built with the command below.
- `broker_pd_shared` checks pause, restart, resume and removal of a second topic member.
  The Kafka case inspects Canal-JSON and Debezium watermarks while the slow member is paused.
- All three broker cases also run with Pulsar and check the consumer's final rows.
  Supply the standalone distribution with the Linux RocksDB JNI library in its classpath.
- `make integration SINK=storage CASES=native_cutover` verifies original CSV checksums
  and incremental rows across restart for file storage and two MinIO prefixes. The MinIO
  feeds use an endpoint-only URI and a URI with explicit provider and storage class options.
- The storage cases `native_azure` and `native_gcs` verify the original schema files,
  feed ID, metadata checkpoint and CSV rows across takeover and Rust restart. Azure uses
  native CSV written directly to Azurite. At the tested Go revision, a wrapped 404 from
  the GCS SDK prevents reservation of a fresh CSV name. The GCS case pauses a native file
  feed, copies its files byte-for-byte to the emulator, updates the sink URI and resumes
  the same Go feed. Go writes a new schema and checkpoint on GCS. Rust takes over and
  appends CSV files. The fixture also seeds a small object named `test` for admission.
- `low_latency_move` moves a table between two live captures twice, verifies ownership
  through the public API and checks writes across both moves and a subsequent schema change.
  Both captures use a 10-minute throughput notification interval, longer than any checkpoint
  wait in the test, to exercise the low-latency override.
  It then widens a downstream column, checks that the next insert stays pending and verifies
  delivery after the target definition is restored.
- `native_leader_change` sets up three upstream voters and two live TiKV streams.
  After native handoff it transfers two Region leaders and checks the destination, resolved
  timestamp, unchanged changefeed ID and all rows after each transfer.
- `native_sql_lane` hands a low-latency feed to Rust and drives a sequence of visible commits.
  It checks that single-row writes reuse a session and each two-row batch releases its lock.
  A separate TiDB connection acquires the lock and verifies that the next delivery waits
  without advancing its checkpoint. It then releases the lock and checks DDL,
  the original changefeed ID and every row.
- `native_latency` uses 10 warm-up transactions and 120 measured commits per implementation.
  Both modes receive the same transaction, with TiKV's CDC min-ts interval set to 50 ms.
  See the runner log and `*-samples.json*` for commit-to-visibility measurements. Polling
  adds approximately 5 ms plus the query duration. Latency is diagnostic and has no pass threshold.
- `native_latency_load` uses the same two modes and ten warm-ups, then four writers commit
  30 transactions each. Every tenth transaction writes 1,024 rows per table, the rest write 32.
  The observer times each transaction until its entire batch is visible and checks the ordered
  contents of both tables. The run saves latency by transaction in `*-transactions.json*`.
- `native_latency_large` uses the same four writers with 1,024 rows per table in **every**
  transaction. It checks all 245,760 measured rows per table across the Go and Rust phases.
  Both load tests count transactions seen partially in a polling snapshot and keep timing
  them until the expected row count is visible. They check that the single Rust span exposes
  a complete transaction. Run each case several times on an otherwise idle host. Both modes
  share the same container quota and the Go phase always precedes the Rust handoff.
  For the large case use `make integration SINK=mysql CASES=native_latency_large
  INTEGRATION_ARGS='--memory 32g'`. The combined TiKV, TiFlash, TiDB and CDC processes
  can exhaust a 16 GiB container during the Go phase. Check `memory_events.oom_kill`
  in the receipt and keep measurements from different memory limits separate.
- `native_redo` holds a pessimistic lock on the SQL target until Go has archived a whole
  transaction beyond its delivery checkpoint. It replays the Go files onto an independent
  preloaded target with Rust `redo apply`, then compares those rows with the online takeover.
  With `SINK=storage` the same test reads native metadata and logs directly from Azure Blob
  and verifies the original objects using a second client.
- `redo_transition` exercises archive changes, disabling and enabling redo, checkpoint
  override, and a move to a pre-seeded second TiDB across a server restart.
- `redo_order_quota` covers ordered replay, quota validation and paused updates.
  For `consistent_replicate_storage_file` use `INTEGRATION_ARGS='--memory 40g'` if
  the local container runs out of memory while loading the 5,000-row fixture.

Use `SINK=mysql`, `kafka`, `pulsar`, or `storage`. Pass multiple case names in one quoted `CASES` value or use
`CASES='*'` to run the selected sink profile serially. The [Classic profiles](classic-profiles.json) are maintained
with the Python entry points. Use the runner's `--debug` option to open an interactive MySQL test cluster.

```sh
python3 -B tests/integration_tests/run.py kafka 'simple kafka_compression' -- --kafka-image my-kafka:local
make integration SINK=mysql CASES=simple INTEGRATION_ARGS='--timeout 120 --out-dir test-runs/smoke'
```

For the full suite, add `etcdctl` (v3 API) and `pd-ctl` to the local service bundle for capture and region checks.
S3-backed cases need a `minio` executable with conditional write support (tested with RELEASE.2025-09-07T16-13-09Z).
Pulsar cases require an extracted distribution supplied with `--pulsar-home`. The Canal Adapter case takes an
extracted distribution from `--canal-adapter-home`.
Run `python3 -B scripts/integration-test.py --help` for service, resource, and timeout options.

For the cloud storage handoff cases, add the following test dependencies to the mounted Linux
bundle. These tests run on loopback in the isolated container and need no cloud accounts.
Use a Node executable compatible with the container (tested with Node 25.3.0).

```sh
cp "$(command -v node)" "$UPSTREAM_BIN_DIR/node"
npm install --prefix "$UPSTREAM_BIN_DIR/azurite" --ignore-scripts --no-audit --no-fund \
    azurite@3.35.0 @azure/storage-blob@12.27.0
GOBIN="$UPSTREAM_BIN_DIR" go install github.com/fsouza/fake-gcs-server@v1.54.0
make integration SINK=storage CASES='native_azure native_gcs native_redo'
```

The Azure cases read blobs through the JavaScript SDK independently of the Rust sink.
The GCS emulator checks generation preconditions on JSON multipart uploads. The fixture
translates XML PUT requests to those uploads and verifies that duplicate creation and stale
version updates return HTTP 412. The Rust binary uses its normal storage client. The tests
do not exercise cloud IAM, public endpoints or provider-specific encryption.

The `debezium_avro` case uses TiCDC's standalone reference consumer and Kafka dump tool to check the
Debezium envelope and wire types independently. From a TiCDC checkout with Debezium Avro support,
build both tools for Linux in the service bundle selected above. The test starts its own schema registry.

```sh
go build -o "$UPSTREAM_BIN_DIR/cdc_consumer" ./cmd/consumer
go build -o "$UPSTREAM_BIN_DIR/kafka_dump" ./tests/utils/kafka_dump
```

### TiDB shared schema guard

Run `make integration SINK=mysql CASES=tidb_shared_schema_guard` once per kernel. Select
the matching service bundle with `UPSTREAM_BIN_DIR` and add `INTEGRATION_ARGS=--nextgen`
for Next Generation. Rebuild the test image with `make integration-prepare` to install
`git` and `pyelftools` if the image predates this case.

The guard reads the five metadata structs from the bundled Linux `tidb-server` using DWARF.
Use an unstripped build from a recent TiDB master checkout (`make server` or
`make server NEXT_GEN=1`). The guard checks the public TiDB master ref with `git ls-remote`.
If it cannot confirm an exact match, it uses the GitHub compare API and permits at most
24 hours of lag, measured from the first missing commit. Review changes to the shared
schema and decoder before updating the field lists.

For replication tests with this TiDB build, pair it with a PD that implements
`AdvanceTxnSafePoint` so TiDB can initialize the GC safe point for `FLASHBACK DATABASE`.
Older pinned release bundles can still run the replication cases with their matching TiDB.

### Checking a cloud storage endpoint

To check conditional writes and restart on an actual storage service, set `TEST_CLOUD_URI`
in the test process environment to a CSV sink URI for a disposable, writable S3, GCS or
Azure Blob prefix. Use a dedicated test identity. Keep credentials out of command history
and test logs. The test rejects a bucket root and creates a random child per invocation.

```sh
cargo test --locked cloud_csv_restart_preserves_files_index_and_checkpoint -- --ignored --nocapture
```

The test reopens the sink with a fresh client, checks old CSV contents, the index, monotonic
checkpoint progress and exclusive prefix ownership, then removes its test objects. If a run
is interrupted, inspect the printed child directory before cleaning up. The Docker storage
cases exercise local services. Record results for each real provider separately.

### Next Generation

Use a separate directory containing Next Generation `pd-server` and `tidb-server`, the cloud storage
engine's `tikv-server` and `tikv-worker`, `minio`, `mc` and `sync_diff_inspector`. The `cmek_keyspace`
case also needs `nc` and `local-kms` in this directory. For example, build the local KMS with
`GOBIN="$UPSTREAM_BIN_DIR" go install github.com/nsmithuk/local-kms@v0.0.0-20230108155039-ce4561e0cb19`.

Use a `sync_diff_inspector` build that recognizes the `CLOUD` version string returned by TiDB.
TiFlow revision `9ed7680` works with this profile. The v8.5.8 inspector can panic while
parsing the version before it compares any tables.

The `cmek_keyspace` case pauses the Rust sorter after committing a large transaction,
checks stored row values for an encryption header and plaintext markers, then verifies
replication. A second run checks that an unreachable KMS prevents replication.

For `native_keyspace_cutover`, add `etcdctl` with v3 support and a Next Generation build of
`native-cdc` to the same bundle. In the Go TiCDC checkout run
`go build -tags nextgen -o "$UPSTREAM_BIN_DIR/native-cdc" ./cmd/cdc`. The case reads the
original checkpoint directly from PD's embedded etcd, stops Go before starting Rust and
checks the named keyspace, changefeed ID, low-latency mode, downtime DDL and DML, and a
downstream-only marker across a second Rust start.

```sh
make integration-list SINK=mysql INTEGRATION_ARGS=--nextgen
make integration SINK=mysql CASES=cmek_keyspace INTEGRATION_ARGS='--nextgen --memory 32g'
make integration SINK=mysql CASES=native_keyspace_cutover INTEGRATION_ARGS='--nextgen --memory 32g'
```

The runner selects [Next Generation profiles](nextgen-profiles.json), builds with
`--features failpoints,nextgen`, and sets `NEXT_GEN=1` inside the test container.
When supplying `--binary`, the kernel reported by `version` must match the selected profile.

### Verification

Each case runs inside a private container with a two-CPU quota. The launcher writes logs and a verification receipt
to `test-runs/integration/` by default and removes rebuildable service data after a verified pass. Receipts record
the digests of the case entry point, runtime image, Rust binary, local services, and comparison tools.
The test runner builds the current checkout with `cargo build --locked --features failpoints` and records the
source digest alongside the executable digest.
Pass `--binary PATH` after `--` to test an explicitly supplied executable.

### Table comparison

Run `make integration-binaries` to add the inspector to an older TiUP bundle. The `check_sync_diff` helper
runs `sync_diff_inspector --config <case-config>` in the case work directory. It keeps the tool's console
output in `table-comparison.log` and `runner.log`. Look under the configured `task.output-dir` (usually
`artifacts/<case>/sync_diff/output/` in the run directory) for the original `summary.txt`, `sync_diff.log`,
checkpoints and any repair SQL. The test does not execute repair SQL.

Each retry starts with a fresh checkpoint. Earlier attempts' reports are under `previous-*/` next to the
output directory. The last attempt retains the full output. The receipt records the inspector's SHA-256.

### CDC diagnostics

The runner sets `TICDC_RS_QUIET_SQL_DEBUG=1` to suppress per-query SQLx and SQL parser debug messages.
CDC debug records, including DML and dispatcher activity, remain available in `cdc*.log`. Slow-query warnings
still follow the configured log level and redaction policy. DML statements larger than 4 KiB are summarized
by size and argument count. CDC log lines use a UTC timestamp, level, Rust module path and message.

```text
2026-12-20T10:12:44.942Z DEBUG ticdc_rs::source: TiKV request queue store=127.0.0.1:20162 capacity=32
```

The runner sets `RUST_BACKTRACE=1` and `RUST_LIB_BACKTRACE=0` to capture panic backtraces while keeping
ordinary errors concise. Look in `stdout<suffix>.log` for panic backtraces and runtime errors.
`check_logs` reports the file and line of a panic, stack overflow, allocation failure, or sanitizer report.
Before stopping CDC, the cleanup helpers save a Linux thread snapshot in `cdc_threads.log` if a capture is
running. It lists process and thread IDs, states, CPU usage, CPU time, and kernel wait channels.

## Puller regression tests

Run `make integration SINK=mysql CASES=puller_span_split` to check that one table dispatcher can
cover 16 Regions with eight puller subscriptions. A failpoint scales the configured Region counts down
for this test. The test compares TiDB's Region order with the live `/debug/puller` response, then checks
all rows at two checkpoints. The case artifacts retain both lists for diagnosis.

Run `make integration SINK=mysql CASES=resolve_lock` with Classic TiKV 9 or later to exercise the shared
reader branch. The test checks for 1,280 live readers before a short-lived Put and waits for a later row
downstream before the table comparison can resolve locks by reading upstream. Older stores still run
the expired prewrite and Region split workload.

## Ordered SQL transactions

Run `make integration SINK=mysql CASES=ordered_transactions` to exercise three captures with a TiDB downstream.
The runner builds this case with `--features sorter-txn` and uses a separate default build for
other cases in the same suite. If you pass `--binary`, supply a transaction build for this case.
The case places two tables on different captures, queues four transactions for one dispatcher, and uses row
locks to check each visible commit against the downstream checkpoint. It kills the Owner after the first
commit and verifies that the next dispatcher receives only the three remaining transactions.

The case also logs the time from upstream commit return to downstream visibility for ten more cross-table
transactions while two tables are idle. It checks atomic visibility on every poll. The timings are diagnostic
and depend on the TiKV resolved timestamp interval. To run with a shorter interval in the private cluster, use

```sh
python3 -B tests/integration_tests/run.py mysql ordered_transactions -- \
  --tikv-config-overrides '{"cdc":{"min-ts-interval":"100ms"}}'
```

## Add a case

Add a case directory with a Python `run.py` and the SQL or TOML it needs. Reuse the helpers in `_utils/` to manage
services and compare tables. Register the case for each supported sink in the relevant kernel profiles, run
`make verify-integration`, then run the case locally for the registered sinks.
The verifier checks case directories for missing entry points and compares all entry points with the
union of the profiles. A successful definition check does not run any cluster or assert feature support.

When porting a case, preserve its replication and API assertions. Use `case.binary` to launch the Rust
executable and `get_cdc_pid` to identify a running capture. Use Rust, Tokio, or Linux diagnostics for
runtime checks. Keep Go runtime options scoped to services that use them, such as PD and TiDB.
