# Running ticdc-rs

Use the [README quick start](../README.md#replicate-on-an-existing-cluster) for a managed SQL snapshot. The commands
below assume you ran `cargo build --locked` and are at the repository root.

```sh
cdc=target/debug/ticdc-rs
server=http://127.0.0.1:8300
```

## TiUP

For local development with the official mirror, [run a local build with `tiup --binpath`](../README.md#run-a-local-build).

This Linux x86-64 example packages the existing build and exercises TiUP signing and installation in an isolated
profile. A private mirror can distribute `ticdc-rs` as its own component. Use your mirror's approved signing key
for shared distribution. [TiUP private mirrors](https://docs.pingcap.com/tidb/stable/tiup-mirror/)

```sh
tiup_sandbox=$(mktemp -d)
release=v0.1.0
archive="$tiup_sandbox/ticdc-rs-$release-linux-amd64.tar.gz"
tar -czf "$archive" -C "$PWD/target/debug" ticdc-rs

(
  cd "$tiup_sandbox" || exit 1
  set -e
  unset TIUP_MIRRORS
  export TIUP_HOME="$tiup_sandbox/profile"
  mkdir -p "$TIUP_HOME/bin"

  tiup mirror init "$tiup_sandbox/mirror"
  tiup mirror set "$tiup_sandbox/mirror"
  tiup mirror genkey
  tiup mirror grant ticdc-rs
  tiup mirror publish ticdc-rs "$release" "$archive" ticdc-rs \
    --os linux --arch amd64 --standalone
  tiup install "ticdc-rs:$release"
  tiup "ticdc-rs:$release" version
)
```

## Connect a capture

Set `UPSTREAM` to a TiDB SQL URI, `STATUS` to an HTTP or HTTPS status endpoint from that cluster, and `PD` to a
reachable PD endpoint. `server --pd` overrides `PD`. The capture must also be able to reach the addresses advertised
by TiKV. When you pass `--pd`, the server can discover TiDB endpoints for that PD cluster while using the SQL
credentials from `UPSTREAM`. Use URL encoding for special characters in URI credentials.

Set `DOWNSTREAM` to the SQL target for Rust snapshot requests and the metadata registry. An incremental
SQL changefeed chooses its target with `--sink-uri`. Leave `DOWNSTREAM` unset to create an incremental
Kafka, Pulsar or object storage feed with a PD checkpoint. This choice persists across restarts.
The worker rebuilds its source catalog from TiKV and advances the cursor after delivery. With a shared
static broker topic, compatible feeds in one CDC cluster publish the lowest delivered timestamp across
all members, including paused feeds. Use the same broker endpoint, a compatible protocol with resolved
messages and disjoint source selections. Static Kafka topics can use Open Protocol, Canal-JSON or
Debezium with a matching wire format. For Canal-JSON and Debezium set `enable-tidb-extension=true`
so the producer can emit watermarks. A topic cannot mix PD and SQL registries. Each PD storage feed
needs a dedicated prefix. Keep the `_ticdc_rs` ownership and schema records alongside the data.

Classic incremental readers obtain the DDL job table from TiKV. Source SQL is still needed for snapshots,
some expression predicates, virtual keys and data verification. Provide a source SQL account with table,
metadata and snapshot permissions for these operations. The
target or registry account needs the DDL and DML permissions required by the feed and access to its metadata schema
`tidb_cdc`.

For a multi-capture deployment, use the same source and `--cluster-id` on each instance with its own `--data-dir`
and a peer-reachable `--advertise-addr`. Inspect the node and feed from the CLI or REST API. Here are read-only
probes for a local server.

```sh
"$cdc" cli tso query --pd http://127.0.0.1:2379
curl --fail --silent --show-error "$server/api/v2/health"
curl --fail --silent --show-error "$server/api/v2/captures"
curl --fail --silent --show-error "$server/api/v2/changefeeds"
```

### TLS and API authentication

Pass `server --config server.toml` to load server configuration. The `[security]` section accepts `ca-path`,
`cert-path`, `key-path`, `mtls`, and `cert-allowed-cn`. The CLI accepts `--ca`, `--cert`, and `--key` or the
`TICDC_RS_CA_PATH`, `TICDC_RS_CERT_PATH`, and `TICDC_RS_KEY_PATH` environment variables. When server user authentication is
enabled with `client-user-required` and `client-allowed-user`, clients can supply `TICDC_RS_USER` and `TICDC_RS_PASSWORD`.
Configure TLS and authentication for each sink using that sink's options.
[Server configuration parser](../src/control/server_options/mod.rs) · [CLI authentication](../src/control/api_auth.rs)

## Monitoring

Add each capture's HTTP API address to Prometheus. The endpoint uses the capture's listener and TLS settings.
For HTTPS, use `scheme: https` and configure `tls_config` for the capture's CA and any required client certificate.

```yaml
scrape_configs:
  - job_name: ticdc
    metrics_path: /metrics
    scrape_interval: 15s
    static_configs:
      - targets: ['127.0.0.1:8300']
        labels:
          k8s_cluster: local
          tidb_cluster: source
```

Check `curl --fail --silent --show-error "$server/metrics"` and the Prometheus **Targets** page. Every capture exposes
`ticdc_server_is_owner` and Linux `process_*` metrics. The elected coordinator reports changefeed state, checkpoint,
source resolved time, and available sorter metrics. Lag is in seconds relative to the coordinator's clock. The
checkpoint and resolved metrics contain the physical part of the TSO in Unix milliseconds. Paused and failed feeds
retain a state sample. Progress and sorter panels display data for active feeds with a known measurement.

| Area | Metrics |
| --- | --- |
| Changefeed health | `ticdc_owner_status`, `ticdc_changefeed_worker_up`, `ticdc_coordinator_managed_changefeeds`, `ticdc_changefeed_error` |
| Source and progress | `ticdc_puller_active_subscriptions`, `ticdc_owner_resolved_ts_lag`, `ticdc_owner_checkpoint_ts_lag`, `ticdc_maintainer_checkpoint_ts_lag`, `ticdc_sink_last_synced_ts` |
| Sorter and collector | `ticdc_sorter_pending_rows`, `ticdc_sorter_pending_bytes`, `ticdc_sorter_queued_bytes`, `ticdc_sorter_disk_bytes`, configured quotas, peak usage and batch sizes, `ticdc_collector_batches_total` |
| Pipeline throughput and latency | `ticdc_pipeline_rows_total`, `ticdc_pipeline_bytes_total`, `ticdc_pipeline_batch_duration_seconds` |
| Errors and retry | `ticdc_pipeline_errors_total`, `ticdc_changefeed_retries_total` |

Pipeline metrics have a `stage` label. Compare the puller input rate, sorter retirement rate, and downstream rate
to locate a growing backlog. Rows and bytes are counted at each stage, so use the stage label when calculating a rate.

| Stage | What is measured |
| --- | --- |
| `puller` | Received CDC row entries and charged frame bytes, with processing time from receipt through ingestion |
| `sorter_read`, `sorter_write`, `sorter_retire` | Logical payload bytes read, backend key and value bytes committed, and rows cleaned up through an acknowledged boundary. A read can revisit rows during delivery planning. |
| `sql_write` | SQL writer attempts and rows reported by successful transactions |
| `message_sink` | Rows accepted by the message or object-storage sink through the local streaming path |
| `dispatcher_write`, `dispatcher_ddl` | Distributed dispatch calls including routing, transfer, and reply. Rows and bytes come from the acknowledged reply where present. |
| `blackhole` | Rows discarded after decoding and a successfully committed checkpoint |
| `snapshot`, `redo_append` | Completed snapshot pages and records accepted by the redo writer |

Pipeline counters and histogram series exist for stages the worker has exercised. Counters can reset when a worker
or coordinator changes. The error series uses the current error code and state as labels. The dashboard calculates
batch P95 from the Prometheus histogram buckets and shows sorter usage against the configured disk quota.

During Region initialization, the sorter groups scan markers for 19-byte record keys that share a Region,
start TSO and first 18 bytes. It stores a single suffix or a bitmap of the exact suffixes seen. To compare
workloads with different key distributions, divide the increase in `ticdc_event_store_write_bytes` by the
increase in `ticdc_event_store_kv_entry_count` across all operations over the same interval. This estimates
logical bytes written per entry, including indexes. Physical disk traffic also depends on the storage backend.

In Grafana, import [ticdc-rs.json](../monitoring/grafana/ticdc-rs.json), then choose the **Prometheus** data source and
**CDC cluster**. The cluster selector uses the server's `--cluster-id`. Match the Prometheus data source's scrape
interval to the job's interval so the CPU and pipeline panels can calculate rates.

The dashboard UID is `ticdc-rs`. TiUP and other file-provisioned Grafana deployments can provision the JSON as
its own dashboard file. The Prometheus and **CDC cluster** variables discover Rust captures by build information,
so local TiUP's `job="cdc"` works without adding Kubernetes or TiDB cluster labels.

**Summary** and **Lag Summary** show capture and changefeed status, checkpoint and resolved lag, sink row rate,
Event Store input, and selected tables. Expand **Log Puller & KV Client**, **Event Store**, **Event Service &
Collector**, **Scheduler & Dispatcher**, **Sink**, **Redo**, or **TiKV CDC** for component metrics. **Dataflow** and
**Sorter** show Rust pipeline stages and local storage limits. **Server & Runtime** includes Prometheus scrape
status and capture build information. **Upstream TiDB & PD** shows transaction write throughput and the cluster GC
safepoint by instance.

**Capture** filters series emitted locally by the capture, such as Event Store, dispatcher, and sink metrics.
Changefeed status and checkpoint lag come from the coordinator and are filtered by **CDC cluster**, **Keyspace**,
and **Changefeed**. **TiKV instance** filters the TiKV metrics independently.

| Dashboard area | Rust observations |
| --- | --- |
| Capture and coordinator | Build information, ownership history, etcd check latency, changefeed scheduling counts, log bytes, and Linux process resources |
| Changefeed and maintainer | Downstream type, error code and time, checkpoint and resolved TSO and lag, and physical data table count |
| Dispatcher | Active table dispatchers, their oldest checkpoint and received resolved TSO on each capture, and collector receive counts and lag |
| Puller and Event Store | Received KV and resolved events, region subscriptions and errors, puller memory quota, resolved lag, write/read/scan latency, scanned and written bytes, compressed rows, and local disk usage |
| Event Service and collector | Received and sent resolved TSO and lag, send and scan counts and latency, collector batches, and collector queue usage |
| Sink and redo | SQL and supported broker DML row/byte distributions, SQL flush latency, sink errors, applied DDL latency, and redo row counts |

Blackhole row throughput comes from acknowledged rows. Downstream batch bytes, SQL flush duration, dispatcher
progress, redo, and other operation-specific panels require those paths to produce samples. Histogram percentiles
require observations in the query window. Sink bytes are logical event bytes. The changefeed API provides the
error text associated with current error codes.

| Area | Additional series |
| --- | --- |
| Changefeed GC | `ticdc_changefeed_gc_barrier_ts` reports the oldest verified lease on each capture until it expires or is released. `ticdc_changefeed_gc_renewal_failures_total` distinguishes returned errors from interrupted renewals. |
| Kafka and Pulsar | `ticdc_sink_broker_pending_messages` tracks outstanding submissions and `ticdc_sink_broker_ack_duration_seconds` measures successful acknowledgements. `ticdc_sink_broker_retries_total` counts wire producer retries, librdkafka request retries, and Pulsar SDK resends. `ticdc_sink_broker_retransmitted_messages_total` separately reports a lower bound from librdkafka's partition statistics. Kafka configured with `acks=0` emits no acknowledgement sample. |
| Scheduler and schema | `ticdc_scheduler_pending_table_operations` counts retained table-span operations by action. `ticdc_scheduler_slowest_table_ts` reports one oldest active table per frontier on each capture. `ticdc_schema_store_query_duration_seconds` records lookups by metadata source. Its histogram count gives query volume. |
| Redo | `ticdc_redo_committed_bytes_total` counts encoded segment bytes after archive publication commits. `ticdc_redo_io_duration_seconds` times buffer flush, publication, and segment fsync separately. |

### Take over a Classic changefeed from Go TiCDC

1. Record the feed ID, state, checkpoint, configuration and destination. Keep the downstream data,
   redo files and upstream history available. Verify the source still retains the checkpoint.
2. Stop all Go captures in the CDC cluster and wait for their leases to expire. Start ticdc-rs against
   the same PD cluster and CDC cluster ID with access to the original targets. The owner reads the
   default namespace from PD. It checks the source cluster, displayed name, global ID, state and
   saved checkpoint. Resolve pending DDL barriers, warnings or errors in Go before switching.
3. Check the feed list and query each feed. Running feeds resume at the saved checkpoint. Stopped feeds
   stay stopped until resumed. An eventual-consistency feed starts a separate Rust redo archive from
   the delivered checkpoint. Keep the Go archive for recovery. Do not use the Go redo resolved timestamp
   as the delivery checkpoint. To rehearse a gap between the two watermarks on an isolated
   test cluster, run `make integration SINK=mysql CASES=native_redo` with the native binary installed.
4. Compare the downstream rows or consumed messages with the source after the checkpoint passes a
   known write. Consumers should tolerate redelivery across crashes. A clean handoff test covers SQL,
   SQL with redo, dedicated Kafka and Pulsar topics, and CSV storage. For storage, keep the prefix and
   its metadata intact. A conflicting owner or a published watermark beyond the handoff checkpoint
   requires operator review. A native S3 URI can use a path-style HTTP endpoint on a literal
   loopback address for local MinIO tests. Other HTTP endpoints require `allow-http=true`.
   Use HTTPS for remote endpoints. Data files can use the BR S3 provider, AWS role, storage class
   and server-side encryption options. Prefer provider credentials over inline credentials, since
   the changefeed metadata stores the URI. Explicit S3 ACLs are unsupported.

For a Next Generation SQL handoff, use matching Next Generation builds and retain
the original named keyspace and its numeric ID. Query the changefeed API with
`?keyspace=<name>` and compare the saved GID and checkpoint before and after
the switch. A legacy Rust record can use the `default` namespace alias when its
explicit keyspace matches. The keyspace ID and changefeed identity still have to
match. The `native_keyspace_cutover` integration case exercises this handoff and a
second Rust start with a downstream-only marker.

To move a SQL feed, pause it and prepare the replacement target with matching schema
and data at the paused checkpoint. Update `sink_uri`, verify the target and unchanged checkpoint,
then resume. The update checks connectivity, cluster identity and table selection. The operator is
responsible for the baseline data, which the update does not copy or compare. When changing a redo
archive, switching redo on or off, or moving a redo feed to a new SQL target, let delivery finish before
pausing. An unfinished DDL or partially applied transaction blocks the transition. Keep the previous
archive. Resuming after a transition starts a separate generation at the delivered checkpoint.

### Replication controls and recovery

| Setting | Runtime behavior |
| --- | --- |
| `filter.event-filters[].ignore-update-only-columns` | Only Kafka suppresses updates. Primary and unique key columns, virtual unique index inputs and partial unique index predicate columns stay visible. Other sinks keep the configuration and log a warning. |
| `performance-mode` | The event service publishes the first initialized resolved timestamp immediately. In `throughput` it coalesces subsequent advances using the server's `[kv-client]` setting `advance-interval-in-ms` (default 100, zero disables coalescing). In `low-latency` it publishes each advance immediately. The periodic source tick is 200 ms for `throughput` and 50 ms for `low-latency`. Both modes recheck stable SQL span assignments in a single PD transaction. After a slow write, a SQL span can drain up to 16 ready collector batches within the sorter batch budget. It never waits for more data to fill a batch. TiKV resolved timestamps still limit delivery. |
| Value expressions | The worker can evaluate integer and exact decimal comparisons, logical and NULL tests, MOD, ABS, integer casts, UTF-8 text comparisons, LIKE, string lengths, LEFT, RIGHT, SUBSTRING, TRIM, CONCAT, ASCII case conversion, IF, IFNULL, COALESCE and searched CASE using row images. It handles DATE and DATETIME components and calendar literals, single-result JSON paths (including quoted keys and last-element indices), integer, string and boolean JSON comparisons, unquoting, types and lengths. Unsupported expressions and conversions still require the upstream TiDB snapshot connection. |
| `sink.mysql-config.txn-order-tables` | Requires `scheduler.enable-table-across-nodes = false`. Matching SQL commits flush individually. With redo, replay preserves commit boundaries for the whole feed. |
| `consistent.spool-disk-quota` | A positive byte limit for segments awaiting publication. Committed archive retention has its own quota. Pause the feed before changing this limit. |
| `sink.ddl-dispatch-rule` | Kafka Canal-JSON accepts `partition-zero` (the managed default) or `partition-all`. The sink URI takes precedence over TOML or API `sink.ddl_dispatch_rule`. Watermarks still reach all partitions. |
| `debug.puller.span-split` | Capture setting. Enabled by default. Above both `region-threshold` (500000, minimum 200000) and `region-count-per-span` (100000, minimum 100000), the puller groups Regions for PD refresh and stalled-lock detection. The parent keeps the minimum Region frontier and its original scheduling assignment. |
| `consistent.level = "eventual"` | SQL only. Configure `storage`, `compression`, `flush-interval` and `flush-concurrency`. Custom `flush-worker-num`, `encoding-worker-num` and `max-log-size` are unsupported. |
| Resume with an explicit checkpoint | An explicit overwrite changes the restart point. Advancing it skips intervening changes. Verify target data first. Redo starts a fresh generation. One member of a shared topic cannot reset its checkpoint independently. |

The Go TiCDC process uses legacy binary comparison for these string filters, including
columns declared with a case-insensitive collation. For example, `'Ab'`, `'ab'` and `'Ab '`
compare as distinct values. An underscore in `LIKE 'A_'` matches one UTF-8 character.
The `native_predicates` case checks both behaviors during takeover with upstream SQL
unavailable. Keep the upstream SQL connection configured for expressions that need
snapshot evaluation.

Native SQL catalog commits log the version count, compressed record size,
head size, head encoding time and remaining head capacity. The 1 MiB limit
applies to the head. Below 10% free space the log level rises to WARN.
See [SQL schema history](#sql-schema-history) for details on recovery.

The coordinator normally waits one second between checkpoint writes. When a feed
catches up by at least one second of source time and covers newly synced data,
the coordinator can persist progress after 400 ms. Idle feeds keep the normal
cadence. Compare `ticdc_maintainer_checkpoint_ts` with `ticdc_owner_checkpoint_ts`
to distinguish sink progress from confirmed coordinator progress.

The coordinator batches up to 64 due checkpoints per etcd transaction. A failed
batch triggers individual reads before retry. Use
`ticdc_rs_coordinator_checkpoint_commit_duration_seconds_count` for transaction
volume and the histogram buckets for latency. The `result` label separates errors.
`ticdc_rs_sql_table_fallback_total` counts conflict plans requiring table-wide
serialization by first reason. A plan can cover many rows.

Each capture needs both a coordinator grant and a live etcd session proof.
A coordinator that can still reach itself and etcd can renew during peer
isolation. Losing either proof blocks new writes at the earlier deadline.
A conclusively expired session stays fenced until the capture restarts.

### CPU profiling

Build with `--features pprof` and sample the capture you want to inspect. Restrict access to trusted clients.

```sh
url=http://127.0.0.1:8300/debug/pprof/profile
curl -fS "$url" -o cpu.svg
go tool pprof -top "$url?format=protobuf"
```

Each request samples for 10 seconds at 99 Hz by default. Set `seconds` (1–300) and `frequency` (1–1000)
to adjust sampling. The TiKV header `Content-Type: application/protobuf` also selects protobuf output.
For `redo apply`, pass `--enable-profiling=true` and use `127.0.0.1:6060` instead.

## Managed changefeeds

The Rust extension supports an initial snapshot with `--table DB.TABLE --snapshot 1` or repeated `--filter RULE`
options for a catalog. For SQL delivery in this mode, set the target in the capture’s `DOWNSTREAM` environment
variable. A new snapshot needs an absent or empty target table. Set `--snapshot 0` only when you have prepared the
corresponding target baseline. `--start-ts` selects a historical starting point that is still available to TiDB. A
stopped feed resumes using its existing recorded progress. Inspect and control a snapshot feed through the Rust API.

```sh
curl --fail --silent --show-error "$server/api/rust/changefeeds/items"
curl --fail --silent --show-error -X POST "$server/api/rust/changefeeds/items/pause"
curl --fail --silent --show-error -X POST "$server/api/rust/changefeeds/items/resume"
```

For incremental creation, put the filter in a replica TOML file and pass it with `--config`. This
example uses a new, empty `test.current_items` table in both databases as the baseline. With the local ports from
the README, prepare it on both sides before creating the feed.

```sh
for port in 4000 4001; do
  mysql --protocol=tcp -h127.0.0.1 -P"$port" -uroot -e \
    'CREATE DATABASE IF NOT EXISTS test;
     CREATE TABLE test.current_items (id INT PRIMARY KEY, value VARCHAR(100));'
done
```

```toml
# changefeed.toml
case-sensitive = true

[filter]
rules = ["test.current_items"]
```

```sh
"$cdc" cli changefeed create --server "$server" \
  --changefeed-id current-items \
  --sink-uri 'mysql://root@127.0.0.1:4001/' \
  --config changefeed.toml --no-confirm
```

For an existing table with writes in progress, take a consistent baseline at a known TSO and pass that value using
`--start-ts`. Use `--target-ts` for finite replication through a chosen source timestamp. Use
`cli changefeed query`, `pause`, `resume`, or `remove` with the server and changefeed ID to manage a
incremental feed.

### Limiting MySQL replay transactions

The default managed, table-based MySQL sink can commit a resolved range of upstream transactions together.
To make partial progress visible earlier during catch-up, add one or more of these optional ticdc-rs parameters
to the sink URI. For example, use
`mysql://root@127.0.0.1:4001/?max-commit-rows=10000&max-commit-bytes=8388608&max-commit-interval-ms=500`.

| Parameter | What it limits within one table span |
| --- | --- |
| `max-commit-rows` | Source row events before filtering and compaction |
| `max-commit-bytes` | Logical encoded source event bytes before SQL rendering |
| `max-commit-interval-ms` | Difference between physical commit times in the source TSOs, measured from the first included commit. A commit at the interval boundary starts the next range. |

Use positive integers. Setting any of these options replaces both automatic limits below.
The first applicable limit ends
the range at a source commit boundary. One oversized source commit is delivered intact. The interval does
not start a wall-clock timer, and the byte limit cannot guarantee a particular SQL packet or binlog size.
Smaller ranges may increase checkpoint and commit overhead. Use `max-txn-row` separately for SQL statement
batching. These range limits apply to incremental span delivery only. Snapshots, redo, standalone replication
and ordered transaction scheduling keep their existing commit policies.

On the native SQL path, a single span can defer an empty progress request for up to
200 ms after the last acknowledgement. New data remains eligible immediately. Initial
progress, schema barriers, the target timestamp and layout drains bypass this optimization.
The queue keeps the last acknowledged position until the dispatcher replies.

For TiDB, a low-latency single-row delivery or a burst of multiple commits covering
a full table range can keep its session and named lock for the next delivery. The
idle limit is 100 ms and the total hold budget for reuse is 500 ms. A single
multi-row commit releases its lock on return. Reuse requires the same assignment
revision and verification of the connection ID, lock owner and delivery authority.
Eligible spans compare the current target definition inside the transaction against
the last validated source and target pair. A changed definition requires full validation.

With all three options omitted, a managed MySQL sink targets at most 131,072 source rows or
16 MiB of logical events per span delivery, whichever comes first. Smaller resolved ranges can
commit in one transaction. For a single span with at least 65,536 pending rows or 32 MiB of
pending logical events, the first data batch targets 4,096 rows or 8 MiB to make progress
visible sooner. A smaller memory-based byte target also applies to this first batch. Empty
progress updates do not consume this first batch. A restart or routing change can initialize
a new queue. All limits preserve complete commit TSO groups.

The queue applies the span's memory share to every automatic replay window, including the
remaining backlog. It budgets one row per 8 KiB and logical bytes up to 1/64 of that share,
with minimum targets of 8,192 rows and 1 MiB. For example, a 256 MiB share limits replay to
32,768 rows or 4 MiB even when only 100,000 rows remain. When a full automatic window takes
at least two seconds to deliver, the queue halves the regular targets for that span, down
to a quarter of their original size. Delivery in under 750 ms reverses one reduction.
Timing covers the dispatcher request and excludes queueing and acknowledgement processing.
Partial final batches and idle progress updates do not change this estimate.

On MySQL 8 with InnoDB, a local single-table span can run independent INSERT batches on
up to four connections. This requires a complete cache of at least 32,768 inserts, distinct
clustered integer primary keys, and at least 256 MiB of span memory per writer. The dispatcher
checks the source and destination schemas and requires visibility of triggers. Secondary
unique keys, triggers, recovery gaps and mixed DML use the serial path. Writers can execute
SQL concurrently but commit in source timestamp order. The dispatcher only acknowledges the
range after all its commits succeed. Set `worker-count=1` to keep one writer. Setting a
`max-commit-*` option disables both automatic range sizing and concurrent INSERT batches.

After a complete source frame, the event service can publish a higher resolved timestamp immediately.
Managed SQL span writers and broker sinks can wake when the resolved range contains data. They
still wait for the required table and DDL progress before admitting writes. Idle collectors keep
their periodic checks.

When startup latency is high, measure the delay between the first event store input and the first
resolved timestamp covering that input. Check the TiKV CDC interval on the upstream cluster with
`SHOW CONFIG WHERE type='tikv' AND name='cdc.min-ts-interval'`. A shorter interval can reduce the
wait for new resolved timestamps, but also increases the frequency of upstream work. Test on an
isolated cluster and compare TiKV load and replication latency under the same write rate. The
capture leaves upstream settings unchanged.

During large insert-only replays on one physical table, the multi-statement writer can send several
requests on the same connection within a single transaction. While MySQL executes a request, the
writer can decode upcoming rows using up to 4 MiB of its memory budget. For unfiltered local inserts
with exact handles, it can also prepare up to 4 MiB of SQL commands in advance when its transport
budget is at least 16 MiB. It releases decoded rows after rendering each compaction window. For
prefixes of at least 16,384 cached rows, the first request uses a smaller 1 MiB decode budget.
Only complete windows ending at a commit timestamp boundary are sent ahead. A single source
event keeps its original order. If a multi-event insert window needs duplicate or hash collision
handling, the writer leaves the original rows for regular compaction. The regular path also
handles rows that exceed the budget. Splitting requests leaves the commit boundaries unchanged.
Additional round trips can affect throughput on high-latency links.

### Broker and storage sinks

Pass the relevant sink URI when creating the feed. Use a dedicated topic or storage prefix for each feed unless you
have configured a supported shared ownership mode. Kafka and Pulsar must be reachable from the capture, and file
paths are resolved on the capture host.

| Output | Example sink URI |
| --- | --- |
| Kafka Open Protocol | `kafka://127.0.0.1:9092/items?protocol=open-protocol&partition-num=3` |
| Kafka Canal-JSON | `kafka://127.0.0.1:9092/items-canal?protocol=canal-json` |
| Pulsar Canal-JSON | `pulsar://127.0.0.1:6650/items?protocol=canal-json` |
| Local CSV | `file:///absolute/path/to/items-export?protocol=csv` |
| Canal-JSON via the S3 API | `s3://my-bucket/items-export?protocol=canal-json` |
| GCS CSV using physical table IDs | `gcs://my-bucket/items-export?protocol=csv&use-table-id-as-path=true` |
| Azure Blob CSV | `azure://my-container/items-export?protocol=csv` |

The GCS and Azure Blob clients also recognize `gs` and `azblob`. Azure endpoints may include
an account path with a trailing slash. GCS accepts `credentials-file`, `storage-class` and
`predefined-acl`. A custom GCS endpoint such as `https://example.org/storage/v1/` must
support the JSON metadata API and XML object API on the same service. Endpoint configuration
applies to object requests only. OAuth discovery uses its own endpoints. For isolated tests,
`STORAGE_EMULATOR_HOST` selects an unauthenticated loopback IP and port. A conflicting
explicit endpoint is rejected. Use HTTPS for non-loopback GCS endpoints.

The `noop` storage backend
discards output. When `use-table-id-as-path` is enabled, data and schema files are grouped by
physical table ID and database-level DDL is omitted.

Quote sink URIs in the shell, especially when they include `&`. Kafka Confluent Avro also requires the corresponding
schema registry configuration. The `decode-open`, `decode-canal`, `decode-simple`, `decode-avro`, `decode-debezium`,
and `decode-csv` subcommands are available to consumers and test tools. See the decoder options in `ticdc-rs --help`
and the [Python replay drivers](../tests/integration_tests/_utils/workloads/).

`decode-csv` treats a quoted NULL marker as text. Only the bare marker represents SQL NULL.
With quoting disabled it decodes the storage writer's backslash escapes, including escaped delimiters.

## Standalone single-table replication

With no subcommand, the binary follows one logical table and uses environment variables for configuration. Run this
example against a separate SQL target with an absent or empty `test.items` table.

```sh
UPSTREAM='mysql://root@127.0.0.1:4000' \
STATUS='http://127.0.0.1:10080' \
PD='http://127.0.0.1:2379' \
DOWNSTREAM='mysql://root@127.0.0.1:4001/' \
TABLE='test.items' SNAPSHOT=1 \
"$cdc"
```

`SNAPSHOT=1` is the default for a new standalone feed. Use `SNAPSHOT=0` with a preloaded baseline and `START_TS` for
an explicitly selected positive TSO. The same `TABLE` value identifies the feed after restart, even when replication
has followed the table through a rename.

## Capture and replay redo

The example captures a filtered baseline and its subsequent changes into a local directory. Start with an unused
archive path. Stop capture gracefully after it has reached the desired frontier, then inspect and apply the archive.

```sh
archive='file:///absolute/path/to/items-redo'

UPSTREAM='mysql://root@127.0.0.1:4000' \
STATUS='http://127.0.0.1:10080' \
PD='http://127.0.0.1:2379' SNAPSHOT=1 \
"$cdc" redo capture --storage "$archive" --filter 'test.items' --no-apply

"$cdc" redo meta --storage "$archive" --format=json
"$cdc" redo apply --storage "$archive" \
  --sink-uri 'mysql://root@127.0.0.1:4001/'
```

Use an empty replay target for an archive with a baseline or a target with the corresponding preloaded or previously
applied state. A local archive must include its index and data segments when moved. The `nfs://` alias expects a
mounted filesystem. For S3 archives, set the required S3 credentials and use `REDO_CACHE_DIR` or `--tmp-dir` to
place rebuildable cache files. Use `--downstream-uri` with `--follow` to apply new publications continuously or
`--until-ts` to replay through a specific published boundary.

Managed SQL feeds can enable redo in replica TOML with `[consistent]`, `level = "eventual"`, and a `storage` URI.
The Rust managed CLI also accepts `--redo-storage` with the snapshot extension. Redo capture and replay have
separate progress and retention settings. By default the standalone archive retains all logs. Enable
`--retention-seconds` or use `redo gc` only when the remaining archive and downstream baseline can support the
intended recovery point. [Redo CLI](../src/sinks/redo/mod.rs) ·
[Redo recovery design](architecture.md#redo-capture-and-replay)

## Runtime state and resource settings

| Setting | Effect |
| --- | --- |
| `SNAPSHOT_BATCH_SIZE` | Standalone snapshot page size in rows, default 256. Managed snapshots accept `--snapshot-batch-size`. |
| `SORTER_DIR` | Standalone sorter location. The capture data directory holds managed working state by default. |
| `SORTER_MEMORY_QUOTA_BYTES` | Standalone sorter buffering target, default 64 MiB. A server override also bounds individual source subscriptions. |
| `SORTER_DISK_QUOTA_BYTES` | Standalone sorter disk budget, default 10 GiB. A server override also bounds individual source subscriptions. |
| `--sorter-memory-quota-bytes` and `--sorter-disk-quota-bytes` | Managed per-feed sorter settings on the Rust CLI. |
| `--disk-quota-bytes` | Redo capture archive log budget. Local cache, temporary decode files, and metadata can add disk usage. |

### Sorter build feature

Choose the storage backend and SQL ordering mode independently. RocksDB (`sorter-lsm`) is the
default backend. With `--no-default-features`, select either `sorter-btree` (redb) or `sorter-lsm`
explicitly. Add `sorter-txn` to order transactions across tables on either backend.

| Backend | Table ordering | Transaction ordering |
| --- | --- | --- |
| RocksDB | `cargo build --locked --release` | `cargo build --locked --release --features sorter-txn` |
| redb | `cargo build --locked --release --no-default-features --features sorter-btree` | `cargo build --locked --release --no-default-features --features sorter-btree,sorter-txn` |

All captures with the same cluster ID must agree on the ordering mode. Use the same server
command for all builds. Check `node_store.backend` and `node_store.sorter_txn` at
`GET /api/rust/source/subscriptions`.

| Ordering mode | Shared event store | Incremental MySQL and TiDB delivery |
| --- | --- | --- |
| Table (default) | Physical table, then commit TSO | Table dispatchers may commit independently. |
| Transaction (`sorter-txn`) | Commit TSO, then start TSO and DML rank | DML may execute concurrently. Complete transactions commit in ascending commit TSO order per changefeed. |

The build must match the sorter mode of every SQL changefeed in the cluster, including paused feeds.
Transaction mode requires SQL redo disabled and `scheduler.enable-table-across-nodes = false`.
Other sink protocols retain their delivery semantics.

For [ordered SQL transactions](architecture.md#ordered-sql-transactions), use a transactional target.
Use ROW binlogging on MySQL. STATEMENT can reject sink metadata writes with error 1665.
On eligible MySQL 8 targets this mode overlaps independent DML while committing one
transaction at a time in global TSO order. Set `worker-count=1` for serial execution.
For a sufficiently large window of distinct keys and enough sorter memory, the default
MySQL `worker-count=16` allows four transaction dispatchers with up to four SQL connections
each. With `worker-count=8`, each of four dispatchers gets up to two connections.
For a single dispatcher with the same total budget, set `transaction-dispatcher-count=1`
in the ordered SQL sink URI. For example, compare these settings on the same build
with `sorter-txn` enabled on every capture.

```text
mysql://user@host:3306/?worker-count=16&transaction-dispatcher-count=1
mysql://user@host:3306/?worker-count=16&transaction-dispatcher-count=4
```

The dispatcher count accepts 1 through 4. The default is 4. Only 1 enables up to 16
connections in a single dispatcher. Counts 2 through 4 cap each dispatcher at four
connections. Both configurations keep one ordered commit per source transaction.

For all managed feeds, monitor `checkpoint_ts` through `/api/v2/changefeeds/{id}`.
The Coordinator persists acknowledged progress in etcd. Native incremental MySQL and
TiDB changefeeds without redo keep the catalog and pending DDL there too. The downstream
metadata tables are `tidb_cdc.ddl_ts_v1` for enabled DDL tracking and
`tidb_cdc.syncpoint_v1` for enabled syncpoints. No Active-Active progress table is created.
Takeover waits for previous SQL sessions to release their named locks.
Native SQL writers limit their session's idle timeout to 60 seconds, preserving a
shorter server setting. This lets the downstream release locks held by a suspended
capture. A healthy maintainer pings its catalog connection every 20 seconds during
streaming, even when there are no changes. The idle timeout does not interrupt an
active query. A blocked transaction can delay recovery until the downstream lock
wait expires.

If etcd has no catalog for this changefeed generation, the maintainer rebuilds it
from upstream at the later of the configured start timestamp and the confirmed
Coordinator checkpoint. Keep etcd progress and the destination data together when
recovering the feed. After a crash the tail since the last durable checkpoint can
replay in safe mode. Use stable row keys and account for duplicate downstream
binlog events.

#### SQL schema history

Managed incremental MySQL and TiDB feeds without redo start with a snapshot of
their selected tables and views. A pending DDL at T keeps the old schema visible
at T−1. The intent and any downstream identity evidence survive a restart. After
the DDL succeeds, the maintainer publishes the changed table definitions,
dropped table keys and any updated view list at T. Recovery at a retained TSO
reads the last snapshot at or before it and applies subsequent changes through
that TSO. A request below the oldest snapshot reports `ErrSnapshotLostByGC`.

Every 64 completed DDLs the maintainer writes a new snapshot. Rotation keeps the
previous snapshot and all changes needed since then. With the capture option
`debug.schema-store.enable-gc = true` (default `false`), a subsequent DDL can
discard the previous generation earlier when the durable Coordinator checkpoint
covers the new snapshot. Resetting progress or changing table selection creates
a new baseline. Retained schema versions alone do not allow rewinding upstream
data past its GC safe point.

The shared catalog head in PD etcd belongs to one changefeed generation.
Snapshots, changes and DDL intents use compressed records split into chunks of
at most 512 KiB. Each write checks ownership and the previous head revision.
The final head transaction publishes the selected chunks and removes partial
uploads from competing writers at that revision. Allow space in
etcd for two snapshot generations and temporary staging. On an unencrypted
capture, `schema-store/` under the data directory caches verified records by
cluster, keyspace and digest across sorter restarts. A new capture, a missing
cache entry or a checksum failure triggers a read from etcd. Encrypted captures
skip the local cache.

When resuming with an explicit checkpoint, the coordinator stages a compressed
snapshot in PD etcd before updating the changefeed manifest. The 1 MiB manifest
limit still applies to task configuration and the snapshot reference. The
snapshot itself can span multiple 512 KiB chunks. Allow space for the temporary
snapshot alongside the old catalog and the new baseline. A successor can
continue the published reset using its token and checkpoint. Completing,
replacing or removing the plan retires its chunks in the same transaction.
An interrupted upload that did not publish a plan is cleaned up on the next
manifest commit. If staging fails before publication, the coordinator releases
its temporary GC protection. An uncertain manifest commit keeps this protection
until recovery or expiry.

SQL bootstrap reads the catalog head and confirmed coordinator checkpoint to
choose a retry point. If either read fails, recovery retries the lookup. A
missing catalog uses the configured checkpoint override or start timestamp
as the baseline.

A table that has skipped row changes can remain different from the source even
after removing the filter. Selection changes preserve that information for
retained tables. Adding a row filter or enabling BDR also marks newly affected
tables when the selection and target names stay the same.

#### Standalone and redo recovery

Standalone single-table capture stores progress in the upstream PD etcd under
`/tidb/ticdc-rs/standalone/`. Preserve the downstream `tidb_cdc.sink_identity` together
with the restored data. Online redo uses the archive manifest. The static
`tidb_cdc.redo_targets` binding allows offline replay on the same SQL server to inherit
the confirmed archive prefix after GC. Neither identity table stores a TSO.
Offline `redo apply` needs
a writable local archive directory or S3 cache for its `.replay-<archive>-<target>` file.
Keep this file with the corresponding target. Losing the cursor can cause replay
or require a new baseline if the archive has already reclaimed the needed history.

Inspect `/api/rust/dispatchers` on each capture. The `transaction_writer` field identifies
the dispatcher. When present, `transaction_lane_budget` gives the upper bound for this
request, including pool, memory and transaction count limits. Check active transactions
in MySQL to measure actual concurrency.
See [concurrent ordered DML](architecture.md#concurrent-ordered-dml-on-mysql-8)
for the eligibility checks and recovery behavior.
Each new sorter session rebuilds its local cache from the changefeed checkpoint, including after a backend switch.

Each managed capture owns one [event store](architecture.md#capture-local-event-store) in
`<data-dir>/event-store/session-<uuid>`. Standalone runs use isolated sorter directories.
The default `sorter-lsm` backend uses four RocksDB shards with WAL disabled for event data.
Each shard commits its own batch. The capture publishes the batch after all shards succeed. Builds with
`sorter-btree` select redb. Preserve the confirmed checkpoint and required source history.
The capture sizes the event store internally. RocksDB shares a 1 GiB cache across SST blocks
and blobs and uses up to four 64 MiB write buffers per shard (1 GiB total). Integrated BlobDB
uses a 4 KiB threshold on the encoded value, a 64 MiB file target and Snappy compression.
Blob garbage collection runs during compaction, so disk space can be reclaimed after the
corresponding rows have left the live set. The capture's redb backend uses a 128 MiB page
cache. A 32 KiB value with its key and metadata can occupy a 64 KiB leaf. Allow space for
both prewrites and committed events. Queues, connections and other allocations use additional memory.

The native API uses the changefeed's `memory-quota` (default 1 GiB). New managed feeds default to
no sorter disk limit, represented by `disk_quota_bytes = 0` on the Rust API. Existing persisted
limits and explicit per-feed limits remain in effect. There is no aggregate capture disk cap.
Monitor free space in the data directory and allow headroom for compaction and slow readers.
A full filesystem can affect all feeds on that capture.

Inspect `GET /api/rust/source/subscriptions` on each capture. The `node_store` object reports
`backend`, `db_count`, `active_namespaces`, `live_bytes` and cumulative `local_dispatches`.
`live_bytes` accounts for the full encoded entries before engine compression, including
values that RocksDB moves into blobs. The legacy `spill_bytes` field stays at zero.
Several namespaces can occupy the same database. The cumulative
`local_source_rows` and `local_source_bytes` count references admitted by each local reader.
Two feeds borrowing 100 rows each add 200 to the row counter. The node charges the raw data once.
Feed pending counters include borrowed rows, while per-feed disk usage covers its private storage.

Check `items[].local_reader` and group subscriptions by `shared_subscription_id` to confirm reuse.
When a downstream stalls, `shared_producers[].pinned_intervals` shows how many local intervals still
protect raw data from reclamation. Check each subscriber's progress when investigating disk growth.
Setting `enable-data-sharing = false`
in the server's `[debug.event-store]` section disables upstream subscription sharing. The capture
continues to share its event store and can still dispatch local SQL reads directly.

Keep the SQL metadata schema and any required redo archive when restarting or moving a workload. For managed
failover the manifest can be recovered from PD's etcd. The local sorter and remote redo cache have different
lifetimes from these durable records. Once PD has discarded history needed by the checkpoint, establish a new valid
baseline. [Persistent state and recovery](architecture.md#persistent-state-and-recovery)

## Integration tests

The local Classic suite uses a Rust executable built from this checkout, Python workloads and consumers, and
a bundle of local database and broker services. The runner retains receipts and logs and compacts rebuildable data
after verified passes. [Local integration setup](../tests/integration_tests/README.md)

```sh
make verify-integration
python3 -B tests/scenarios/run.py integration-resource-test.py
```
