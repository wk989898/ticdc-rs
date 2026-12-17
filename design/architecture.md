# Architecture

ticdc-rs is a single Rust executable built on Tokio. It connects to TiDB and PD for timestamps and metadata,
consumes real TiKV CDC streams over gRPC, and delivers changes to independently configured sinks. The executable has
three replication modes.

| Mode | Entry point | Replication scope and progress |
| --- | --- | --- |
| Managed | `ticdc-rs server` with `ticdc-rs cli changefeed …` or HTTP | Named changefeeds, including multi-table filters. PD's etcd holds the control-plane state. The sink path stores durable delivery progress. |
| Standalone | `ticdc-rs` with environment variables | One logical table. The sink path stores snapshot and delivery progress. The configured table name remains the feed's identity across a rename. |
| Redo | `ticdc-rs redo capture` and `ticdc-rs redo apply`, or a managed feed with redo enabled | One table or a filtered catalog. Capture publishes an archive frontier. SQL replay records its own delivery checkpoint. |

Classic is the default kernel and the local integration target. The `nextgen` Cargo feature selects the Next
Generation kernel and its keyspace-aware source and metadata paths at build time.
[Process entry point](../src/main.rs) · [Kernel selection](../src/compat/kernel.rs)

## System layout

```mermaid
flowchart LR
    Client["CLI or HTTP client"] --> Capture["Capture process"]
    Capture <-->|"leases, assignments, and manifest"| PD["PD and etcd"]
    TiDB["TiDB SQL and status"] --> Read["Snapshot and source reader"]
    PD -->|"TSO, Region leaders, and GC protection"| Read
    TiKV["TiKV EventFeedV2"] --> Read
    Capture --> Read
    Read --> Sort["Transaction matching and disk sorter"]
    Sort --> Catalog["Catalog, schema history, and DDL barriers"]
    Catalog --> SQL["MySQL or TiDB"]
    Catalog --> MQ["Kafka or Pulsar"]
    Catalog --> Storage["File or S3 data sink"]
    Catalog --> Redo["Redo archive"]
    Redo --> Apply["SQL replay"]
    Apply --> SQL
```

A capture process can take part in election, run feed maintainers, serve source ranges to peers, and execute sink
dispatchers. A **maintainer** runs a feed's replication engine and coordinates its progress. A **dispatcher**
executes assigned table or range work. Standalone mode uses the replication engine directly without the managed
election and placement service. [Server](../src/control/server/mod.rs) · [Maintainer](../src/control/server/maintainer.rs) ·
[Dispatcher](../src/control/dispatcher/mod.rs)

## Control plane and ownership

- **Admission and API.** The server exposes changefeed endpoints under `/api/v2` and Rust extensions under
  `/api/rust`. Native-style create requests validate the source tables, timestamps, replication options, and sink
  before admitting a feed. Rust extensions add capabilities such as snapshot-first managed creation and inspection
  of source and replay spans. [Native admission](../src/control/native_create.rs) ·
  [CLI request handling](../src/control/server/changefeed_cli.rs)
- **Coordinator election.** Captures register under etcd leases. An eligible capture becomes the coordinator, owns
  the feed manifest, and publishes assignments. Manifest writes compare the owner and expected revision in the same
  etcd transaction. After committing the manifest, the server writes a local `changefeeds.json` cache. On takeover
  or an ambiguous write, etcd is the authoritative readback. [Capture lease and authority](../src/capture/presence/mod.rs) ·
  [Server manifest handling](../src/control/server/mod.rs)
- **Feed and table placement.** The coordinator can place complete feed engines on different captures. Eligible
  source tables or Regions and delivery work can run on other captures. Operators use revisioned assignments and
  drain barriers when stopping or moving work. SQL write paths can fence stale sessions before a replacement
  continues, while broker and storage paths use their own ownership and delivery checks. A change of coordinator,
  maintainer, or dispatcher can occur independently. [Placement and lifecycle](../src/control/server/maintainer.rs) ·
  [Table routing](../src/control/dispatcher/routing.rs) · [SQL session fencing](../src/sinks/sql/sql_session/mod.rs)
  A SQL feed containing a partitioned table with a global unique key uses one ordered
  writer. Its source ranges can still be collected in parallel.
- **Feed lifecycle.** Pause and remove record their intent before draining or fencing the feed. Draining and
  delivery cleanup can run while the coordinator serves other feeds. Resume uses the persisted feed identity
  and progress. An explicit checkpoint reset also records a new token so the coordinator publishes progress
  for that reset even when it revisits the same timestamp. A finite
  `target_ts` allows a feed to finish after delivery reaches the requested boundary.
  [Coordinator lifecycle](../src/control/server/lifecycle.rs) · [Maintainer lifecycle](../src/control/server/maintainer/lifecycle.rs)

Captures in the same managed cluster use the same CDC cluster ID and source identity with separate local data
directories. Their advertised addresses must be reachable by peers. Changing a sink or resetting progress has
compatibility checks because previous data, routing, and checkpoint state can be bound to the original
configuration. [Server options](../src/control/server_options/mod.rs) · [Sink binding](../src/config/config_binding.rs)

## Source, snapshot, and transaction ordering

1. **Bind the source and select a start timestamp.** PD provides a timestamp oracle (TSO), Region locations, cluster
   identity, and service GC protection. TiDB supplies SQL snapshot reads and schema-related discovery. The feed uses
   source metadata from the selected TSO when building its baseline. Future timestamps and timestamps that have
   fallen behind the GC safe point are rejected. [Source reader](../src/capture/source/mod.rs) ·
   [Source identity](../src/capture/source_endpoints/mod.rs) · [Catalog](../src/schema/catalog/mod.rs)
2. **Build the historical baseline when requested.** Snapshot readers scan at one fixed TSO in bounded pages. For
   SQL delivery, the rows and the resume cursor commit together. A restart continues with the same baseline TSO and
   cursor. A native-style incremental create instead expects the relevant downstream schema and data at the start
   TSO. When a sink requests physical row keys, a Classic source without cluster TLS uses the TiKV Rust client's
   transactional snapshot API. The direct TiKV scanner handles TLS and keyspace-aware physical snapshots. The
   metadata scanner keeps its own lock handling. [Snapshot reader](../src/capture/snapshot/mod.rs) ·
   [Catalog snapshot orchestration](../src/schema/catalog/mod.rs) · [Physical snapshot reader](../src/capture/metadata.rs)
3. **Subscribe to data and DDL ranges.** The source reader follows PD's key ranges and Region leaders, multiplexes
   subscriptions on TiKV store connections, and captures completed DDL jobs from `mysql.tidb_ddl_job` alongside user
   data. On splits, merges, leader changes, or disconnects, it re-establishes affected subscriptions from a safe
   recovery frontier. Distributed source workers can stream subscribed data to the maintainer. The source reader
   owns the TiKV `EventFeedV2` subscription and recovery state. [Region and store handling](../src/capture/source/mod.rs) ·
   [Remote source ranges](../src/capture/source/remote.rs)
4. **Reconstruct committed events.** The pipeline matches prewrite and commit records, handles rollback and
   initialization, and orders assembled records by commit TSO. Data and DDL ranges contribute to the resolved
   frontier. A Region must finish initialization before its resolved reports can advance progress. The sorter
   buffers unsettled transaction state and committed events in a local key-value store. The default `sorter-lsm`
   feature uses RocksDB. The `sorter-btree` feature selects redb. Atomic write batches
   update event, delivery-order, and physical-range indexes together. Readers use a consistent snapshot of those indexes.
   [Transaction pipeline](../src/capture/pipeline.rs) · [Disk sorter](../src/capture/sorter/mod.rs) · [Sorter storage](../src/capture/sorter/storage/mod.rs)
5. **Resolve the schema before delivery.** The catalog applies table filters and tracks logical tables, physical
   IDs, partitions, and schema versions. DDL is an ordering barrier. Earlier row work must reach the required
   boundary, and later rows are decoded and delivered using the new schema. Row codec decoding also supplies typed
   values and before-images used by sink filtering, generated keys, and updates.
   [Catalog and schema history](../src/schema/catalog/mod.rs) · [DDL execution](../src/schema/ddl/mod.rs) · [Row codec](../src/model/codec/mod.rs)

The **resolved TSO** describes the source prefix available for processing once all relevant ranges have reported
sufficient progress. The **delivery checkpoint** describes the prefix the sink has durably completed. They can
differ while a snapshot, DDL, retry, or downstream operation is in progress. A restart uses durable progress and any
validated recovery state, and can rescan TiKV while the required MVCC history remains protected.
[Pipeline](../src/capture/pipeline.rs) · [Source resume](../src/capture/source/resume.rs)

### SQL batching

The default SQL sink can compact successive changes to a handle across source transactions.
For prefix keys, text handles without exact byte equality, or tables with DML filters, the
writer keeps event boundaries. Collation folding can alias distinct rows, and filtering an
intermediate change can leave consecutive inserts or deletes. Rows within an event can still
share statements. The writer plans the required DELETE, UPDATE and INSERT scans after filtering,
including any deferred replacements for key changes.

Explicit `safe-mode=true` applies grouped updates as DELETE followed by REPLACE, even
for a single transaction. This restores missing target rows. Automatic retry and startup
protection retain the existing grouped UPDATE policy.

Parallel writers share a table dependency when there is no stable handle or a unique
index cannot be compared exactly from the row images. Virtual unique values are absent
from those images. The writer preserves transaction boundaries for such tables and
releases old keys before writing replacements, after evaluating the event filters.

### Ordered SQL transactions

Set `[sink] transaction-atomicity = "ordered"` in a new native changefeed's TOML, set
`replica_config.sink.transaction_atomicity` to `"ordered"` in the v2 API, or use
`transaction-atomicity=ordered` in the sink URI. URI settings take precedence. Use MySQL or TiDB
with transactional tables, redo disabled and `scheduler.enable-table-across-nodes = false`.
Changing this mode requires a new feed because independent writers may have committed partial
transactions beyond an existing checkpoint.

The maintainer waits for the minimum resolved TSO across all subscribed ranges. It scans the
sorter metadata in commit order and verifies that each commit TSO has one start TSO. One RPC
carries up to 256 complete transactions already available at that frontier. The byte budget
is the smaller of the sorter page budget and one eighth of the disk quota. A single oversized
transaction travels alone in paged frames. A DDL job ends the preceding window.

An ordered source publishes a newly resolved range as soon as it finishes the received
frame, including progress on idle tables. The maintainer wakes immediately when that
progress makes a complete transaction available. Periodic polling still runs maintenance
and publishes idle checkpoints. TiKV's CDC timestamp interval and the slowest subscribed
range can both affect end-to-end latency.

The first table selects the executor for the whole window. The dispatcher reuses its assignment
when the target, routing revisions and work configuration still match. It verifies the complete
request before writing and uses one SQL session to commit each source transaction separately,
including its feed checkpoint. The maintainer retires source rows only after the window is
acknowledged. If delivery stops mid-window, recovery resumes from the last durable SQL checkpoint.
A global unique key or an exact syncpoint boundary can require the maintainer to perform the
same serial writes locally.

Before the first SQL write, the executor compares a SHA-256 digest of the received row
identities with the maintainer's independent scan of sorter metadata. This detects missing
rows and missing transactions even when the last commit TSO matches. The digest covers
commit and start TSOs, table IDs, operations and row keys. It excludes column values.

An ordered executor locks the root checkpoint and reads the SHA-256 digest of its stored
catalog for each commit. The first commit, a changed digest, or a missing digest requires
a full JSON comparison under the same lock. The executor reuses the list of child checkpoint
keys within the window and updates all of them in the DML transaction. It also checks for
pending syncpoints and span progress before skipping empty cleanup operations.

For multi-transaction windows on MySQL 8, the writer can reuse a successful target schema
check within the same window. Each transaction takes a metadata lock on the target and
compares a fresh `SHOW CREATE TABLE` digest before reuse. A changed definition triggers
full validation. Retries, pending DDL, BDR, checkpoint overrides and TiDB targets use
the full validation path. No schema cache survives the window.

The executor retains its empty sorter and pooled SQL session between windows. Reuse checks
the current authority, executor registration lease and SQL ownership. Lease expiry invalidates
the assignment monitor even if the TCP connection stays open. A failed or cancelled delivery
discards its sorter.

Upgrade all captures before enabling this mode. Ordered feeds carry an explicit marker in
the shared manifest and the maintainer assignment. A binary that predates this marker will
reject the whole manifest, including paused feeds. Remove ordered feeds before a downgrade.
Ordinary feeds keep their existing wire format.

The guarantee covers incremental DML selected by one changefeed. The source provides row changes
and commit order, so the order of individual SQL statements inside a transaction can differ.
Statement batching and sorter pages preserve the transaction boundary. A slow transaction blocks
later commits even with multiple SQL workers. If distinct start TSOs share a commit TSO, delivery
stops before that group because the durable checkpoint has only commit-TSO precision.

## Sink progress contracts

| Path | What permits progress to advance |
| --- | --- |
| MySQL and TiDB | The SQL transaction commits its row changes and progress record or receipt. Parallel delivery advances the feed checkpoint over the contiguous durable prefix. Schema changes that implicitly commit use a persistent DDL intent and verify the target state when resuming. |
| Kafka and Pulsar | The broker acknowledges records and any configured partition watermarks required for the delivery boundary. The worker then records progress in the SQL metadata registry. An acknowledgement followed by a crash before the registry commit can cause replay. Consumers should account for duplicates across that boundary. |
| File and S3-compatible data storage | The sink publishes schema and data files, advances the corresponding file index, and publishes the metadata watermark in order. SQL delivery progress follows the published storage boundary. |
| Redo | Capture advances its archive frontier after completing archive publication. SQL replay separately advances its checkpoint after applying and committing the eligible records. |
| Blackhole | The managed capture path tracks progress without writing replicated table data. |

[SQL delivery and receipts](../src/sinks/sql/sql_writer/mod.rs) · [MQ delivery](../src/sinks/mq/mq_stream/mod.rs) ·
[Storage sink](../src/sinks/object_storage/storage/mod.rs) · [Redo archive](../src/sinks/redo/archive.rs) · [Blackhole](../src/sinks/blackhole.rs)

SQL replication normally uses a primary key or an eligible unique handle. Explicit force replication enables
supported keyless-table paths with their own row-matching semantics. Generated expressions must be supported by the
target. Kafka and Pulsar share routing and encoding decisions with protocol-specific transport. Broker partition and
schema-registry configuration, table filters, and route options determine what consumers receive.
[Table eligibility](../src/schema/table_verifier.rs) · [SQL predicates](../src/sinks/sql/sql_transport/mod.rs) ·
[MQ routing](../src/sinks/mq/mq_route/mod.rs)

## Persistent state and recovery

| Location | Contents and recovery role |
| --- | --- |
| PD and etcd | Capture membership and leases, coordinator ownership, the authoritative managed feed manifest, placement revisions, and GC protection. |
| SQL schema `tidb_cdc` | Snapshot cursors, delivery checkpoints, schema history, pending DDL, table reservations, sink bindings, and SQL receipts. Broker and storage feeds use SQL for their progress registry. Redo apply stores archive-specific delivery progress here. |
| Capture data directory | Capture-local identity and runtime files, a cache of managed feed state, and local working state. Keep a separate directory per capture. |
| Sorter directory | Per-feed transaction assembly and ordering state. A live managed path may retain a validated raw prefix. The durable delivery boundary and protected source history allow rebuilding the sorter. |
| Local redo directory or S3 archive | Published redo records, indexes, and archive metadata. Keep the complete local archive, including `archive.sqlite` where present. S3 has a durable publication record and a rebuildable local cache. |

[Server state](../src/control/server/mod.rs) · [SQL metadata initialization](../src/control/worker/mod.rs) · [Sorter](../src/capture/sorter/mod.rs) ·
[Redo remote publication](../src/sinks/redo/remote.rs)

Recovery behavior follows the kind of state that was committed. A snapshot restarts at its recorded cursor. An
incremental worker starts from the durable SQL checkpoint or explicitly selected recovery boundary. A DDL worker can
inspect the target and finish its persisted intent after an implicit commit. A replacement capture obtains a new
assignment and fences or drains older work before reusing protected state. A feed whose required source history has
expired needs a new valid baseline.

## Redo capture and replay

Redo decouples source capture from SQL apply. Capture stores native-format row and DDL records and keeps an archive
index for Rust-managed publication. For a local archive, the writer syncs segment data and publishes its index and
metadata before exposing the new resolved position. For S3, readers use the conditionally published remote catalog,
and writers use ownership checks and immutable objects to publish a consistent prefix.
[Capture](../src/sinks/redo/capture.rs) · [Local archive](../src/sinks/redo/archive.rs) ·
[Remote archive](../src/sinks/redo/remote.rs)

The applier validates published segments and replays only up to the available frontier or caller-selected TSO. It
uses SQL transactions and DDL intents to record delivery. It can run with TiDB, PD, and TiKV unavailable. When a
snapshot is included, replay waits for publication of the complete baseline. Retention and manual GC respect the
durable delivery boundary. After archive reclamation, replay also needs a baseline at the retained boundary.
[Apply](../src/sinks/redo/apply.rs) · [Retention](../src/sinks/redo/retirement.rs)

## Configuration, resource limits, and compatibility

- **Network boundaries.** A capture needs network access to the source SQL and status endpoints, PD and the
  advertised TiKV addresses, peer captures in a multi-node deployment, and its sinks. Server TLS and optional client
  authentication are implemented separately from sink transport configuration.
  [Server options](../src/control/server_options/mod.rs) · [TLS](../src/runtime/tls/mod.rs) · [API authentication](../src/control/api_auth.rs)
- **Resource bounds.** The sorter has per-feed memory and disk settings and uses bounded work queues. The memory
  setting is a buffering target with allowances for individual large frames or rows. Process memory, SQL sessions,
  redo storage, and cache files have separate costs. [Sorter limits](../src/capture/sorter/mod.rs) ·
  [Operations guide](operations.md#runtime-state-and-resource-settings)
- **Compatibility surface.** Protocol, CLI, and API behavior are tested with local fixtures and Classic clusters. Accepted options vary by source, downstream engine, protocol, and sink.
  Examples of current boundaries include SQL or redo partition exchanges requiring both sides in the feed and
  cross-engine restrictions on some KEY partition operations. Inspect feature-specific tests before relying on an
  uncommon configuration. [Pinned fixtures](../tests/fixtures/) · [Partition handling](../src/schema/partition.rs) ·
  [Partition exchange](../src/schema/exchange.rs)
- **Test implementation.** Rust unit tests cover protocol and runtime behavior. Python integration tests run real
  clusters and use Rust decoders for protocol replay. The Classic inventory tracks sink-specific coverage.
  [Integration test setup](operations.md#integration-tests)
