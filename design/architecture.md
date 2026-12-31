# Architecture

ticdc-rs is a single Rust executable built on Tokio. It connects to TiDB and PD for timestamps and metadata,
consumes real TiKV CDC streams over gRPC, and delivers changes to independently configured sinks. The executable has
three replication modes.

| Mode | Entry point | Replication scope and progress |
| --- | --- | --- |
| Managed | `ticdc-rs server` with `ticdc-rs cli changefeed …` or HTTP | Named changefeeds, including multi-table filters. PD's etcd holds the control-plane state. The Coordinator persists confirmed sink progress in etcd. |
| Standalone | `ticdc-rs` with environment variables | One logical table. SQL stores the snapshot cursor. PD's etcd stores incremental progress. The configured table name remains the feed's identity across a rename. |
| Redo | `ticdc-rs redo capture` and `ticdc-rs redo apply`, or a managed feed with redo enabled | One table or a filtered catalog. Capture publishes an archive frontier. The archive manifest or an offline cursor records replay progress. |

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
- **Capture write admission.** The [write gate](../src/control/server/write_lease.rs) requires both a
  coordinator grant (500 ms heartbeat) and confirmation of the registered etcd session (1 s TTL probe).
  Deadlines start at request send time and last at most 5 s. The etcd proof reserves 1 s of the remaining
  TTL. An expired proof blocks new admissions until renewal. Confirmed session loss permanently fences the
  capture. The Rust protocol requires both proofs on every node.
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
directories. Their advertised addresses must be reachable by peers. Before changing a sink or resetting progress,
the server checks whether existing data, routing, or checkpoints depend on the original configuration.
[Server options](../src/control/server_options/mod.rs) · [Sink binding](../src/config/config_binding.rs)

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
   stores committed events and initialization state in a local key-value store. During initialization and live
   capture, the matcher holds prewrites in memory up to one sixteenth of the sorter memory quota, capped
   at 8 MiB. It tracks the highest spilled start TSO and Region-prefixed key so ordered spills can append
   directly. A possible replay of a spill can require the stored generation and row images. Commits read
   spilled values back from the local store. Rollback, commit and Region restart remove matching in-memory
   entries. The default `sorter-lsm`
   feature uses RocksDB. The `sorter-btree` feature selects redb. Each committed event occupies one primary entry.
   Readers use one consistent snapshot across all input ranges.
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

### Capture-local event store

Each managed capture opens one event store under `<data-dir>/event-store/session-<uuid>`.
With RocksDB, the store opens four databases in `rocksdb/0000` through `rocksdb/0003`.
Each has a write queue and two workers. As in TiCDC's EventStore, the shard is
`SeaHash(little-endian physical table ID || comparable span start) % 4`.
A whole table uses the comparable record prefix. The NextGen hash includes the transactional
keyspace prefix in the encoded start key. A writer keeps its original routing
when it reuses buffered rows across a reconnect. The redb backend uses one database.

The sorter writes a complete encoded record to the selected backend, after any
configured compression and encryption. RocksDB uses integrated BlobDB for the
capture and standalone sorters. During flush or compaction, it stores values
of at least 4 KiB in blob files and keeps their indexes in SSTs. The durable
schema store keeps its original layout. redb stores the same complete records
in its copy-on-write B+ tree and manages oversized leaf pages itself.

A writer submits one batch to each affected shard and waits for every result. Readers
take the shard snapshots together under the publication locks of the namespaces they
read, including borrowed sources. Scans merge the ordered shard iterators before applying
pending edits. A failed write makes that namespace unavailable for new reads and writes.
Existing snapshots stay valid. Recovery uses a new namespace and the confirmed checkpoint.

Source producers, maintainers and dispatcher staging areas lease separate eight-byte key prefixes.
The storage layer scopes point reads, scans, writes and range deletion to the lease. The last reader
releases the prefix. A restart opens a new session and recovers from confirmed progress.

A producer stores each committed event once for all its subscribers. The upstream,
keyspace, before-image requirements, loop filter and sorter settings must agree. The producer's
physical ranges must cover the request and its retained interval must include the requested start TSO.
Nonuniform recovery positions use a private producer. The capture fixes one index layout when
it opens its event store. All namespaces and their readers inherit that layout, regardless of
which changefeed subscribes first. Transaction-mode range probes filter raw keys within the commit window.

For a local subscription, the capture verifies a single-use offer bound to the subscription. It sends
a sequenced marker for each nonempty resolved interval. Each feed reads the producer's records
with independent range and time cursors. It merges these with any private rows from peers in commit
order. The collector admits the interval and its watermark together, so a dropped marker forces
replay. Schema barriers, delivery decisions, commit sequencing and durable progress belong to the feed.

Publication may run ahead of downstream commits. The producer retains data through the slowest
published cursor, subject to the oldest interval still referenced by any queue, feed or SQL reader.
Partial acknowledgements advance only the covered range. Reconnecting readers can reuse a proven
prefix up to the common frontier. A missing proof forces a rescan from confirmed progress.

For same-capture SQL DML, the maintainer offers a single-use reader bound to the assignment header.
The dispatcher reads the selected resolved rows directly and stores its delivery decisions separately.
The normal assignment checks and commit permits still apply. Remote subscriptions and remote
dispatchers transfer row frames and stage data in the receiving capture's database.

[Storage leases](../src/capture/sorter/storage/database.rs) · [Subscription reuse](../src/capture/source/remote/sharing.rs) · [Source readers](../src/capture/sorter/inputs.rs) · [SQL readers](../src/control/dispatcher/local.rs)

### SQL batching

The default SQL sink can compact successive changes to a handle across source transactions.
For prefix keys, text handles without exact byte equality, or tables with DML filters, the
writer keeps event boundaries. Collation folding can alias distinct rows, and filtering an
intermediate change can leave consecutive inserts or deletes. Rows within an event can still
share statements. The writer plans the required DELETE, UPDATE and INSERT scans after filtering,
including any deferred replacements for key changes.
The compaction planner keeps accepted rows and their filtering decisions for up to one
sixteenth of the sorter memory quota. If the plan exceeds that limit, the writer
reads the rows and persisted decisions from the sorter during execution.

Explicit `safe-mode=true` applies grouped updates as DELETE followed by REPLACE, even
for a single transaction. This restores missing target rows. Automatic retry and startup
protection retain the existing grouped UPDATE policy.

Parallel writers share a table dependency when there is no stable handle or a unique
index cannot be compared exactly from the row images. Virtual unique values are absent
from those images. The writer preserves transaction boundaries for such tables and
releases old keys before writing replacements, after evaluating the event filters.

### Ordered SQL transactions

Build with [`--features sorter-txn`](operations.md#sorter-build-feature) to select the event-store
layout and SQL dispatch policy together. Table mode groups entries by physical table and lets
independent table writers advance separately. Transaction mode orders incremental MySQL and
TiDB commits across all selected tables within each changefeed. Separate changefeeds retain
their own commit frontiers. Non-SQL sinks keep their delivery protocols.

Use transactional target tables, redo disabled and `scheduler.enable-table-across-nodes = false`.
A table writer can commit part of a source transaction beyond the confirmed checkpoint.
The server therefore checks the persisted mode before recovering SQL feeds.

The maintainer waits for the minimum resolved TSO across all subscribed ranges. It scans the
event keys in commit order and verifies that each commit TSO has one start TSO. One window
covers up to 256 complete transactions already available at that frontier. The sorter page budget
bounds the window size. A configured disk quota also caps it at one eighth of that quota. A single oversized
transaction travels alone in paged frames. A DDL job ends the preceding window.

An ordered source publishes a newly resolved range as soon as it finishes the received
frame, including progress on idle tables. The maintainer wakes immediately when that
progress makes a complete transaction available. Periodic polling still runs maintenance
and publishes idle checkpoints. TiKV's CDC timestamp interval and the slowest subscribed
range can both affect end-to-end latency.

Each stored event has an eight-byte writer namespace, a one-byte event tag and one
of the following key suffixes. Integers use big-endian encoding. `K` is the full
TiKV record key, `C` the commit TSO, `S` the start TSO and `op` the rank of
the operation (delete, update, insert). The value begins with the eight-byte
logical length, followed by the encoded event including both row images.

| Build | Physical key suffix | Iterator bounds |
| --- | --- | --- |
| Default | `physical_table_id / C / S / op / K` | One table and commit window |
| `sorter-txn` | `C / S / op / K` | One commit window across tables |

The default build follows TiCDC Event Store's table-first order. A writer can
cover multiple physical tables. A directory of physical IDs lets a reader open
one time range per table and merge the results when it needs a global frontier.
A dispatcher with a narrower span opens the relevant table range and checks
the raw keys against its span. Resolved windows can cross commit boundaries
within the page budget of 256 rows and the configured byte limit. A single
oversized row can occupy a page by itself. Resuming the merge skips earlier
tables only at the cursor's commit. Later commits still include those tables. The
transaction build takes the physical table ID from `K` for routing. Within the
same transaction the operation rank precedes the raw key across all tables.
A reader can resume after an exact physical key inside a large transaction.

The writer appends new commits and increasing record keys directly to the
write batch. It tracks the highest commit per table and the first unused key
after an ordered run. This path requires no storage reads. The RocksDB sorter
has no Bloom filter. On out-of-order input or replay, a bounded range scan
merges stored headers with pending writes across start TSOs and operation
ranks. The resulting window of exact keys and lengths is limited to one
sixteenth of the sorter memory quota, capped at 8 MiB. This lets the writer
replace a replayed row or reject a duplicate dispatcher row by `(C, K)`.
Retirement invalidates affected windows and a rejected frame discards its
windows. A replay with a saved delivery decision also compares the row images.

For timestamp, count and size scans, the sorter copies only the length header.
The engine can still fetch the full value to provide that header. Delivery
decisions are stored only when needed and belong to the consuming writer.
Pending two-phase commit records have their own indexes.
The Rust encoding, namespace leases and shared event store
are private to a capture session.

[Event keys and ranges](../src/capture/sorter/events.rs) · [Reader merge](../src/capture/sorter/inputs.rs)

The maintainer divides each window into contiguous ranges of complete transactions.
It rotates through up to four dispatchers across schedulable captures, limited by
`transaction-dispatcher-count`, `worker-count` and the sorter quotas. Each dispatcher needs at least 1 MiB of memory
and disk budget. Table placement hints do not select these dispatchers. They receive
and stage their ranges concurrently. When each integer record key belongs to just one
range, the maintainer can send a prepare marker listing all physical tables and the SQL
connection budget for each range. This allows uncommitted DML after digest verification.
A range receives its terminal frame only after the preceding range acknowledges success.
Commit permission requires both the terminal frame and EOF. A truncated stream cancels
outstanding work. Receivers predating the marker reject it as invalid row data.
A burst of up to four transactions stays on one dispatcher so its SQL connections can
execute independent DML concurrently. Larger windows reserve at least two transactions
per range when splitting.

In both modes each executor verifies the complete row set before writing and commits
each source transaction separately in global commit TSO order. The maintainer acknowledges
only a contiguous prefix of successful ranges. Empty resolved intervals can advance the
frontier without opening a SQL transaction. A global unique key or an exact syncpoint
boundary can require the maintainer to perform serial writes locally.

The Coordinator periodically persists progress to etcd. Native incremental SQL changefeeds
without redo also store their catalog and pending DDL in etcd, keyed by changefeed generation.
Before applying DDL at T, the maintainer saves the old catalog at T−1 with the DDL intent.
After successful execution it publishes the new catalog at T. On takeover the maintainer
drains earlier SQL sessions using named locks and resumes from the later of the catalog
boundary and the confirmed Coordinator checkpoint for the same generation. Source GC
protection covers the replay interval even if publication stalls.

This gives at-least-once delivery. A crash or lost acknowledgement can replay a committed
suffix, including the first transactions in a partially completed window. Startup safe
mode handles replay for tables with stable keys. The downstream binlog can contain
duplicates and earlier source TSOs after recovery. Consumers must account for replay,
including any non-idempotent trigger side effects.

Before the first SQL write, the executor compares a SHA-256 digest of the received row
identities with the maintainer's independent scan of event keys. This detects missing
rows and missing transactions even when the last commit TSO matches. The digest covers
commit and start TSOs, table IDs, operations and row keys. It excludes column values.

The dispatcher validates the stored catalog and rejects a request behind an existing
SQL barrier. The maintainer waits for the preceding DML prefix before starting DDL.

For multi-transaction windows on MySQL 8, the writer can reuse a successful target schema
check within the same window. Each transaction takes a metadata lock on the target and
compares a fresh `SHOW CREATE TABLE` digest before reuse. A changed definition triggers
full validation. Retries, pending DDL, BDR, checkpoint overrides and TiDB targets use
the full validation path. No schema cache survives the window.

With `sorter-txn`, eligible MySQL 8 windows check for unfinished DDL jobs and adoptions
before parallel execution. Either condition requires serial validation and DDL refresh.
When multi-statement execution is enabled, up to eight physical
tables can share one metadata probe request. Parallel workers append a trigger
count to the same request, after the metadata locks and definition checks. A worker
can reuse the SQL text for the same set of tables. Every transaction must obtain
fresh locks, matching definitions and a zero trigger count before issuing DML.
Before COMMIT, managed DML checks the capture gate and the local assignment again. The maintainer and
dispatcher monitors revalidate their exact etcd comparisons every 500 ms. A successful comparison is reusable
by that assignment's SQL lanes for at most the 2 s RPC deadline measured from request start. New bindings,
expired proofs and unmonitored callers require a remote check. A failed check invalidates all lanes sharing
that authority. DDL and handoff retain explicit remote checks. Closing the gate cannot recall an in-flight
COMMIT, so a replacement still has to drain or fence previous sessions.

### Concurrent ordered DML on MySQL 8

With `sorter-txn`, the sink URI option `transaction-dispatcher-count` sets the maximum
number of transaction dispatchers (1 to 4, default 4). In multi-dispatcher mode each
dispatcher uses up to four fenced InnoDB connections. For overlapping ranges, the
maintainer divides the SQL worker budget evenly, reserving at least two workers per
dispatcher.

Setting the count to 1 assigns the whole window to writer 0. This dispatcher owns the
entire dependency index and can use up to 16 SQL workers. It consumes the complete
stream and verifies its digest before starting DML. All workers share one local ordered
commit gate. No cross-range prepare marker or acknowledgement is needed. The SQL role
number remains `writer + 4 * lane` in both modes so recovery can fence every connection.

In both modes the data pool reserves an extra slot for statement preparation. Concurrency
is also bounded by `worker-count`, available receiver memory (1 MiB per worker) and the
number of transactions. Only an explicit dispatcher count of 1 enables the wider schedule.

When ranges can overlap, the maintainer tracks up to eight physical tables and at most
65,536 keys, capped at one key per 2 KiB of sorter memory. The maintainer records the
earliest conflicting predecessor for each transaction and checks the proposed
range boundaries. A repeated key crossing a boundary, unsupported encoding or an
exceeded limit disables overlap between ranges for this window. Repeated keys
within one range remain eligible for dependency scheduling. The receiver indexes
every raw row by its physical table and integer handle. A transaction
waits for the latest earlier transaction touching any of its keys to commit before starting
DML. A primary key move covers both its old and new keys. The sorter stores the delivery
decisions before concurrent readers start.

The dispatcher runs the primary worker inline and gives each additional worker its own
Tokio task and fenced connection. A worker waits only for the commit that resolves its
key dependencies, then for its immediate predecessor at the commit gate. Completed steps
remain visible to late waiters. The workers share an immutable table index.
A local receiver keeps decoded rows for a prefix of complete transactions.
After digest verification it persists filtering decisions in groups of up to
256 rows. SQL execution retains each original transaction boundary. The receiver
budgets up to one eighth of its sorter memory, capped at 8 MiB per range, for
rows and decisions. If a transaction exceeds the page or memory limit, the
receiver discards its partial page and reads the entire remaining suffix from
the pinned sorter. A remote receiver plans from its local copy of the events.

This path requires multi-statement execution, transactional tables with a clustered integer
primary key at the source, matching target schemas, case-sensitive table names and visibility
of triggers. The writer checks for a direct global TRIGGER grant and disabled partial revokes.
Use ROW binlogging on MySQL. STATEMENT binlogging can fail with MySQL error 1665
during metadata initialization because sink sessions already use READ COMMITTED.
The parallel path rejects statement-only logging and missing capability variables.
It serializes a range when this evidence is unavailable, the dependency index exceeds its
budget, a transaction spans over eight tables, or the range includes partitions, secondary
indexes, generated or auto-increment columns, foreign keys or triggers. Recovery positions,
pending jobs, BDR and checkpoint overrides also use the serial path.

Each concurrent writer uses READ COMMITTED. It checks ownership while locking target
definitions and verifying their digests and the absence of business triggers before DML. The first transaction
on each overlapping connection locks the definitions of all tables in the window.
Only the maintainer renews source GC protection. Each writer rechecks its lease and
ownership immediately before COMMIT. Only a successful COMMIT releases the next
transaction in the range. Serial fallback waits for the same cross-range permission.
On a worker error the dispatcher cancels and joins the remaining workers and discards
their connections. It can retry from the last acknowledged transaction in memory.
An uncertain parallel COMMIT requires fencing all sockets before replay. Terminal
errors stop delivery.

The executor can reuse pooled SQL sessions and empty staging namespaces between windows. Reuse checks
the current authority, executor registration lease and SQL ownership. Lease expiry invalidates
the assignment monitor even if the TCP connection stays open. A failed or cancelled delivery
discards its staging state.

The registration transaction checks for live captures with the opposite sorter mode and publishes
a marker under the capture lease. This also covers simultaneous startup on an empty cluster.
The shared manifest records transaction mode once for the cluster.
The Coordinator progress record can include the last synced event TSO.

The guarantee covers incremental DML selected by one changefeed. The source provides row changes
and commit order, so the order of individual SQL statements inside a transaction can differ.
Statement batching and sorter pages preserve the transaction boundary. A slow transaction blocks
later commits even with multiple SQL workers. If distinct start TSOs share a commit TSO, delivery
stops before that group because the durable checkpoint has only commit-TSO precision.

## Sink progress contracts

| Path | What permits progress to advance |
| --- | --- |
| MySQL and TiDB | Each writer reports success after COMMIT. Table, Span and ordered dispatchers publish only a contiguous prefix. The Coordinator persists that prefix in etcd. Standalone replication uses a separate etcd key. Native SQL feeds use the downstream DDL marker and optional syncpoint mapping. |
| Kafka and Pulsar | The broker acknowledges records and all required partition watermarks before the worker reports progress. A crash before persistence can cause duplicate delivery. |
| File storage and object stores with the S3 API | The sink publishes schema and data files, advances the corresponding file index, and publishes the watermark before reporting progress. |
| Redo | Capture advances its archive frontier after completing archive publication. SQL replay separately advances its checkpoint after applying and committing the eligible records. |
| Blackhole | The managed capture path tracks progress without writing replicated table data. |

Each dispatcher can finish ahead of a blocked
predecessor. Until the gap closes, GC protects the previous durable prefix. A restart
can replay any unconfirmed suffix. This includes transactions that reached COMMIT
before their acknowledgement was lost. Stable row keys are required for idempotent
SQL replay. Duplicate rows on keyless tables and repeated trigger side effects are possible.

[SQL delivery](../src/sinks/sql/sql_writer/mod.rs) · [MQ delivery](../src/sinks/mq/mq_stream/mod.rs) ·
[Storage sink](../src/sinks/object_storage/storage/mod.rs) · [Redo archive](../src/sinks/redo/archive.rs) · [Blackhole](../src/sinks/blackhole.rs)

SQL replication normally uses a primary key or an eligible unique handle. Explicit force replication enables
supported keyless-table paths with their own row-matching semantics. Generated expressions must be supported by the
target. Kafka and Pulsar share routing and encoding decisions with protocol-specific transport. Broker partition and
schema-registry configuration, table filters, and route options determine what consumers receive.
Kafka can group encoded DML for a single partition into batches of up to 256 messages
with an estimated size budget of 256 KiB or the configured message limit, whichever is
smaller. Larger individual messages use the single-message path. The wire client
sends a Produce request for the group. The librdkafka client queues messages in
order and waits for delivery reports before acknowledging the group. DDL and
resolved markers retain their individual delivery barriers. Canal-JSON with no
claim check keeps a separate record per row, in encounter order within each
partition. Independent partitions can send concurrently. A window completes
only after every partition has met the configured acknowledgement policy.
[Table eligibility](../src/schema/table_verifier.rs) · [SQL predicates](../src/sinks/sql/sql_transport/mod.rs) ·
[MQ routing](../src/sinks/mq/mq_route/mod.rs)

## Persistent state and recovery

| Location | Contents and recovery role |
| --- | --- |
| PD and etcd | Capture membership and leases, coordinator ownership, the authoritative managed feed manifest, confirmed Coordinator checkpoints, native SQL catalogs and DDL intents, placement revisions, and GC protection. |
| SQL schema `tidb_cdc` | Native incremental SQL changefeeds without redo use only `ddl_ts_v1` and, when enabled, `syncpoint_v1`. Rust-specific snapshot, standalone, redo and registry paths have separate metadata requirements. |
| Capture data directory | Capture-local identity and runtime files, a cache of managed feed state, and local working state. Keep a separate directory per capture. |
| Sorter directory | One disposable database per managed capture with isolated processing state and shareable raw prefixes. The durable delivery boundary and protected source history allow rebuilding the sorter. |
| Local redo directory or S3 archive | Published redo records, indexes, and archive metadata. Keep the complete local archive, including `archive.sqlite` where present. S3 has a durable publication record and a rebuildable local cache. |

[Server state](../src/control/server/mod.rs) · [SQL metadata initialization](../src/control/worker/mod.rs) · [Sorter](../src/capture/sorter/mod.rs) ·
[Redo remote publication](../src/sinks/redo/remote.rs)

Recovery behavior follows the kind of state that was committed. A snapshot restarts at its recorded cursor. An
incremental worker uses the durable progress for its delivery mode or an explicit recovery boundary. A DDL worker can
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
reports committed prefixes back to capture for publication in the archive manifest.
Offline replay stores a target-specific cursor in the local archive directory or S3 cache.
A destination with an existing SQL baseline and matching online archive binding can
also recover the online prefix. A different destination must supply its own baseline.
Both modes preserve SQL DDL intents and exact syncpoint barriers. It can run with TiDB, PD, and TiKV unavailable. When a
snapshot is included, replay waits for publication of the complete baseline. Retention and manual GC respect the
durable delivery boundary. After archive reclamation, replay also needs a baseline at the retained boundary.
[Apply](../src/sinks/redo/apply.rs) · [Retention](../src/sinks/redo/retirement.rs)

## Configuration and resource limits

- **Network boundaries.** A capture needs network access to the source SQL and status endpoints, PD and the
  advertised TiKV addresses, peer captures in a multi-node deployment, and its sinks. Server TLS and optional client
  authentication are implemented separately from sink transport configuration.
  [Server options](../src/control/server_options/mod.rs) · [TLS](../src/runtime/tls/mod.rs) · [API authentication](../src/control/api_auth.rs)
- **Resource bounds.** The sorter has a capture-wide cache, optional per-feed disk limits and bounded work queues. The memory
  setting is a buffering target with allowances for individual large frames or rows. Process memory, SQL sessions,
  redo storage, and cache files have separate costs. [Sorter limits](../src/capture/sorter/mod.rs) ·
  [Operations guide](operations.md#runtime-state-and-resource-settings)
- **Supported configurations.** Protocol, CLI, and API behavior are tested with local fixtures and Classic clusters. Accepted options vary by source, downstream engine, protocol, and sink.
  Examples of current boundaries include SQL or redo partition exchanges requiring both sides in the feed and
  cross-engine restrictions on some KEY partition operations. Inspect feature-specific tests before relying on an
  uncommon configuration. [Pinned fixtures](../tests/fixtures/) · [Partition handling](../src/schema/partition.rs) ·
  [Partition exchange](../src/schema/exchange.rs)
- **Test implementation.** Rust unit tests cover protocol and runtime behavior. Python integration tests run real
  clusters and use Rust decoders for protocol replay. The Classic inventory tracks sink-specific coverage.
  [Integration test setup](operations.md#integration-tests)
