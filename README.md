# ticdc-rs

ticdc-rs is a standalone Rust change-data-capture service for TiDB and TiKV.

## Build

Use Linux, Rust 1.90 or newer, a native C/C++ build toolchain, CMake, pkg-config, and the Protocol Buffers compiler
(`protoc`). The locked Cargo dependencies include native libraries.

```sh
make build
target/debug/ticdc-rs version
target/debug/ticdc-rs --help
```

The Makefile delegates builds to Cargo. Use `make release` for an optimized binary at `target/release/ticdc-rs`,
or call Cargo directly with `cargo build --locked` or `cargo build --locked --release`.

The default `sorter-lsm` feature uses RocksDB for the local event sorter and requires libclang and a C++20 toolchain.
The `sorter-btree` feature selects redb. Use the following command for a build that links only the redb sorter.

```sh
cargo build --locked --release --no-default-features --features sorter-btree
```

Each new sorter session rebuilds its local cache from the existing changefeed checkpoint, including after a backend switch.

## Run through TiUP

### Run a local build

From the repository root, build the release binary and pass its absolute path to TiUP. Put `--binpath` before the
component name.

```sh
make release
tiup --binpath "$PWD/target/release/ticdc-rs" ticdc-rs version
```

TiUP runs the local executable directly, so you can use the official mirror without first installing the component.

### Install from a private mirror

To distribute a version through `tiup install`, [publish the executable to a private TiUP mirror](design/operations.md#tiup).
Select that mirror in the TiUP profile you use for installation, then run the component.

```sh
tiup install ticdc-rs:v0.1.0
tiup ticdc-rs:v0.1.0 version
```

## Replicate on an existing cluster

Run the server to manage named changefeeds. This example assumes a TiDB source on port 4000, its status endpoint on
10080, PD on 2379, and a separate SQL target on 4001. The local endpoints and `root` credentials are for a
development cluster. Set `UPSTREAM`, `STATUS`, and `DOWNSTREAM` to match your environment.

```sh
export UPSTREAM='mysql://root@127.0.0.1:4000'
export STATUS='http://127.0.0.1:10080'
export DOWNSTREAM='mysql://root@127.0.0.1:4001'

target/debug/ticdc-rs server \
  --addr 127.0.0.1:8300 \
  --advertise-addr 127.0.0.1:8300 \
  --pd http://127.0.0.1:2379 \
  --cluster-id local-cdc \
  --data-dir .ticdc-rs
```

In another terminal, create a source table and then create a managed changefeed. Leave the target table absent or
empty for the initial snapshot.

```sh
mysql --protocol=tcp -h127.0.0.1 -P4000 -uroot -e \
  "CREATE DATABASE IF NOT EXISTS test;
   CREATE TABLE test.items (id BIGINT PRIMARY KEY, value VARCHAR(100));
   INSERT INTO test.items VALUES (1, 'baseline');"

cdc=target/debug/ticdc-rs
server=http://127.0.0.1:8300

"$cdc" cli changefeed create --server "$server" \
  --changefeed-id items --table test.items --snapshot 1
"$cdc" cli changefeed list --server "$server"
curl --fail --silent --show-error "$server/api/rust/changefeeds/items"

mysql --protocol=tcp -h127.0.0.1 -P4001 -uroot -e 'SELECT * FROM test.items;'
```

The snapshot runs asynchronously. The Rust API reports `snapshot_done` and `checkpoint_tso`. Retry the target query
until the baseline appears. New writes to `test.items` then replicate automatically.

### Preserve commit order across tables

Upgrade all CDC nodes before enabling ordered delivery. Older binaries cannot load a cluster
manifest that contains an ordered feed, even when the feed is paused.
For a new incremental MySQL or TiDB changefeed, prepare the target schema and data at the chosen start TSO.
Pass a TOML file with `--config` to `cli changefeed create` together with `--sink-uri` and `--start-ts`.

```toml
[filter]
rules = ["shop.orders", "shop.order_items"]

[sink]
transaction-atomicity = "ordered"
```

The dispatcher can transfer several source transactions in one request. Each source transaction
commits its selected rows across both tables in one downstream transaction. The next transaction waits
for that commit, even if it touches independent rows. This trades parallel throughput for commit order
within the changefeed. The default SQL mode retains independent span writers.
See [ordering and recovery](design/architecture.md#ordered-sql-transactions) for limitations.

## Monitoring

Prometheus can scrape `/metrics` on every capture. Import the [TiCDC Rust dashboard](monitoring/grafana/ticdc-rs.json)
into Grafana for changefeed health, replication progress, puller and Event Store activity, dispatcher and sink
metrics, and capture resources.
[Scrape and dashboard setup](design/operations.md#monitoring)

## Sink plugins

MySQL/TiDB, Kafka, Pulsar, object storage, and Blackhole are enabled by default. The developer guide covers
configuration, registration, and a complete file sink example. [Developing a sink plugin](design/sink-plugins.md)

## Test locally

For integration tests, install [TiUP](https://docs.pingcap.com/tidb/stable/tiup-overview/#install-tiup)
or set `UPSTREAM_BIN_DIR` to an existing [local service bundle](tests/integration_tests/README.md#run).

```sh
make test
make verify-integration
make integration-prepare
make integration-list SINK=mysql
make integration SINK=mysql CASES=simple
```

The integration target defaults to the MySQL `simple` case. Set `CASES` to a quoted list of case names, or
set `CASES='*'` to run the selected sink's full profile. Use `INTEGRATION_ARGS` to pass options to the runner.

Classic integration tests run in local Docker and use the built Rust executable and the repository's Python
workloads and consumers. Table comparisons use `sync_diff_inspector`. Cases execute serially and clean up rebuildable service data
after a verified pass. [Local test setup](tests/integration_tests/README.md)

## Repository map

| Path | Contents |
| --- | --- |
| `src/capture/` | TiKV subscriptions, snapshots, transaction assembly, and the disk sorter |
| `src/control/` and `src/config/` | Server, CLI, scheduling, and configuration validation |
| `src/schema/` and `src/model/` | Table metadata, DDL, filters, and row values |
| `src/protocol/` | Message formats and encoders |
| `src/sinks/` | SQL, messaging, object storage, and redo delivery |
| `src/runtime/` and `src/compat/` | Transport security, logging, retries, and compatibility helpers |
| `proto/` | Protobuf definitions used for PD, TiKV, and etcd gRPC |
| `src/` | Rust unit tests alongside their source modules |
| `vendor/` | Patched Cargo dependencies referenced by `Cargo.toml` |
| `design/` | [Architecture](design/architecture.md) and [operations guide](design/operations.md) |

List and run the focused scenarios from the repository root.

```sh
python3 -B tests/scenarios/run.py --list
python3 -B tests/scenarios/run.py integration-resource-test.py
```
