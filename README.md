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

The default RocksDB sorter requires libclang and a C++20 toolchain.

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

For incremental Kafka, Pulsar or storage feeds, leave `DOWNSTREAM` unset to keep the
checkpoint in PD. Use a dedicated storage prefix. Shared broker topics require compatible
static routing and resolved messages. Before switching an existing Go TiCDC cluster, follow the
[Classic handoff steps](design/operations.md#take-over-a-classic-changefeed-from-go-ticdc).

The default build dispatches SQL writes by table. To commit cross-table transactions in
upstream commit TSO order per SQL changefeed, enable `sorter-txn` on every capture.
Use `cargo build --release --locked --features sorter-txn` for RocksDB or
`cargo build --release --locked --no-default-features --features sorter-btree,sorter-txn` for redb.
See [sorter build feature](design/operations.md#sorter-build-feature) for configuration requirements.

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

## Feature guides

- [redb sorter](design/operations.md#runtime-state-and-resource-settings)
- [Ordered SQL transactions](design/architecture.md#ordered-sql-transactions)
- [Sink plugins](design/sink-plugins.md)
- [Failpoints](tests/README.md#failpoints)
- [CPU profiling](design/operations.md#cpu-profiling)
