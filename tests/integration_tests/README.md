# Local integration tests

The suite exercises ticdc-rs against local Classic TiDB clusters. Python cases start the services, write a workload,
and check replication. Kafka, Pulsar, and object storage cases use the repository's Python consumers with the
ticdc-rs protocol decoders. Table comparison checks the source and downstream schemas and rows directly.

## Run

Use Linux with Docker, Python 3.11 or later, and the project's Rust build prerequisites. Set `UPSTREAM_BIN_DIR` to
a local service bundle containing `pd-server`, `tikv-server`, `tidb-server`, `tiflash`, and TiFlash's shared
libraries. Include the additional service tools needed by your selected cases.

```sh
export UPSTREAM_BIN_DIR=/path/to/local/cluster-binaries
make verify-integration
make integration-prepare
make integration-list SINK=mysql
make integration SINK=mysql CASES=simple
```

Use `SINK=mysql`, `kafka`, `pulsar`, or `storage`. Pass multiple case names in one quoted `CASES` value or use
`CASES='*'` to run the selected sink profile serially. The [Classic profiles](classic-profiles.json) are maintained
with the Python entry points. Use the runner's `--debug` option to open an interactive MySQL test cluster.
Set `UPSTREAM_BIN_DIR` for preparation and execution, or supply `--bin-dir PATH` after `--` when running a case.

```sh
python3 -B tests/integration_tests/run.py kafka 'simple kafka_compression' -- --kafka-image my-kafka:local
make integration SINK=mysql CASES=simple INTEGRATION_ARGS='--timeout 120 --out-dir test-runs/smoke'
```

Pulsar cases require an extracted distribution supplied with `--pulsar-home`. For S3-backed cases, provide MinIO
in the local service bundle. The Canal Adapter case takes an extracted distribution from `--canal-adapter-home`.
Run `python3 -B scripts/integration-test.py --help` for service, resource, and timeout options.

Each case runs inside a private container with a two-CPU quota. The launcher writes logs and a verification receipt
to `test-runs/integration/` by default and removes rebuildable service data after a verified pass. Receipts record
the digests of the case entry point, runtime image, Rust binary, local services, and comparison tools.
The test runner builds the current checkout with `cargo build --locked --features failpoints` and records the
source digest alongside the executable digest.
Pass `--binary PATH` after `--` to test an explicitly supplied executable.

## Ordered SQL transactions

Run `make integration SINK=mysql CASES=ordered_transactions` to exercise three captures with a TiDB downstream.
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
services and compare tables. Register the case for each supported sink in `classic-profiles.json`, run
`make verify-integration`, then run the case locally for the registered sinks.
