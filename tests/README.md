# Tests

- Rust unit tests live alongside the modules they exercise under [src](../src/).
  Unit tests and focused scenarios share test data under [tests/fixtures](fixtures/).
- [Integration tests](integration_tests/README.md) run the replication pipeline with private local Classic or Next Generation clusters.
- [Focused scenarios](scenarios/) exercise specific behaviors and keep scenario-only data under
  [scenarios/fixtures](scenarios/fixtures/). Scenarios that expect an existing cluster use PD on port 2379,
  source TiDB on 4000 and 10080, and downstream TiDB on 4001 by default. Scenarios that support
  `PORT_OFFSET` can shift those ports together.

Run unit tests with `make test`.

```sh
cargo test --locked --features failpoints,pprof -- --test-threads=1 failpoint pprof
make verify-integration
python3 -B tests/scenarios/run.py --list
python3 -B tests/scenarios/run.py integration-resource-test.py
```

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
