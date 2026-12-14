# Tests

- Rust unit tests live alongside the modules they exercise under [src](../src/).
  Unit tests and focused scenarios share test data under [tests/fixtures](fixtures/).
- [Integration tests](integration_tests/README.md) run the replication pipeline with private local Classic clusters.
- [Focused scenarios](scenarios/) exercise specific behaviors and keep scenario-only data under
  [scenarios/fixtures](scenarios/fixtures/). Scenarios that expect an existing cluster use PD on port 2379,
  source TiDB on 4000 and 10080, and downstream TiDB on 4001 by default. Scenarios that support
  `PORT_OFFSET` can shift those ports together.

Run unit tests with `make test`. Build with `--features failpoints` for tests that use the failpoint API or the
`TICDC_RS_FAILPOINTS` environment variable.

```sh
make verify-integration
python3 -B tests/scenarios/run.py --list
python3 -B tests/scenarios/run.py integration-resource-test.py
```
