# Repository Guidelines

## Project Structure

`ticdc-rs` is a Rust change-data-capture service for TiDB and TiKV. The binary starts in `src/main.rs`. Capture, snapshots, and sorting live in `src/capture/`. Server and changefeed management live in `src/control/`, with configuration in `src/config/`. Encoders live in `src/protocol/` and delivery backends in `src/sinks/`. Protobuf definitions are in `proto/`, patched Cargo dependencies in `vendor/`, and architecture and operations notes in `design/`.

## Build and Run

Build on Linux with Rust 1.90 or newer, a C/C++ toolchain, CMake, pkg-config, and `protoc`. The default RocksDB sorter also needs libclang and C++20. CI uses Rust 1.94.0.

- `make build` builds the debug binary with locked dependencies. `make release` builds the optimized binary.
- `target/debug/ticdc-rs --help` lists CLI commands. Follow the [local cluster walkthrough](README.md#replicate-on-an-existing-cluster) to start a server and create a changefeed.

## Coding Style

Use Rust 2021, four-space indentation, `snake_case` for modules and functions, and `UpperCamelCase` for types. Use rustfmt for changed Rust code and keep formatting edits scoped to the change.

Name files, modules, helpers and tests for their behavior or data format. Keep shared compatibility code in `src/compat/`. Preserve upstream attribution in notices and keep recorded fixture data intact.

## Testing

Put Rust unit tests at the end of the source file they exercise, usually in an inline `#[cfg(test)] mod tests { ... }`. Keep existing module names when scenarios select tests by their full path. Name tests for the behavior they verify. Shared fixtures live in `tests/fixtures/`.

- `make test` runs the locked Cargo test suite. Use `make test TEST_ARGS=keyspace` to filter by test name.
- `make verify-integration` validates test definitions. List focused scenarios with `python3 -B tests/scenarios/run.py --list`.
- Run a Classic replication smoke test with `make integration SINK=mysql CASES=simple` after setting up Docker and local cluster binaries with [the integration setup guide](tests/integration_tests/README.md).

CI runs the default RocksDB tests and checks test compilation with redb and Next Generation features.

## Commits and Pull Requests

Use a short, imperative commit subject, such as `Fix changefeed resume checkpoint`. In the PR, explain the behavior change, link the relevant issue when available, and list the commands and test cases you ran.
