# Local change to pulsar 6.9.1

This directory contains the published `pulsar` 6.9.1 crate from
[streamnative/pulsar-rs](https://github.com/streamnative/pulsar-rs).
The original license files and `.cargo_vcs_info.json` are retained.

`src/connection.rs`, in `Connection::new`, returns the first original handshake
error when all connection attempts fail permanently. Upstream replaces those
errors with one `io::ErrorKind::Other` message. That replacement hides Pulsar's
structured authentication and authorization errors, making them indistinguishable
from some temporary broker-startup failures at the caller.

The fallback for an empty address set uses `AddrNotAvailable`. No wire behavior,
authentication data, producer retry algorithm, or successful connection path changes.
The adapter's real JWT test verifies failure before checkpoint advancement and
recovery after valid credentials are restored. Broker restart and unload tests
verify that temporary connection failures still retry.

The `io::Write` import in `producer.rs` is gated on its compression features,
and the compression-dependent mutable arguments in `producer.rs` and
`consumer/engine.rs` allow `unused_mut`. These are lint-only changes for the
build with compression disabled.
