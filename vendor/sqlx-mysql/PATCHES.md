This directory vendors `sqlx-mysql` 0.8.6 from upstream commit
`bab1b022bd56a64f9a08b46b36b97c5cff19d77e`. `UPSTREAM-INPUTS.json` records
the original package files. The upstream Apache and MIT licenses are retained.

ticdc-rs enables these additions on its downstream SQL connections:

- `parameter_interpolation()` / `enable_parameter_interpolation()` allow text
  execution after a server-side prepare error, and support servers with
  `max_prepared_stmt_count=0`. Other SQLx connections retain the upstream default.
- `remove_cached_statement()` closes only the least recently used statement.
  A prepare error evicts one local cache entry before executing the current
  query through the text protocol, within the existing transaction.
- `prepare_owned()` / `execute_owned()` expose physical prepared bindings for
  ticdc-rs's global statement cache. Clones share a connection-specific identity;
  execution on another or aborted connection is rejected before sending SQL.
  The final clone queues COM_STMT_CLOSE, drained by the next operation or
  `flush_owned_statement_closes()`. Transaction references can retain an evicted
  cache entry and all its bindings until COMMIT/ROLLBACK completes. This path
  never turns a transaction-bound Prepare error into interpolated execution.
- `read_timeout()`, `write_timeout()` and `connect_timeout()` opt into native
  socket limits. Dial covers TCP/UDS connection establishment; the handshake
  uses the read/write limits. Successful partial reads restart the read limit.
  Partial writes share a deadline until a complete physical MySQL packet has
  been sent; packets after a 16 MiB boundary receive their own write interval.
  A socket deadline drops the underlying transport immediately.
- `set_execution_deadline()` / `finish_execution()` implement the DML child
  context independently of socket limits. Prepare and cache eviction use the
  parent context while the absolute execution deadline continues to elapse.
  An already expired context sends no EXECUTE/QUERY. Expiry after a command
  starts drops the transport, including pending bytes. `ExecutionTimeout`
  distinguishes terminal context expiry from retryable socket timeouts.

These socket and execution deadlines are disabled by default for other SQLx
connections. ticdc-rs configures them explicitly. Hard close drops pending bytes
without flushing SQL onto a connection being discarded.

Interpolation decodes the already encoded MySQL arguments. It preserves signed
and unsigned integers, floating point values, decimal text, NULL, binary data,
UTF-8 strings and temporal encodings. It skips placeholders inside quoted SQL
and comments and rejects mismatched argument counts. Binary and text values use
hexadecimal literals, with an explicit UTF-8 conversion for text.

The standalone driver tests run in an isolated workspace copied from this
directory. The application additionally verifies the public behavior over real
MySQL protocol connections; its DML transport uses the text executor directly
when preparing is disabled, and binds stable templates when preparing is enabled.
