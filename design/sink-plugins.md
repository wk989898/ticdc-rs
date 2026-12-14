# Developing a sink plugin

A sink plugin binds a URI to a durable configuration and opens a destination for a changefeed. The capture
pipeline handles Source reads, snapshots, scheduling, and checkpoints. The plugin handles delivery to the
destination.

Plugins are compiled into the `ticdc-rs` binary and enabled by default. Use the same build and plugin settings
on every capture. The built-in URI schemes are listed below.

| Plugin name | URI schemes |
| --- | --- |
| `mysql` | `mysql`, `mysql+ssl`, `tidb`, `tidb+ssl` |
| `kafka` | `kafka`, `kafka+ssl` |
| `pulsar` | `pulsar`, `pulsar+ssl`, `pulsar+http`, `pulsar+https` |
| `storage` | `s3`, `file`, `local` |
| `blackhole` | `blackhole` |

Set `TICDC_DISABLED_SINK_PLUGINS` to a comma-separated list of **plugin names** before starting the capture.
For example, `TICDC_DISABLED_SINK_PLUGINS=kafka,pulsar` disables both plugins and all of their URI schemes.

## 1. Define the configuration and delivery contract

Implement `Plugin` and `EventSink` for an external destination. [Sink plugin interfaces](../src/sinks/plugin/mod.rs)

| Method | What to implement |
| --- | --- |
| `Plugin::name`, `Plugin::schemes` | Choose a stable name for persisted bindings and one or more unique URI schemes. |
| `Plugin::bind` | Parse and normalize the URI and return `Binding::External(Spec::Plugin(Extension { ... }))`. This step runs before delivery starts, so keep it free of destination I/O. Native create supplies `replica` as `Some`. Standalone and Rust snapshot creation supply `None`. Accept or explicitly reject any legacy `routes` passed in. |
| `Plugin::validate_config` | Validate the saved JSON shape and values. The registry can call this on restored bindings as well as new ones. Keep older saved configurations readable when evolving the format. |
| `Plugin::connect` | Read the saved binding and open the destination. The supplied `Connect` carries the feed identity and a fenced SQL registry pool if you need them. |
| `EventSink::snapshot_batch` | Write snapshot rows. `SnapshotRow::values` follows the table's column order. The batch has a snapshot TSO and may have a physical partition ID. Implement `snapshot_row_keys` to request keys where available. |
| `EventSink::rows` | Write the supplied committed changes for a table. Each `Row` carries a key, operation, start and commit TSOs, and TiKV value and old-value bytes where available. |
| `EventSink::write_ddl` | Handle the DDL barrier. `Ddl` carries SQL, the action kind, the commit TSO, and available table metadata. A destination can record the event, apply a schema change, or explicitly acknowledge it under its delivery contract. |
| `EventSink::resolved` | Ensure preceding events are durable before returning success for the supplied TSO. The capture can then advance its checkpoint. |

The event sink is shared across calls. Protect mutable destination state when the same sink instance can
receive concurrent calls. For a sink that buffers rows, implement `flush_rows` so pending rows become durable
at a row delivery barrier. Return errors to the capture when delivery fails. A restart or failed
acknowledgement can replay events, so use stable event identity or idempotent writes when the destination
requires deduplication. The same commit TSO can contain multiple row changes.

The extension name and JSON configuration are saved with the changefeed and used again on reopen. Keep secrets
in the destination's credential provider and store references in the binding. Put plugin-specific options in
the sink URI and parse them in `bind`. Changing an existing extension sink's binding or native replica
configuration requires creating a new changefeed.

## 2. Implement a file sink

This example appends JSON Lines to the absolute path in `audit-file:///tmp/events.jsonl`. It writes snapshot
values directly and encodes each incremental TiKV row as base64 protobuf. It also records DDL and resolved
events. Use a fresh output file on a single capture for the smoke test. The example syncs each append and can
emit duplicates when delivery replays.

The example uses `Plugin::bind` to parse an absolute output path, stores the path in the extension binding, and
reopens the file in append mode in `Plugin::connect`. Its four `EventSink` callbacks each append a JSON record
under a mutex. The append waits for a file sync before returning. [Complete Rust example](../src/sinks/plugin/audit_file.rs)

## 3. Register and build it

To add your own plugin, place its module beside the built-in plugins in `src/sinks/plugin/`. Declare the module
in `src/sinks/plugin/mod.rs` and append its instance to `EXTENSIONS`.

```diff
+mod my_sink;
@@
 const EXTENSIONS: &[&dyn Plugin] = &[
+    &my_sink::MySinkPlugin,
```

Run `make build` to compile your plugin. The `audit-file` example is registered in builds with the
`failpoints` feature so the integration runner can exercise it. To try the example locally, run
`cargo build --locked --features failpoints` and use that binary for the capture and CLI.

External event plugins use the capture's `DOWNSTREAM` SQL connection for catalog and checkpoint metadata.
For the file example, create the output directory on the capture host and make it writable by the capture
process. [Cluster quick start](../README.md#replicate-on-an-existing-cluster)

## 4. Create a changefeed and check delivery

Run these commands from the repository root on the same host as the capture. The example uses the Classic
quick-start ports and a fresh source table. Seed one row before creating the changefeed so that the initial
snapshot has data.

```sh
cdc=target/debug/ticdc-rs
server=http://127.0.0.1:8300
output_dir=$(mktemp -d)

mysql --protocol=tcp -h127.0.0.1 -P4000 -uroot -e '
  CREATE DATABASE IF NOT EXISTS plugin_demo;
  CREATE TABLE plugin_demo.items (id INT PRIMARY KEY);
  INSERT INTO plugin_demo.items VALUES (1);'

"$cdc" cli changefeed create --server "$server" \
  --changefeed-id audit-demo --table plugin_demo.items --snapshot 1 \
  --sink-uri "audit-file://$output_dir/events.jsonl"
```

Poll the Rust API until `snapshot_done` is true. Then issue DDL and DML and inspect the resulting file.

```sh
curl --fail --silent --show-error "$server/api/rust/changefeeds/audit-demo"

mysql --protocol=tcp -h127.0.0.1 -P4000 -uroot -e '
  ALTER TABLE plugin_demo.items ADD COLUMN name VARCHAR(40);
  INSERT INTO plugin_demo.items VALUES (2, "after-snapshot");'

tail -n 20 "$output_dir/events.jsonl"
```

The file should contain a `snapshot` event for the seeded row, a `ddl` event for the ALTER, a `dml` event for
the second insert, and `resolved` events as the capture advances. To check recovery, pause the feed, insert a
third row, and resume it.

```sh
curl --fail --silent --show-error -X POST "$server/api/rust/changefeeds/audit-demo/pause"
mysql --protocol=tcp -h127.0.0.1 -P4000 -uroot -e \
  'INSERT INTO plugin_demo.items VALUES (3, "while-paused");'
curl --fail --silent --show-error -X POST "$server/api/rust/changefeeds/audit-demo/resume"
```

Confirm that the next DML and a later resolved TSO appear in the same file.

For a native incremental feed, put the table filter in a replica TOML file and use a separate output file. This
feed begins from its creation TSO. [Incremental changefeed configuration](operations.md#managed-changefeeds)

```sh
cat > "$output_dir/incremental.toml" <<'TOML'
[filter]
rules = ["plugin_demo.items"]
TOML

"$cdc" cli changefeed create --server "$server" \
  --changefeed-id audit-incremental --config "$output_dir/incremental.toml" --no-confirm \
  --sink-uri "audit-file://$output_dir/incremental.jsonl"
```

In standalone mode, start the binary without a subcommand and set `SINK_URI` to the plugin URI, `TABLE` to the
Source table, and `DOWNSTREAM` to the SQL registry. The usual Source environment variables still apply.

## Testing a production plugin

- Test URI validation, including invalid options, and reopen the sink from a serialized binding. The registry
  tests exercise all four event types with a restored extension binding. [Registry tests](../src/sinks/plugin/tests.rs)
- Test a live destination with a snapshot followed by DML and DDL. Stop and resume the feed at a known checkpoint and confirm that the destination handles replays correctly.
- Inject a failed delivery or flush and verify that its resolved TSO cannot advance the checkpoint until the affected events are durable.

Run the example's Classic integration case with `make integration SINK=mysql CASES=sink_plugin`. It checks the
snapshot, DDL, DML and resolved events, then pauses the changefeed and restarts the capture. After resume, it
checks that delivery continues in the same file using the stored binding and checkpoint.
[Integration test setup](../tests/integration_tests/README.md)
