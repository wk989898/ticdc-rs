#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ -z "${UPSTREAM_BIN_DIR:-}" ]]; then
  printf 'Set UPSTREAM_BIN_DIR to your local PD, TiKV, TiDB and TiFlash bundle.\n' >&2
  exit 1
fi
bin_dir=$UPSTREAM_BIN_DIR

for tool in cargo docker python3; do
  command -v "$tool" >/dev/null || { echo "Missing prerequisite: $tool" >&2; exit 1; }
done

image=${TICDC_TEST_IMAGE:-ticdc-rs-integration-tests:local}
for name in pd-server tikv-server tidb-server tiflash; do
  if [[ ! -x "$bin_dir/$name" ]]; then
    printf 'Missing executable %s\nSet UPSTREAM_BIN_DIR to your local PD, TiKV, TiDB and TiFlash bundle.\n' "$bin_dir/$name" >&2
    exit 1
  fi
done

python3 -B scripts/integration-test.py --verify
cargo build --locked --features failpoints
docker build -t "$image" -f tests/integration_tests/Dockerfile tests/integration_tests
printf 'Local runtime image: %s\nLocal service binaries: %s\n' "$image" "$bin_dir"
