#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

for tool in cargo docker python3; do
  command -v "$tool" >/dev/null || { echo "Missing prerequisite: $tool" >&2; exit 1; }
done

image=${TICDC_TEST_IMAGE:-ticdc-rs-integration-tests:local}
python3 -B scripts/services/upstream.py
python3 -B scripts/integration-test.py --verify
cargo build --locked --features failpoints
docker build -t "$image" -f tests/integration_tests/Dockerfile tests/integration_tests
printf 'Local runtime image: %s\n' "$image"
