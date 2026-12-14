#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../.."
cargo build --locked --bins -q
CONTROL_TEST_KIND=force python3 -B tests/scenarios/run.py force-test.py
