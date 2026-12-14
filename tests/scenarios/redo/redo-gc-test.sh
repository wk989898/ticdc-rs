#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../.."
CONTROL_TEST_KIND=redo-gc python3 -B tests/scenarios/run.py redo-gc-test.py
