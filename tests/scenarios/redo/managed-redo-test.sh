#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../.."
CONTROL_TEST_KIND=managed-redo python3 -B tests/scenarios/run.py managed-redo-test.py
