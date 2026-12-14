#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../.."
CONTROL_TEST_KIND=sorter python3 -B tests/scenarios/run.py sorter-test.py
