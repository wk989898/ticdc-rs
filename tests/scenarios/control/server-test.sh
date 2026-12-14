#!/usr/bin/env bash
# Real-cluster tests for persistent control-plane state and worker boundaries.
set -euo pipefail
cd "$(dirname "$0")/../../.."
python3 -B tests/scenarios/run.py server-test.py
