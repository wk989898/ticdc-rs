#!/usr/bin/env bash
# Run a private MinIO against an existing TiKV source and its SQL metadata.
set -euo pipefail
cd "$(dirname "$0")/../../.."
cargo build --locked --bins
PYTHONPATH=tests/scenarios/support python3 -B - <<'PY'
import os
from s3_test import main
tests=['storage','storage-auth','exchange-storage']
main(tests)
PY
