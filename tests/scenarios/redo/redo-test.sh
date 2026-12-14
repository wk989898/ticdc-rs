#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../.."
if [[ ${REDO_NFS_TEST:-0} == 1 ]]; then
  CONTROL_TEST_KIND=redo-nfs python3 -B tests/scenarios/run.py redo-nfs-test.py
fi
CONTROL_TEST_KIND=redo-local python3 -B tests/scenarios/run.py redo-local-test.py
CONTROL_TEST_KIND=redo-compression python3 -B tests/scenarios/run.py redo-compression-test.py
CONTROL_TEST_KIND=native-redo python3 -B tests/scenarios/run.py native-redo-test.py
CONTROL_TEST_KIND=redo python3 -B tests/scenarios/run.py redo-test.py
CONTROL_TEST_KIND=redo-recovery python3 -B tests/scenarios/run.py redo-recovery-test.py
CONTROL_TEST_KIND=redo-lifecycle python3 -B tests/scenarios/run.py redo-lifecycle-test.py
CONTROL_TEST_KIND=redo-database python3 -B tests/scenarios/run.py redo-database-test.py
CONTROL_TEST_KIND=redo-database-names python3 -B tests/scenarios/run.py database-names-redo-test.py
CONTROL_TEST_KIND=redo-sql-timestamp python3 -B tests/scenarios/run.py sql-timestamp-redo-test.py
CONTROL_TEST_KIND=redo-database-snapshot python3 -B tests/scenarios/run.py redo-database-snapshot-test.py
CONTROL_TEST_KIND=force-redo python3 -B tests/scenarios/run.py force-redo-test.py
CONTROL_TEST_KIND=expression-redo python3 -B tests/scenarios/run.py expression-redo-test.py
CONTROL_TEST_KIND=char-cast-redo python3 -B tests/scenarios/run.py char-cast-redo-test.py
CONTROL_TEST_KIND=ddl-derived-redo python3 -B tests/scenarios/run.py ddl-derived-redo-test.py
CONTROL_TEST_KIND=exchange-redo python3 -B tests/scenarios/run.py exchange-redo-test.py
CONTROL_TEST_KIND=integrity-redo python3 -B tests/scenarios/run.py integrity-redo-test.py
