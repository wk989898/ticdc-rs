#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../.."
CONTROL_TEST_KIND=catalog python3 -B tests/scenarios/run.py catalog-test.py
CONTROL_TEST_KIND=database-names python3 -B tests/scenarios/run.py database-names-test.py
CONTROL_TEST_KIND=sql-timestamp python3 -B tests/scenarios/run.py sql-timestamp-test.py
CONTROL_TEST_KIND=sql-inherited-zone python3 -B tests/scenarios/run.py sql-inherited-zone-test.py
CONTROL_TEST_KIND=sql-inherited-zone-redo python3 -B tests/scenarios/run.py sql-inherited-zone-redo-test.py
CONTROL_TEST_KIND=shared-sql python3 -B tests/scenarios/run.py shared-sql-test.py
CONTROL_TEST_KIND=shared-sql-migration python3 -B tests/scenarios/run.py shared-sql-migration-test.py
CONTROL_TEST_KIND=array-index python3 -B tests/scenarios/run.py array-index-test.py
CONTROL_TEST_KIND=json-temporal python3 -B tests/scenarios/run.py json-temporal-test.py
CONTROL_TEST_KIND=view python3 -B tests/scenarios/run.py view-test.py
CONTROL_TEST_KIND=vector python3 -B tests/scenarios/run.py vector-test.py
CONTROL_TEST_KIND=event-filter python3 -B tests/scenarios/run.py event-filter-test.py
CONTROL_TEST_KIND=sql-writer python3 -B tests/scenarios/run.py sql-writer-test.py
CONTROL_TEST_KIND=row-plan python3 -B tests/scenarios/run.py row-plan-test.py
CONTROL_TEST_KIND=sql-batch python3 -B tests/scenarios/run.py sql-batch-test.py
CONTROL_TEST_KIND=sql-compaction python3 -B tests/scenarios/run.py sql-compaction-test.py
CONTROL_TEST_KIND=sql-grouping python3 -B tests/scenarios/run.py sql-grouping-test.py
CONTROL_TEST_KIND=sql-transport python3 -B tests/scenarios/run.py sql-transport-test.py
