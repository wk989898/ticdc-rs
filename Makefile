CARGO ?= cargo
PYTHON ?= python3
SINK ?= mysql
CASES ?= simple
TEST_ARGS ?=
INTEGRATION_ARGS ?=

.PHONY: build release test verify-integration integration-binaries integration-prepare integration-list integration

build:
	$(CARGO) build --locked

release:
	$(CARGO) build --locked --release

test:
	$(CARGO) test --locked $(TEST_ARGS)

verify-integration:
	$(PYTHON) -B scripts/integration-test.py --verify

integration-binaries:
	$(PYTHON) -B scripts/services/upstream.py

integration-prepare:
	bash scripts/prepare-integration.sh

integration-list:
	$(PYTHON) -B tests/integration_tests/run.py "$(SINK)" --list -- $(INTEGRATION_ARGS)

integration:
	TICDC_TEST_CARGO="$(CARGO)" $(PYTHON) -B tests/integration_tests/run.py "$(SINK)" "$(CASES)" -- $(INTEGRATION_ARGS)
