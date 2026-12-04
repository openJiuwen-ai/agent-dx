PYTHON ?= python3
CARGO ?= cargo
JOBS ?= 2
OUT ?= $(CURDIR)/out

.PHONY: help fmt-check build lint test helm-test e2e-test release check

help:
	@echo 'fmt-check | build | lint | test | helm-test | e2e-test | check | release'

fmt-check:
	$(CARGO) fmt --manifest-path $(CURDIR)/Cargo.toml --all -- --check

build:
	$(CARGO) build --locked --manifest-path $(CURDIR)/Cargo.toml --bins -j $(JOBS)

lint: fmt-check
	$(CARGO) clippy --locked --manifest-path $(CURDIR)/Cargo.toml --workspace --all-targets --features adx-agent-store/test-memory -j $(JOBS) -- -D warnings

test:
	$(CARGO) test --locked --manifest-path $(CURDIR)/Cargo.toml --workspace --features adx-agent-store/test-memory -j $(JOBS) -- --test-threads=$(JOBS)

helm-test:
	$(PYTHON) -m unittest discover -s $(CURDIR)/deploy/helm/tests -v

e2e-test:
	PYTHONPATH=$(CURDIR)/e2e:$(CURDIR)/../../build $(PYTHON) -m unittest discover -s $(CURDIR)/e2e/tests -v

check: build lint test helm-test

release:
	JOBS=$(JOBS) PYTHON=$(PYTHON) bash $(CURDIR)/build/release.sh
