PYTHON ?= python3
CARGO ?= cargo
JOBS ?= 2
OUT ?= $(CURDIR)/out

.PHONY: help console-frontend fmt-check build lint test helm-test sdk-test e2e-test release check

help:
	@echo 'fmt-check | build | lint | test | helm-test | sdk-test | e2e-test | check | release'

fmt-check:
	$(CARGO) fmt --manifest-path $(CURDIR)/Cargo.toml --all -- --check

# The Rust console embeds the Vite bundle with include_str!.
CONSOLE_FRONTEND := console/frontend
CONSOLE_ASSETS := $(addprefix $(CONSOLE_FRONTEND)/dist/,index.html console.js console.css)
CONSOLE_INPUTS := $(addprefix $(CONSOLE_FRONTEND)/,index.html console.css package.json package-lock.json) $(wildcard $(CONSOLE_FRONTEND)/*.js)

# Make 4.2 lacks grouped targets. Use one stamp and invalidate it if any asset is missing.
CONSOLE_STAMP := $(CONSOLE_FRONTEND)/dist/.built
ifneq ($(filter-out $(wildcard $(CONSOLE_ASSETS)),$(CONSOLE_ASSETS)),)
.PHONY: $(CONSOLE_STAMP)
endif

$(CONSOLE_STAMP): $(CONSOLE_INPUTS)
	npm --prefix $(CONSOLE_FRONTEND) ci
	npm --prefix $(CONSOLE_FRONTEND) run build
	touch $@

console-frontend: $(CONSOLE_STAMP)

build lint test: console-frontend

build:
	$(CARGO) build --locked --manifest-path $(CURDIR)/Cargo.toml --bins -j $(JOBS)

lint: fmt-check
	$(CARGO) clippy --locked --manifest-path $(CURDIR)/Cargo.toml --workspace --all-targets --features adx-agent-store/test-memory -j $(JOBS) -- -D warnings

test:
	$(PYTHON) -m unittest discover -s $(CURDIR)/console -p terminal_helper_tests.py -v
	$(CARGO) test --locked --manifest-path $(CURDIR)/Cargo.toml --workspace --features adx-agent-store/test-memory -j $(JOBS) -- --test-threads=$(JOBS)

helm-test:
	$(PYTHON) -m unittest discover -s $(CURDIR)/deploy/helm/tests -v

# The SDK tests need httpx and websockets: sdk-deps.sh builds the interpreter
# they run on (a venv from the pinned set in build/ci/sdk-requirements.txt);
# sdk-deps-test.sh checks its venv-deletion safety first.
sdk-test:
	bash $(CURDIR)/build/ci/sdk-deps-test.sh
	"$$(PYTHON="$(PYTHON)" bash $(CURDIR)/build/ci/sdk-deps.sh)" -m unittest discover -s $(CURDIR)/sdk/python/tests -v

e2e-test:
	PYTHONPATH=$(CURDIR)/e2e:$(CURDIR)/../../build $(PYTHON) -m unittest discover -s $(CURDIR)/e2e/tests -v

check: build lint test helm-test sdk-test
	npm --prefix $(CONSOLE_FRONTEND) run lint
	npm --prefix $(CONSOLE_FRONTEND) test

release:
	JOBS=$(JOBS) PYTHON=$(PYTHON) bash $(CURDIR)/build/release.sh
