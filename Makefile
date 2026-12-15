# Make tools resolvable without shell activation of mise.
MISE_PATH := $(shell mise bin-paths 2>/dev/null | paste -sd: -)
export PATH := $(if $(MISE_PATH),$(MISE_PATH):)$(PATH)

# GNU make 3.81 (macOS /usr/bin/make) execs shell-metachar-free recipe lines directly,
# searching the PATH it started with, not the one exported above. `env` does the lookup
# with the exported PATH, so mise tools win over rbenv/nvm shims of the same name.
EXEC := env

.DEFAULT_GOAL := help

.PHONY: help check fmt fmt-check lint test test-crd doc deps-check deny actionlint pin-cello conformance conformance-negative e2e

help: ## Show this help
	@grep -hE '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

check: fmt-check lint test doc deps-check ## Format check, lint, test, docs and dependency allowlist

fmt: ## Format the Rust code
	$(EXEC) cargo fmt --all

fmt-check: ## Fail when the Rust code is not formatted
	$(EXEC) cargo fmt --all --check

lint: ## Clippy on every target and feature with warnings denied
	$(EXEC) cargo clippy --workspace --all-targets --all-features -- -D warnings

test: ## Run the tests of every crate
	$(EXEC) cargo test --workspace --all-features

test-crd: ## Validate the generated manifests against the pinned Pipeline CRD in a kind cluster
	scripts/crd-test.sh

doc: ## Build the API docs with warnings denied
	RUSTDOCFLAGS="-D warnings" $(EXEC) cargo doc --workspace --all-features --no-deps

deps-check: ## Fail when cello-sdk depends on a crate outside the allowlist
	scripts/deps-check.sh

deny: ## Check advisories and licenses of the dependency tree
	$(EXEC) cargo deny check advisories licenses

actionlint: ## Lint the GitHub Actions workflows
	$(EXEC) actionlint

conformance: ## Run cello's conformance suite against the SDK worker (CELLO_SRC=<checkout> builds cello locally)
	scripts/conformance.sh reference

conformance-negative: ## Check that workers with a broken heartbeat or result fail the matching scenarios
	scripts/conformance.sh negative

e2e: ## Run a Rust pipeline on a kind cluster with the cello chart (E2E_KEEP=1 keeps the cluster)
	scripts/e2e.sh

pin-cello: ## Pin the cello version: make pin-cello version=<tag> src=<checkout at that tag>
	scripts/pin-cello.sh $(version) $(src)
