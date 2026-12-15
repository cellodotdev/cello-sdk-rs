# AGENTS.md

Single source of agent rules for this repo. Humans: see `README.md`.

## Project

`cello-sdk-rs` is the Rust SDK for Cello (`github.com/cellodotdev/cello`): a worker runtime, pipeline manifests declared in Rust, and an orchestrator client.
Protocol behaviour is defined by cello's `docs/protocol/worker-v1.md` and `docs/protocol/orchestrator-v1.openapi.yaml`; the SDK follows those documents and does not redefine them.

## Repo map

```
crates/cello-sdk/                 lib cello_sdk (features: testkit, pipeline)
  src/worker/                     worker runtime: Worker/WorkerBuilder, session loop (session.rs), result bodies, TaskContext, Error
  src/client/                     orchestrator API client: one method per operation (ops.rs), OPERATIONS table, schema types (types.rs), Error
  src/transport.rs protocol.rs    HTTP transport shared by worker and client; wire types of the worker protocol
  src/env.rs                      EnvLookup: all environment reads go through it
  src/pipeline/                   (feature pipeline) Pipeline types, validation, cron, manifest generator; core_v1.rs holds the hand-written Kubernetes types (ADR 0003)
  src/testkit/                    public test kit (feature testkit): FakeOrchestrator (hyper on 127.0.0.1:0), run_task; the runtime tests use it
crates/cello-sdk-prometheus/       Prometheus metrics adapter (prometheus-client), ADR 0004
crates/cello-sdk-otel/             OpenTelemetry interceptor (opentelemetry API), ADR 0005
conformance/worker/                the worker cello's conformance runner tests; faults.rs is CONFORMANCE_FAULT; Dockerfile is the image recipe of every worker in this repo
examples/hello/                   a complete worker with one typed handler (at most 20 lines of main.rs)
examples/pipeline-worker/          the worker image of the example pipeline: `/worker generate|square` registers one handler
examples/single-task/             a single-task worker for a Job-mode stage; its main is `cello_sdk::worker::main`
examples/trigger/                 triggers a pipeline run and waits for it
examples/pipelines/               lib + bin: manifests of a pipeline that runs a Rust worker image; testdata/pipelines.yaml is its snapshot (UPDATE_SNAPSHOTS=1)
test/contract/testdata/            the pinned OpenAPI documents the client's operation table is checked against (scripts/pin-cello.sh only)
test/e2e/                         e2e-check (asserts tasks, workers, scope and pods of a run) and cello/, the cello files scripts/e2e.sh installs from (scripts/pin-cello.sh only)
test/crd/                         crd-fixtures: writes the manifests that scripts/crd-test.sh validates; testdata/ is the pinned CRD (scripts/pin-cello.sh only)
docs/adr/                         architecture decision records
scripts/                          deps-allowlist.txt, deps-check.sh, pin-cello.sh, crd-test.sh, conformance.sh, e2e.sh, consumer-test.sh
cello.version                     the cello release the SDK is tested against
Cargo.toml                        workspace: one shared version, explicit member list
rust-toolchain.toml mise.toml     pinned Rust toolchain; non-Cargo tools
deny.toml                         cargo-deny licenses and advisories
```

Later issues add `crates/cello-sdk-prometheus`, `crates/cello-sdk-otel`, `examples/`, `conformance/worker/`, `test/crd/`, `test/e2e/` and more scripts; each updates this map.

## Commands

`make check | fmt | fmt-check | lint | test | test-crd | conformance | conformance-negative | e2e | doc | deps-check | deny | actionlint | pin-cello version=<tag> src=<checkout> | help`

Run `make check` and `make deny` before declaring work done; both must pass.

## Hard guardrails

MUST / NEVER. Violations are bugs.

- **Adapters:** Prometheus and OpenTelemetry live in their own crates; `cello-sdk` never depends on them (`cargo tree -p cello-sdk --all-features -e normal` lists neither).
- **Core dependencies:** `cello-sdk` has only the normal dependencies in `scripts/deps-allowlist.txt`. A new one needs an ADR in `docs/adr/` and an allowlist entry in the same change; feature-gated ones use `crate:feature` entries.
- **Protocol:** follow cello's `worker-v1.md`. Features negotiated at registration gate what the worker sends.
- **Secrets:** a credential is never logged, printed, put in an error message or in a `Debug` impl. Task input and output are not either.
- **Modules:** NEVER create modules named `util`, `common`, `helpers`, `shared`, `misc`.
- **No unsafe:** `unsafe_code` is forbidden. Because `std::env::set_var` is unsafe in edition 2024, tests never set environment variables; code reads the environment through the crate-private `EnvLookup` so tests can inject a map.
- **No panics in library code:** `unwrap`/`expect` are denied by clippy outside tests.
- **Protocol fidelity:** the fake orchestrator in `src/testkit/` follows `worker-v1.md`; change it in the same pull request as the pinned protocol.
- **Generated files:** `test/crd/testdata/*.yaml`, `test/contract/testdata/*.yaml` and `test/e2e/cello/**` change only through `scripts/pin-cello.sh`.
- **Client contract:** a new or changed API operation updates `client::OPERATIONS`; `cargo test -p cello-sdk --test contract` compares it with the pinned OpenAPI documents.

## Readability & change hygiene

- Small PRs, one concern each; one commit per issue in an epic.
- Functions do one thing; early returns.
- Comments explain why, not what.
- Delete dead code; never comment it out.
- No TODOs without an issue link.
- Update `README.md` and this file when commands or layout change; record decisions as ADRs (copy `docs/adr/0000-template.md`).
- Every user-visible change goes under `## [Unreleased]` in `CHANGELOG.md`.
- Releases are tags `vX.Y.Z`: set the workspace version, move the changelog entries under `## [X.Y.Z]`, add the README compatibility row, then tag; `.github/workflows/release.yml` verifies all three.

## Conventions quick reference

- Error text is `<area>: <op>: <detail>` (`worker:`, `client:`, `pipeline:`, `cello:` for credentials), matching cello-sdk-go. Error types implement `std::error::Error` with `source()` chained.
- `tracing` only (no `println!` in library code), snake_case field names: `worker_id`, `task_id`, `task_name`, `attempt`, `run_id`, `pipeline`, `stage`. One `task` span per task; events `registered`, `task claimed`, `result reported`, `task released`, `draining`, `drained`, `deregistered`.
- Async code assumes tokio; cancellation uses `tokio_util::sync::CancellationToken`.
- No global mutable state; constructor injection.
- Tests: runtime tests run a worker against the in-crate fake orchestrator on the real clock. A paused tokio clock advances while a loopback request is still in flight and fires timeouts early, so shorten backoffs through the builder (`result_retry`, `register_backoff`) and the fake's `fail_next_after` instead. Integration-test files under `tests/` start with `#![allow(clippy::unwrap_used, clippy::expect_used)]`.
- Every crate root has a `//!` doc.
