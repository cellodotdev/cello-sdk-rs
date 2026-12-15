# Changelog

All notable changes to this workspace are recorded here, following [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning](https://semver.org/). Every crate of the workspace is released with the same version.

## [Unreleased]

### Changed

- The release workflow publishes to crates.io only through trusted publishing; the bootstrap token fallback is gone.

## [0.2.1] - 2026-12-15

### Added

- Published to crates.io with trusted publishing: `cello-sdk`, `cello-sdk-otel` and `cello-sdk-prometheus` (`cargo add cello-sdk`). The git tag dependency keeps working.

## [0.2.0] - 2026-12-14

### Changed

- Public at `github.com/cellodotdev/cello-sdk-rs` under the Apache License 2.0; depend on a git tag without credentials. Tested against cello 0.3.0.

## [0.1.0] - 2026-12-10

### Added

- Cargo workspace with the `cello-sdk` crate, a pinned toolchain, a dependency allowlist enforced by `scripts/deps-check.sh`, `cargo deny` checks and a CI `check` job.
- Worker runtime (`cello_sdk::worker`): `Worker::builder()`, raw handlers (`handle_raw`) and `Worker::run`. Registers with protocol 1.0 and 1.1, heartbeats, long-polls, reports results with retries, fetches and uploads payloads by reference, survives `503` answers and registers again after a lost session. Handler panics are reported as failed results.
- Task metadata, deadlines and cancellation: `TaskContext` exposes `deadline`, `traceparent`, `tracestate` and the run origin fields, `TaskContext::current()` finds the running handler's context, and `cancelled()`, `is_cancelled()` and `cancel_reason()` report why a handler should stop (`CancelReason`: deadline, stop list, lost session, shutdown). A handler that ignores cancellation is aborted after two seconds.
- Outcomes: handlers return `NonRetryable` to end a task for good, and `Retry::after`, `Retry::counted` or `Retry::rate_limited` to ask for another delivery (optionally pausing the stage). The runtime finds them anywhere in an error's `source()` chain, and downgrades them to a plain failure, with an `outcome downgraded` warning, when the orchestrator does not advertise `result-retry` or `stage-pause`.
- Typed handlers: `Worker::handle(name, handler)` decodes the input as `In` and encodes the output as `Out`. Input that does not decode fails the task for good with a message that names the type and position, never the values. Task names are validated when handlers are registered.
- `examples/hello`: a complete worker in 19 lines.
- Capacity, per-task limits and queue scope: `WorkerBuilder::capacity` and `scope`, overridden by `CELLO_WORKER_CAPACITY`, `CELLO_WORKER_NAMESPACE` and `CELLO_WORKER_PIPELINE`; `Registration::limit(n)` gives a task its own registration (ADR 0002).
- Graceful shutdown: `shutdown_signal()` resolves on the first SIGTERM or SIGINT. When the shutdown future given to `Worker::run` completes, the worker stops polling, drains, waits for running handlers up to the drain timeout (`WorkerBuilder::drain_timeout`, `CELLO_WORKER_DRAIN_TIMEOUT_SECONDS`, default 20 s), cancels the rest with `CancelReason::Shutdown` and deregisters. `WorkerBuilder::on_shutdown` registers cleanup hooks.
- Credentials: `CredentialSource`, `TokenFile` (read again for every request, so kubelet rotation needs no restart), `StaticToken` and `credentials_from_env()` (`CELLO_TOKEN_FILE` over `CELLO_TOKEN`). `WorkerBuilder::credentials` and `no_credentials` override the environment. Every request carries `Authorization: Bearer <token>`; tokens never appear in logs, errors or `Debug`. A 401 or 403 ends `Worker::run` (`ErrorKind::Unauthorized`, `ErrorKind::Forbidden`) without a retry.
- Test kit (feature `testkit`, ADR 0006): `cello_sdk::testkit` with `FakeOrchestrator` (an in-process orchestrator on loopback with `enqueue`, `fail_next`, `stop`, `forget_workers`, recorded requests and results), `run_task` and `TaskResult` assertions, for testing handlers through the real worker runtime.
- Observability: `tracing` events and a `task` span per task with `worker_id`, `task_id`, `task_name`, `attempt`, `run_id`, `pipeline` and `stage`; `Metrics` (`WorkerBuilder::metrics`), `Interceptor` (`WorkerBuilder::interceptor`, the first registered is the outermost) and `WorkerBuilder::on_failure`, called once per failed result.
- `cello-sdk-prometheus`: `WorkerMetrics` exports `cello_worker_task_results_total`, `cello_worker_task_duration_seconds` and `cello_worker_tasks_in_flight` (ADR 0004).
- `cello-sdk-otel`: `TraceInterceptor` runs handlers in a consumer span `handle <task name>` that continues the task's `traceparent` and `tracestate` (ADR 0005).
- Pipelines in Rust (feature `pipeline`, ADR 0003): `cello_sdk::pipeline` has types for the whole `cello.dev/v1alpha1` spec of cello 0.2.0, including every field of a stage's `worker` block, `Pipeline::validate()` with manifest field paths for every violation, and `to_yaml`, `write_dir` and `main` to generate manifests. `examples/pipelines` runs a Rust worker image as managed stages; `make test-crd` validates generated manifests against the pinned CRD in a kind cluster.
- Orchestrator client (`cello_sdk::client`): `Client` with one method per operation of the orchestrator API (`list_pipelines`, `get_pipeline`, `trigger_run`, `list_queues`, `list_runs`, `get_run`, `list_run_events`, `list_run_tasks`, `cancel_run`, `retry_run`, `list_audit_records`, `enqueue_task`, `get_task`) and `list_workers`, `wait_run`, typed schemas that keep unknown enum values, and `Error` with `kind()`, `status()`, `code()` and `retry_after()`. The `OPERATIONS` table is checked against the pinned OpenAPI documents by a contract test. `examples/trigger` triggers a run and waits for it.
- Conformance: `conformance/worker` is the worker cello's protocol conformance runner tests, with the `no-heartbeat` and `bad-result` faults; `make conformance` and `make conformance-negative` run the suite against the release in `cello.version`, and CI uploads the report.
- End to end: `examples/pipeline-worker` is the worker image of the example `squares` pipeline, and `make e2e` runs it on a kind cluster with the cello chart of the release in `cello.version`: managed Deployments under the hardened defaults, authentication through the token file, the queue scope, and a run triggered with the Rust client that ends `succeeded`. A CI job runs it on pushes to `main` and manually.
- Single-task lifecycle: `Lifecycle::SingleTask` with `WorkerBuilder::lifecycle` registers as `single-task` with capacity 1, handles one task and returns `Stopped::TaskReported(ResultStatus)` once the orchestrator accepted the result, without deregistering. Capacity other than 1 and per-task limits fail at build time; a lost session, a refused result and a shutdown before the task was reported are errors (`ErrorKind::SessionLost`, `Rejected`, `Shutdown`).
- `cello_sdk::worker::main(worker)` runs a worker until SIGTERM or SIGINT and maps the outcome to an exit status for Kubernetes Jobs: 0 succeeded, 1 retryable failure or retry, 3 non-retryable failure, 2 any error.
- `examples/single-task` and the `shout` pipeline of `examples/pipelines` (Job mode), which `make e2e` runs.
- Release tooling: `.github/workflows/release.yml` runs the CI jobs on a `v*` tag, checks that the workspace version equals the tag and that this changelog has an entry for it, attaches the rustdoc as `cello-sdk-rs-<version>-api-docs.tar.gz` and creates the GitHub Release with generated notes (`--prerelease` for suffixed tags). `scripts/consumer-test.sh <tag>` builds the code of `examples/hello` against a tag as a git dependency.
- Runnable examples in the rustdoc of the `worker`, `client`, `pipeline` and `testkit` modules.

[Unreleased]: https://github.com/cellodotdev/cello-sdk-rs/compare/v0.2.1...HEAD
[0.2.1]: https://github.com/cellodotdev/cello-sdk-rs/releases/tag/v0.2.1
[0.2.0]: https://github.com/cellodotdev/cello-sdk-rs/releases/tag/v0.2.0
