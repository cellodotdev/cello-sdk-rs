# cello-sdk-rs

Rust SDK for [cello](https://github.com/cellodotdev/cello): a worker runtime, pipeline manifests declared in Rust, and an orchestrator client. Go and TypeScript have equivalents in `cello-sdk-go` and `cello-sdk-ts`.

Protocol behaviour is defined by cello's `docs/protocol/worker-v1.md` and `docs/protocol/orchestrator-v1.openapi.yaml`; the SDK follows those documents and does not redefine them.

Tested against cello 0.3.0 (`cello.version`): CI runs cello's protocol conformance suite against the SDK's worker (`make conformance`).

## Compatibility

| SDK version | Worker protocol | Tested against cello | Pipeline CRD |
| --- | --- | --- | --- |
| `v0.2.1` | 1.0, 1.1 | `0.3.0` | `cello.dev/v1alpha1` |

"Tested against" is the cello release in `cello.version`, which `make conformance` and `make e2e` run the SDK against. Every tag of the workspace shares one version; its notes are in [CHANGELOG.md](CHANGELOG.md). Pushing a tag `vX.Y.Z` runs the CI jobs and creates the GitHub Release (`.github/workflows/release.yml`); `scripts/consumer-test.sh vX.Y.Z` checks that the tag builds as a git dependency from a clean directory.

## Requirements

- Rust 1.100 or newer (the workspace sets `rust-version = "1.100"`; `rust-toolchain.toml` pins 1.100.1).
- A [tokio](https://tokio.rs) runtime. Every async API of the SDK must be called from inside one.
- A C compiler (and cmake on some platforms) to build `aws-lc-rs`, the TLS provider of `reqwest`'s `rustls` feature.

## Installing

The crates are published to [crates.io](https://crates.io): `cello-sdk`, `cello-sdk-otel` and `cello-sdk-prometheus`.

```sh
cargo add cello-sdk
```

To track unreleased work, depend on a git tag or branch instead:

```toml
[dependencies]
cello-sdk = { git = "https://github.com/cellodotdev/cello-sdk-rs", tag = "vX.Y.Z" }
```

## Worker

```rust,ignore
let mut worker = Worker::builder().build()?; // CELLO_ORCHESTRATOR_URL
worker.handle("greet", |_ctx: TaskContext, name: String| async move {
    Ok::<_, Infallible>(format!("hello {name}"))
})?;
worker.run(shutdown_signal()).await?;
```

`Worker::handle` takes a typed handler `(TaskContext, In) -> Result<Out, E>`; `handle_raw` takes and returns bytes of JSON. Input that does not decode fails the task for good, with a message that names the type but not the values. See `examples/hello` for a complete worker.

`Worker::run` registers, heartbeats and polls; each task runs its handler on its own tokio task. Delivery is at-least-once: handlers must be idempotent. A handler panic is reported as a failed result and the worker keeps polling. Error messages are stored with the run: never put task input or output into one. Handlers are cancelled (`ctx.cancelled()`, `ctx.cancel_reason()`) when their deadline passes, the orchestrator stops the task, the session is lost or the worker shuts down; one that does not return within two seconds is aborted at its next await, so keep handlers cancel-safe. Return `NonRetryable` to end a task for good or `Retry` to ask for another delivery; both are recognised anywhere in the error's `source()` chain. See the rustdoc of `cello_sdk::worker`.

## Observability

The worker logs with `tracing` (snake_case fields `worker_id`, `task_id`, `task_name`, `attempt`, `run_id`, `pipeline`, `stage`; one `task` span per task) and takes three hooks on the builder:

- `metrics(impl Metrics)`: `task_started` and `task_finished(name, status, duration)`. `cello-sdk-prometheus` implements it with `cello_worker_task_results_total{task_name,status}`, `cello_worker_task_duration_seconds{task_name,status}` and `cello_worker_tasks_in_flight{task_name}`.
- `interceptor(impl Interceptor)`: wraps handler calls; the first one registered is the outermost. `cello-sdk-otel` provides `TraceInterceptor`, a consumer span `handle <task name>` that continues the task's `traceparent`.
- `on_failure(|ctx, err| ..)`: called once per result about to be sent as `failed` (not for `retry`), for error reporters such as Sentry.

## Testing handlers

Enable the `testkit` feature in `[dev-dependencies]`. `run_task` runs one task through the real worker runtime against an in-process fake orchestrator and returns the recorded result:

```rust,ignore
let mut worker = testkit::worker_builder().build()?;
worker.handle("greet", greet)?;
let result = testkit::run_task(worker, TestTask::new("greet", json!({"name": "ada"}))).await;
result.assert_succeeded();
```

`FakeOrchestrator` is the fake underneath, for tests with several tasks, injected failures (`fail_next`), stopped tasks (`stop`) or lost sessions (`forget_workers`). See the rustdoc of `cello_sdk::testkit`.

## Authentication

Every request carries `Authorization: Bearer <token>`: a Kubernetes ServiceAccount token whose audience includes the orchestrator's `AUTH_AUDIENCE` (default `cello`). The worker reads it from the file named by `CELLO_TOKEN_FILE`, read again for every request so that the kubelet's rotation needs no restart, else from `CELLO_TOKEN`. Pods that the orchestrator runs for a stage get the file mounted at `/var/run/secrets/cello.dev/serviceaccount/token` and the variable set; hand-run workers set `CELLO_TOKEN`. `WorkerBuilder::credentials(..)` overrides the environment and `no_credentials()` sends nothing.

A 401 or 403 answer ends `Worker::run` with `ErrorKind::Unauthorized` or `ErrorKind::Forbidden`: restart the process, which registers a new session. A token never appears in a log line, an error or a `Debug` output.

## Shutdown

`Worker::run(shutdown)` takes any future; `shutdown_signal()` completes on the first SIGTERM or SIGINT. Then the worker stops polling, asks the orchestrator to drain it, lets running handlers finish and report (up to `drain_timeout`, default 20 s, overridden by `CELLO_WORKER_DRAIN_TIMEOUT_SECONDS`, which managed pods get set), cancels the rest with `CancelReason::Shutdown`, deregisters (unfinished tasks go back to the queue uncounted), runs the `on_shutdown` hooks and returns `Stopped::Shutdown`. The caller owns the process exit.

## Single-task workers

A stage in Job mode runs one pod per queued task, and the pod must handle one task and exit. Build such a worker with `Worker::builder().lifecycle(Lifecycle::SingleTask)` and end `main` with `cello_sdk::worker::main(worker).await`, which runs until SIGTERM or SIGINT and returns the exit status a Kubernetes Job reads:

| Exit status | Meaning |
| --- | --- |
| 0 | the task succeeded |
| 1 | the task failed with a retryable error, or asked for a retry |
| 3 | the task failed with a `NonRetryable` error |
| 2 | anything else: invalid configuration, a rejected registration or result, a lost session, a shutdown before the task was reported |

The worker registers as `single-task` with capacity 1 (`CELLO_WORKER_CAPACITY` other than 1, or `capacity(n)` with n other than 1, fails `build()`, and so does `limit`), polls until it has a task, and when the orchestrator accepts the result returns `Stopped::TaskReported(status)` without deregistering: the orchestrator removes the worker itself. It never registers again, and a shutdown before the task was reported is an error (exit 2) after the normal drain, so a Job does not count an unfinished task as done. See `examples/single-task`.

## Capacity, limits and scope

- **Capacity**: `WorkerBuilder::capacity(n)` (default 1, range 1 to 1024) is how many tasks the shared registration runs at once. `CELLO_WORKER_CAPACITY` overrides it; an invalid value fails `build()`.
- **Limits**: `worker.handle("extract", f)?.limit(3)?` gives that task name a registration of its own with capacity 3. Tasks without a limit share the registration with the worker capacity. The orchestrator enforces each limit when it assigns tasks, so a process runs at most `capacity + sum(limits)` tasks at once. A worker with limits shows up as several workers in `GET /v1/workers` ([ADR 0002](docs/adr/0002-task-pools.md)).
- **Scope**: `WorkerBuilder::scope(namespace, pipeline)` restricts the worker to the queue of one pipeline; every registration sends it. `CELLO_WORKER_NAMESPACE` and `CELLO_WORKER_PIPELINE` together override it, and one alone is an error. The namespace must be a DNS-1123 label and the pipeline a DNS-1123 subdomain. An orchestrator that authorizes by namespace (cello 0.2.0 and later) refuses a registration without scope unless the ServiceAccount is cluster-wide.
- Empty environment variables count as unset.

Pods that the orchestrator runs for a pipeline stage get `CELLO_WORKER_CAPACITY`, `CELLO_WORKER_NAMESPACE` and `CELLO_WORKER_PIPELINE` injected, so a worker built with `Worker::builder().build()` needs no setup there.

## Client

`cello_sdk::client::Client` calls the orchestrator's `/v1` API: one method per operation of `orchestrator-v1.openapi.yaml` and `listWorkers`, named after the operation (`trigger_run`, `get_run`, `list_runs`, `list_run_tasks`, `list_workers`, ...). `Client::builder().build()` reads `CELLO_ORCHESTRATOR_URL` and the credentials from the environment (Authentication above).

```rust,ignore
let client = Client::builder().build()?;
let options = TriggerOptions {
    input: Some(json!({"count": 6})),
    idempotency_key: Some("nightly-2026-12-10".into()),
    ..TriggerOptions::default()
};
let (run, created) = client.trigger_run("examples", "squares", &options).await?; // created: 201 vs 200
let run = tokio::time::timeout(Duration::from_secs(300), client.wait_run(&run.id)).await??;
```

Errors have a `kind()` (`NotFound`, `Conflict`, `Unauthorized`, `Forbidden`, `RateLimited`, `Unavailable`, `Rejected`, ...), `status()`, `code()` and `retry_after()`. Calls are never retried automatically, a trigger least of all: use an idempotency key and retry yourself. `wait_run` polls every 2 seconds, retries an `Unavailable` answer at the next tick, and has no deadline of its own. Task payloads are returned only to callers on the orchestrator's payload allow list. `examples/trigger` is a command line around `trigger_run` and `wait_run`.

## Pipelines

With the feature `pipeline`, `cello_sdk::pipeline` declares `cello.dev/v1alpha1` Pipelines in Rust and generates their manifests. See `examples/pipelines`:

```rust,ignore
let pipeline = Pipeline::new("squares")
    .namespace("examples")
    .schedule("0 3 * * *")
    .stage(Stage::new("square", image).command(["/worker", "square"]).worker(Worker::deployment(1, 3).capacity(2)));
std::process::exit(cello_sdk::pipeline::main(&[pipeline]).into()) // prints YAML, or -o <dir>
```

`main` prints the manifests, or with `-o <dir>` writes `<namespace>.<name>.yaml` files; it exits 0, 1 on a validation or write error (nothing is written), 2 on bad flags. `Pipeline::validate()` reports every violation with its manifest field path, for example `spec.stages[1].worker.replicas`. `fanOut: PerAvailableWorker` is accepted with a deprecation warning.

| Rust | Manifest |
| --- | --- |
| `Pipeline { name, namespace, labels, annotations }` | `metadata.name`, `.namespace`, `.labels`, `.annotations` |
| `Pipeline { schedule, suspend, history_limit, concurrency_policy, run_timeout, stages }` | `spec.schedule`, `.suspend`, `.historyLimit`, `.concurrencyPolicy`, `.runTimeout`, `.stages` |
| `Stage { name, image, command, fan_out, batch_size, max_parallel, failure_policy, max_failed_percent, timeout }` | `spec.stages[].name`, `.image`, `.command`, `.fanOut`, `.batchSize`, `.maxParallel`, `.failurePolicy`, `.maxFailedPercent`, `.timeout` |
| `Stage { retry: Retry { max_attempts, backoff: Backoff { kind, initial, max } } }` | `spec.stages[].retry.maxAttempts`, `.backoff.type`, `.initial`, `.max` |
| `Stage { rate_limit: RateLimit { max, period, pause: RateLimitPause { initial, max } } }` | `spec.stages[].rateLimit.max`, `.period`, `.pause.initial`, `.pause.max` |
| `Stage { worker: Worker { mode, replicas, capacity, env, env_from, resources, service_account_name, image_pull_secrets, node_selector, tolerations, termination_grace_period_seconds, pod_labels, pod_annotations, pod_security_context, security_context } }` | `spec.stages[].worker.mode`, `.replicas.min/max`, `.capacity`, `.env`, `.envFrom`, `.resources`, `.serviceAccountName`, `.imagePullSecrets[].name`, `.nodeSelector`, `.tolerations`, `.terminationGracePeriodSeconds`, `.podLabels`, `.podAnnotations`, `.podSecurityContext`, `.securityContext` |

Durations are `std::time::Duration`, written in Go's format (`1m30s`) and at least one second. The Kubernetes types of the `worker` block are in `pipeline::core_v1`, written by hand from the CRD (ADR 0003).

### Hosting a Rust worker as a managed stage

A stage with a `worker` block makes the orchestrator run the stage image: a Deployment whose replicas follow the queue (`Worker::deployment(min, max)`), or one Job per task (`Worker::job()`, which needs the stage's `max_parallel`; the worker must use the single-task lifecycle).

- **Hardened by default** (cello 0.2.0): uid and gid 65532, the runtime's default seccomp profile, a read-only root filesystem, all capabilities dropped, a writable `/tmp`. The image must run as that user and write only to `/tmp`; `pod_security_context` and `security_context` replace the defaults (they are not merged) for an image that needs more.
- **Injected variables**: `CELLO_ORCHESTRATOR_URL`, `CELLO_WORKER_CAPACITY` (from `capacity`), `CELLO_WORKER_NAMESPACE` and `CELLO_WORKER_PIPELINE` (the queue scope), `CELLO_WORKER_DRAIN_TIMEOUT_SECONDS`, and `CELLO_TOKEN_FILE`. `Worker::builder().build()` reads them, so the worker needs no code for them. Names starting with `CELLO_` are rejected in `env` and `env_from`: the orchestrator's values win.
- **Token**: the pod gets a projected ServiceAccount token (audience `AUTH_AUDIENCE`, valid for one hour, rotated by the kubelet) at `/var/run/secrets/cello.dev/serviceaccount/token`, with `CELLO_TOKEN_FILE` pointing to it. The worker reads the file again for every request.

## Conformance

`conformance/worker` is the worker that cello's conformance runner tests (`echo`, `fail`, `fatal`, `flaky`, `sleep`). `make conformance` pulls the orchestrator and runner images of the release in `cello.version` (`CELLO_SRC=<cello checkout at that tag>` builds them locally instead), builds the worker image and runs all 11 scenarios. `make conformance-negative` checks that `CONFORMANCE_FAULT=no-heartbeat` fails `heartbeat` and `CONFORMANCE_FAULT=bad-result` fails `result`. To upgrade cello: `make pin-cello version=<tag> src=<checkout at that tag>`; `cello.version` is the only place the release is named.

The worker image recipe, `conformance/worker/Dockerfile`, is shared by the example workers (`--build-arg PACKAGE=<package>`): `rust:1.100.1-bookworm` builds, `gcr.io/distroless/cc-debian12:nonroot` (uid 65532, the managed-pod default) runs.

## End to end

`make e2e` creates a kind cluster (deleted afterwards unless `E2E_KEEP=1`), installs Postgres and the chart `oci://ghcr.io/cellodotdev/charts/cello` of the release in `cello.version`, loads the example worker image (`examples/pipeline-worker`, built from the shared Dockerfile), applies the manifest that `examples/pipelines` generates, waits for `Accepted` and `WorkersReady`, triggers a run with `examples/trigger` using a ServiceAccount token (audience `cello`) and waits until it `succeeded`. A second pipeline, `shout`, runs the single-task example (`examples/single-task`) as a Job-mode stage, and its run must succeed too. It then checks that the worker pods run as uid 65532 with a read-only root filesystem and `CELLO_TOKEN_FILE`, and that `e2e-check` finds every fan-out task on a worker pod of the stage that registered with the pipeline's scope. CI runs it on pushes to `main` and manually, not on pull requests.

## Development

```sh
make check      # fmt-check, lint, test, doc, deps-check
make deny       # cargo deny: advisories and licenses
make actionlint # lint the workflows
make conformance # cello's protocol conformance suite against conformance/worker
make conformance-negative # a worker with no heartbeats or a malformed result must fail
make help       # every target
```

`mise.toml` pins `actionlint` and `cargo-deny`. mise has no macOS x86_64 build of `cargo-deny`; there, run `cargo install cargo-deny --locked --version 0.22.3`.

The core crate's dependencies are an allowlist (`scripts/deps-allowlist.txt`, `docs/adr/0001-core-dependencies.md`); `scripts/deps-check.sh` enforces it.

## Layout

See [AGENTS.md](AGENTS.md#repo-map).

## License

Licensed under the [Apache License 2.0](LICENSE). Copyright 2026 The Cello Authors.
