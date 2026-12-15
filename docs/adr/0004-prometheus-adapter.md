# 0004. Prometheus adapter in a separate crate

- Status: Accepted
- Date: 2026-12-10

## Context

Workers run in services that already expose Prometheus metrics. The core crate has a fixed dependency allowlist (ADR 0001), so it cannot depend on a Prometheus client. It needs a way to hand task events to whatever metrics system the service uses.

## Decision

- The core defines `worker::Metrics` (`task_started`, `task_finished` with a `TaskStatus`) with a no-op default, set with `WorkerBuilder::metrics`.
- `crates/cello-sdk-prometheus` (package `cello-sdk-prometheus`) depends on `cello-sdk` and `prometheus-client` 0.26. `WorkerMetrics::new(&mut Registry)` registers `cello_worker_task_results_total{task_name,status}`, `cello_worker_task_duration_seconds{task_name,status}` (Go's `DefBuckets`) and `cello_worker_tasks_in_flight{task_name}`, the names and labels of cello-sdk-go's `celloprom`.
- `prometheus-client` rather than the `prometheus` crate: it is the OpenMetrics-native client, type-safe, and has no global registry.
- The crate is a workspace member with `publish = false`, released with the same version as `cello-sdk`; `cello-sdk` never depends on it, so the allowlist is unchanged.

## Consequences

- Consumers who do not use Prometheus never see the dependency.
- Labels are bounded by task names and four statuses, so cardinality does not grow with traffic.
