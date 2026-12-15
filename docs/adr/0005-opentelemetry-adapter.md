# 0005. OpenTelemetry adapter in a separate crate

- Status: Accepted
- Date: 2026-12-10

## Context

Tasks of a pipeline run carry the W3C `traceparent` (and `tracestate`) of their delivery (feature `trace-context`). Services that trace want a span per handler that continues that trace. The core crate has a fixed dependency allowlist (ADR 0001), so it cannot depend on OpenTelemetry.

## Decision

- The core defines `worker::Interceptor`, which wraps handler calls (the first registered is the outermost), and exposes `traceparent()` and `tracestate()` on `TaskContext`. It only emits `tracing` events and spans of its own.
- `crates/cello-sdk-otel` (package `cello-sdk-otel`) depends on `cello-sdk` and the `opentelemetry` 0.33 API crate (feature `trace`). `TraceInterceptor` starts a consumer span `handle <task name>` whose remote parent comes from the task's `traceparent` and `tracestate`, and runs the handler under the span's context. The API crate has no W3C propagator, so the header is parsed in the adapter, which avoids a dependency on the OpenTelemetry SDK crate. An invalid `traceparent` starts a root span.
- The SDK crate `opentelemetry_sdk` (features `testing`, `trace`) is a dev-dependency, for the in-memory exporter in the tests.
- The crate is a workspace member published to crates.io, released with the same version as `cello-sdk`; `cello-sdk` never depends on it, so the allowlist is unchanged.

## Consequences

- Consumers who do not trace never see the dependency.
- The span attributes match cello-sdk-go's `cellootel`: `cello.task.id`, `cello.task.name`, `cello.task.attempt`, `cello.worker.id`, and for pipeline tasks `cello.run.id`, `cello.pipeline`, `cello.stage`.
