# 0002. One registration per limited task

- Status: Accepted
- Date: 2026-12-10

## Context

Services run several task names in one process and want a different concurrency for each: eight stages in one worker, four of them for one expensive task. Worker protocol 1.1 has one `capacity` per registration (1 to 1024), checked by the orchestrator at claim time as `capacity - assigned`. It has no field for a per-task capacity, and the SDK does not redefine the protocol (ADR 0001). cello-sdk-go (ADR 0002) and cello-sdk-ts solve this the same way.

## Decision

- `WorkerBuilder::capacity` (overridden by `CELLO_WORKER_CAPACITY`, which orchestrator-managed Deployments inject) is the capacity of the shared registration. It lists every task name registered without a limit.
- `Registration::limit(n)`, returned by `Worker::handle` and `handle_raw`, gives a task name a registration of its own with `capacity: n` and `tasks: [name]`. Each registration (a pool) registers, heartbeats, polls and registers again after a lost session on its own, under the same worker name. When every task is limited there is no shared pool. `Worker::run` drives the pools concurrently; the first fatal error ends all of them.
- Every pool sends the worker's queue scope (`scope(namespace, pipeline)`, overridden by `CELLO_WORKER_NAMESPACE` and `CELLO_WORKER_PIPELINE`).
- A process runs at most `capacity + sum(limits)` tasks at once. Across the cluster that is `replicas × (capacity + sum(limits))`, capped per stage by the stage's `maxParallel`.
- A worker with limits is several workers in `GET /v1/workers`. The conformance worker registers exactly once, so it uses no limit.

## Consequences

- The limit is enforced by the orchestrator, not by a semaphore in the SDK: a task the worker has no slot for is never assigned to it, so it cannot sit in the worker's memory while a lost-delivery clock runs.
- A future protocol field for per-task capacity would let the pools collapse into one registration without changing `limit`.
- The single-task lifecycle needs capacity 1 and a single registration, so it rejects `limit`.
