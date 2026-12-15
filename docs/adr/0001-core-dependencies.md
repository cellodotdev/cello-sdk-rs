# 0001. Core dependencies

- Status: Accepted
- Date: 2026-12-10

## Context

The Go core uses only the standard library (cello-sdk-go ADR 0001) and the TypeScript core has no runtime dependencies. Rust's standard library has no HTTP client and no async runtime, so the `cello-sdk` crate cannot do the same. Every dependency it takes is inherited by each service that uses the SDK, so the set must be small and fixed.

## Decision

`cello-sdk` has exactly these normal dependencies. `scripts/deps-check.sh` fails CI when another one appears.

- `tokio`: the async runtime (tasks, timers, signals, semaphores, files). Features: `rt`, `time`, `sync`, `macros`, `signal`, `fs`.
- `tokio-util`: `CancellationToken` for task and session cancellation.
- `reqwest`: the HTTP client, with `default-features = false` and the `rustls` feature. TLS is rustls with the aws-lc-rs provider and the platform verifier; there is no OpenSSL and no native-tls.
- `serde`: derive-based (de)serialization of wire types.
- `serde_json`: JSON, with `raw_value` so task input and output pass through byte for byte.
- `bytes`: cheap shared buffers for raw handler payloads.
- `tracing`: structured logs with snake_case fields; applications choose the subscriber.
- `thiserror`: derives `Error` for the SDK's error types.
- `jiff`: RFC 3339 timestamps for deadlines and API times.

Feature-gated dependencies are added by the issues that need them, each with its own ADR and an `crate:feature` allowlist entry. Adapters with heavy dependencies (Prometheus, OpenTelemetry) are separate crates.

## Consequences

- Adding a dependency to `cello-sdk` needs an ADR and an allowlist change in the same pull request.
- Users need a tokio runtime.
- reqwest pulls aws-lc-rs, which compiles C code: building needs a C compiler and, on some platforms, cmake.
