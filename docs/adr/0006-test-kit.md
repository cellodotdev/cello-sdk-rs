# 0006. Test kit behind a cargo feature

- Status: Accepted
- Date: 2026-12-10

## Context

Testing a handler needs an orchestrator. cello-sdk-go ships `worker/workertest` (an in-memory orchestrator and `Run`) and cello-sdk-ts ships a `./testing` entry point. The SDK's own runtime tests need a fake orchestrator anyway; making it public lets users test their handlers through the real worker runtime. In Rust, an in-process fake that a real `reqwest` client can reach needs an HTTP server on loopback.

## Decision

- Cargo feature `testkit` exposes `cello_sdk::testkit`: `FakeOrchestrator`, `TestTask`, `TaskResult`, `worker_builder()` and `run_task()`. Users enable it in `[dev-dependencies]`.
- The fake is a hyper 1 HTTP/1 server on `127.0.0.1:0`. `hyper` (`server`, `http1`), `hyper-util` (`tokio`) and `http-body-util` are optional dependencies of `cello-sdk`, enabled only by `testkit` (with `tokio/net`), and listed in `scripts/deps-allowlist.txt` as `crate:feature` entries. `scripts/deps-check.sh` fails when one becomes unconditional.
- hyper's server side is not compiled without the feature: `cargo tree -p cello-sdk -e normal,features -i hyper` lists no `hyper feature "server"`. reqwest brings the hyper client, `hyper-util` and `http-body-util` into the tree regardless; the feature only adds the server features and the SDK's own use of them.
- The SDK's own tests use the same fake (the dev-dependencies repeat the three crates so that `cargo test` needs no feature flag).
- The fake follows `worker-v1.md` at the release pinned in `cello.version`. A change of the protocol updates the fake in the same pull request.

## Consequences

- Handler tests exercise registration, polling, the result body and the drain, not only the handler function.
- The kit is a protocol double, not a second orchestrator: it does not run pipelines or apply stage policies.
- Tests that use real sockets should not pause the tokio clock: it advances while a loopback request is in flight and fires timeouts early.
