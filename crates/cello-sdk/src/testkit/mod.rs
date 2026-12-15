//! Test handlers without a real orchestrator.
//!
//! Enable the `testkit` feature of `cello-sdk` for your tests:
//!
//! ```toml
//! [dev-dependencies]
//! cello-sdk = { git = "https://github.com/cellodotdev/cello-sdk-rs", tag = "vX.Y.Z", features = ["testkit"] }
//! ```
//!
//! [`run_task`] is the shortest path. It runs one task through the real worker runtime against
//! a fresh [`FakeOrchestrator`] and returns the recorded [`TaskResult`], so a test covers
//! registration, polling and the result body, not just the handler function:
//!
//! ```
//! use cello_sdk::testkit::{TestTask, run_task, worker_builder};
//! use cello_sdk::worker::TaskContext;
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Deserialize)]
//! struct Greet {
//!     name: String,
//! }
//!
//! #[derive(Debug, PartialEq, Deserialize, Serialize)]
//! struct Greeting {
//!     message: String,
//! }
//!
//! async fn greet(ctx: TaskContext, input: Greet) -> Result<Greeting, std::convert::Infallible> {
//!     Ok(Greeting { message: format!("hello {}, attempt {}", input.name, ctx.attempt()) })
//! }
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let mut worker = worker_builder().build().unwrap();
//! worker.handle("greet", greet).unwrap();
//!
//! let task = TestTask { attempt: 2, ..TestTask::new("greet", serde_json::json!({"name": "ada"})) };
//! let result = run_task(worker, task).await;
//!
//! result.assert_succeeded();
//! assert_eq!(result.output::<Greeting>().message, "hello ada, attempt 2");
//! # }
//! ```
//!
//! [`FakeOrchestrator`] is the fake underneath, for tests that need more: several tasks,
//! failures injected with [`fail_next`](FakeOrchestrator::fail_next), a stopped task, a
//! forgotten session, the requests a worker made.
//!
//! # Fidelity
//!
//! The fake implements the worker routes of cello's `docs/protocol/worker-v1.md`: registration
//! with version negotiation and the field rules, the heartbeat with the stop list, long-polling
//! assignment (oldest first, up to the worker's capacity), results with the retry,
//! non-retryable and stage-pause outcomes, task deadlines (a task past its deadline fails with
//! message `timeout` and is listed in the next stop list), drain, input and output payloads by
//! reference, and deregistration. It serves on loopback only.
//!
//! It is a protocol double, not a second orchestrator: it does not run pipelines or apply stage
//! policies (retry backoff, rate limits and pauses, `maxParallel`), does not remove silent
//! workers, and does not implement `GET /v1/workers`. Request bodies are capped at
//! `maxInlineBytes`, and the output upload answers 413 without payload storage.

mod fake;
pub(crate) mod http;
mod result;

use std::collections::HashMap;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

pub use fake::{FakeBuilder, FakeOrchestrator, Registration, TestTask};
pub use http::RecordedRequest;
pub use result::TaskResult;

use crate::worker::{Worker, WorkerBuilder};

/// How long [`run_task`] waits for a result before it gives up.
const RESULT_TIMEOUT: Duration = Duration::from_secs(30);

/// A worker builder for tests: it reads no environment, sends no credentials, is named
/// `testkit` and drains for at most one second. Its base URL is a placeholder that
/// [`run_task`] replaces; to run the worker against your own [`FakeOrchestrator`], set
/// [`base_url`](WorkerBuilder::base_url).
pub fn worker_builder() -> WorkerBuilder {
    Worker::builder()
        .base_url("http://127.0.0.1")
        .name("testkit")
        .no_credentials()
        .drain_timeout(Duration::from_secs(1))
        .env(HashMap::new())
}

/// Runs one task through `worker` against a fresh [`FakeOrchestrator`] and returns the result
/// it recorded.
///
/// The worker's base URL is replaced by the fake's. The worker runs until the first result is
/// recorded, then shuts down. The fake has no payload storage limits that matter for small
/// tasks; use [`FakeOrchestrator::builder`] with
/// [`with_payload_limits`](FakeBuilder::with_payload_limits) to test payloads by reference.
///
/// A handler that fails produces a [`TaskResult`] with status `failed`; use
/// [`assert_failed`](TaskResult::assert_failed).
///
/// # Panics
///
/// When no result arrives: the worker stopped (for example because no handler is registered),
/// the task ended without a result because it timed out, or 30 seconds passed.
pub async fn run_task(mut worker: Worker, task: TestTask) -> TaskResult {
    let fake = FakeOrchestrator::start().await;
    worker.rebind(fake.url());
    let name = task.name.clone();
    let id = fake.enqueue(task);

    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let mut run = tokio::spawn(worker.run(async move { stopped.cancelled().await }));

    let result = tokio::select! {
        results = fake.wait_results(1) => Some(results.into_iter().next()),
        ended = &mut run => {
            let reason = match ended {
                Ok(Ok(stopped)) => format!("it returned {stopped:?}"),
                Ok(Err(err)) => format!("it stopped with: {err}"),
                Err(err) => format!("its task failed: {err}"),
            };
            panic!("testkit: the worker stopped before task {name} had a result: {reason}");
        }
        () = tokio::time::sleep(RESULT_TIMEOUT) => None,
    };
    stop.cancel();
    // The drain of a worker whose handler ignores cancellation is bounded by its drain timeout.
    let _ = run.await;

    match result.flatten() {
        Some(result) => result,
        None => panic!(
            "testkit: no result for task {name} ({id}) within {RESULT_TIMEOUT:?}; requests: {:?}",
            fake.request_lines()
        ),
    }
}
