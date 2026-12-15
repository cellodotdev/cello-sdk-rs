//! Tests of the public testkit API.
#![cfg(feature = "testkit")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::convert::Infallible;
use std::time::Duration;

use cello_sdk::BoxError;
use cello_sdk::testkit::{FakeOrchestrator, TestTask, run_task, worker_builder};
use cello_sdk::worker::{NonRetryable, Retry, TaskContext};
use jiff::{SignedDuration, Timestamp};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Deserialize)]
struct Input {
    n: i64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize)]
struct Output {
    doubled: i64,
    attempt: u32,
}

async fn double(ctx: TaskContext, input: Input) -> Result<Output, Infallible> {
    Ok(Output {
        doubled: input.n * 2,
        attempt: ctx.attempt(),
    })
}

#[tokio::test]
async fn a_typed_handler_runs_through_the_kit_and_its_output_is_readable() {
    let mut worker = worker_builder().build().unwrap();
    worker.handle("double", double).unwrap();
    let result = run_task(worker, TestTask::new("double", json!({"n": 21}))).await;
    result.assert_succeeded();
    assert_eq!(
        result.output::<Output>(),
        Output {
            doubled: 42,
            attempt: 1
        }
    );
    assert_eq!(result.body()["status"], "succeeded");
    assert_eq!(result.task_name, "double");
}

#[tokio::test]
async fn invalid_input_yields_a_non_retryable_result() {
    let mut worker = worker_builder().build().unwrap();
    worker.handle("double", double).unwrap();
    let result = run_task(
        worker,
        TestTask::new("double", json!({"n": "not a number"})),
    )
    .await;
    result.assert_failed(false);
    assert!(
        result
            .error()
            .unwrap()
            .starts_with("input does not decode as ")
    );
}

#[tokio::test]
async fn the_attempt_and_deadline_given_to_run_task_are_visible_to_the_handler() {
    let deadline = Timestamp::now() + SignedDuration::from_secs(120);
    let mut worker = worker_builder().build().unwrap();
    worker
        .handle("probe", |ctx: TaskContext, _: ()| async move {
            Ok::<_, Infallible>(json!({
                "attempt": ctx.attempt(),
                "maxAttempts": ctx.max_attempts(),
                "deadline": ctx.deadline().map(|d| d.as_second()),
            }))
        })
        .unwrap();
    let task = TestTask {
        attempt: 3,
        max_attempts: 5,
        deadline: Some(deadline),
        ..TestTask::new("probe", json!(null))
    };
    let result = run_task(worker, task).await;
    let seen: serde_json::Value = result.output();
    assert_eq!(seen["attempt"], 3);
    assert_eq!(seen["maxAttempts"], 5);
    let seen_deadline = seen["deadline"].as_i64().unwrap();
    assert!((seen_deadline - deadline.as_second()).abs() <= 1, "{seen}");
}

#[tokio::test]
async fn every_outcome_a_handler_produces_is_recorded_and_assertable() {
    type Make = fn() -> BoxError;
    let outcomes: [(&str, Make); 4] = [
        ("plain", || "boom".into()),
        ("fatal", || NonRetryable::new("fatal").into()),
        ("later", || Retry::after(Duration::from_secs(30)).into()),
        ("throttled", || {
            Retry::rate_limited(Duration::from_secs(45)).into()
        }),
    ];
    for (name, make) in outcomes {
        let mut worker = worker_builder().build().unwrap();
        worker
            .handle_raw(name, move |_: TaskContext, _: bytes::Bytes| async move {
                Err::<bytes::Bytes, BoxError>(make())
            })
            .unwrap();
        let result = run_task(worker, TestTask::new(name, json!(null))).await;
        match name {
            "plain" => result.assert_failed(true),
            "fatal" => result.assert_failed(false),
            "later" => result.assert_retry(),
            _ => result.assert_retry().assert_rate_limited(),
        };
    }
}

#[tokio::test]
#[should_panic(expected = "was expected to succeed, but the worker reported failed")]
async fn assertions_panic_with_what_was_recorded() {
    let mut worker = worker_builder().build().unwrap();
    worker
        .handle("double", |_: TaskContext, _: ()| async move {
            Err::<(), _>("nope")
        })
        .unwrap();
    run_task(worker, TestTask::new("double", json!(null)))
        .await
        .assert_succeeded();
}

#[tokio::test]
#[should_panic(expected = "no task handlers are registered")]
async fn run_task_panics_when_the_worker_cannot_run() {
    let worker = worker_builder().build().unwrap();
    run_task(worker, TestTask::new("anything", json!(null))).await;
}

#[tokio::test]
async fn the_fake_records_requests_and_serves_a_worker_built_against_it() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = worker_builder().base_url(fake.url()).build().unwrap();
    worker.handle("double", double).unwrap();
    let stop = tokio_util::sync::CancellationToken::new();
    let run = tokio::spawn(worker.run(stop.clone().cancelled_owned()));

    fake.enqueue(TestTask::new("double", json!({"n": 1})));
    let results = fake.wait_results(1).await;
    assert_eq!(results[0].output::<Output>().doubled, 2);
    stop.cancel();
    run.await.unwrap().unwrap();

    let lines = fake.request_lines();
    assert_eq!(lines[0], "POST /v1/workers");
    assert!(lines.iter().any(|l| l.ends_with("/result")));
    assert_eq!(fake.registrations()[0].name, "testkit");
}
