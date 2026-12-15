use std::collections::HashMap;
use std::future::pending;
use std::sync::Arc;

use bytes::Bytes;
use serde_json::json;
use tokio::sync::Notify;

use super::{builder, spawn, wait_until};
use crate::BoxError;
use crate::testkit::{FakeOrchestrator, TestTask};
use crate::worker::{
    ErrorKind, Lifecycle, NonRetryable, ResultStatus, Retry, Stopped, TaskContext, Worker, run_main,
};

fn single(fake: &FakeOrchestrator) -> crate::worker::WorkerBuilder {
    builder(fake).lifecycle(Lifecycle::SingleTask)
}

async fn echo(_: TaskContext, input: Bytes) -> Result<Bytes, BoxError> {
    Ok(input)
}

fn count(fake: &FakeOrchestrator, line: &str) -> usize {
    fake.request_lines()
        .iter()
        .filter(|l| l.starts_with(line))
        .count()
}

/// Runs one task whose handler fails with `make()` and returns the exit status of `main`.
async fn exit_after(fake: &FakeOrchestrator, make: fn() -> BoxError) -> u8 {
    let mut worker = single(fake).build().unwrap();
    worker
        .handle_raw("work", move |_: TaskContext, _: Bytes| async move {
            Err::<Bytes, BoxError>(make())
        })
        .unwrap();
    fake.enqueue(TestTask {
        max_attempts: 3,
        ..TestTask::new("work", json!(null))
    });
    run_main(worker, pending()).await
}

#[tokio::test]
async fn a_single_task_worker_runs_one_task_and_ends_without_deregistering() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = single(&fake).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    // Two tasks are queued: the worker takes the first and does not ask for another.
    fake.enqueue(TestTask::new("echo", json!({"n": 1})));
    fake.enqueue(TestTask::new("echo", json!({"n": 2})));

    let stopped = worker.run(pending()).await.unwrap();

    assert_eq!(stopped, Stopped::TaskReported(ResultStatus::Succeeded));
    let regs = fake.registrations();
    assert_eq!(regs.len(), 1);
    assert_eq!(regs[0].lifecycle, "single-task");
    assert_eq!(regs[0].capacity, 1);
    assert_eq!(fake.results().len(), 1);
    let lines = fake.request_lines();
    assert_eq!(count(&fake, "DELETE"), 0, "{lines:?}");
    let last_result = lines.iter().rposition(|l| l.ends_with("/result")).unwrap();
    assert!(
        !lines[last_result..].iter().any(|l| l.contains("/poll")),
        "{lines:?}"
    );
}

#[tokio::test]
async fn the_exit_status_follows_the_reported_result() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = single(&fake).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    fake.enqueue(TestTask::new("echo", json!(1)));
    assert_eq!(run_main(worker, pending()).await, 0);

    let retryable = FakeOrchestrator::start().await;
    assert_eq!(exit_after(&retryable, || "boom".into()).await, 1);
    assert_eq!(retryable.results()[0].status, "failed");

    let counted = FakeOrchestrator::start().await;
    assert_eq!(exit_after(&counted, || Retry::counted().into()).await, 1);
    assert_eq!(counted.results()[0].status, "retry");

    let final_ = FakeOrchestrator::start().await;
    assert_eq!(
        exit_after(&final_, || NonRetryable::new("bad input").into()).await,
        3
    );
    assert_eq!(final_.results()[0].retryable, Some(false));
}

#[tokio::test]
async fn a_lost_session_is_an_error_and_the_worker_does_not_register_again() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = single(&fake).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    let handle = tokio::spawn(run_main(worker, pending()));
    wait_until("the registration", || fake.registrations().len() == 1).await;
    fake.forget_workers();
    assert_eq!(handle.await.unwrap(), 2);
    assert_eq!(fake.registrations().len(), 1);

    let fake = FakeOrchestrator::start().await;
    let mut worker = single(&fake).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    let running = tokio::spawn(worker.run(pending()));
    wait_until("the registration", || fake.registrations().len() == 1).await;
    fake.forget_workers();
    let err = running.await.unwrap().unwrap_err();
    assert_eq!(err.kind(), ErrorKind::SessionLost);
}

#[tokio::test]
async fn a_result_the_orchestrator_refuses_is_an_error() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = single(&fake).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    fake.fail_next("POST", "/result", 409);
    fake.enqueue(TestTask::new("echo", json!(1)));
    let err = worker.run(pending()).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Rejected);
    assert_eq!(count(&fake, "DELETE"), 0);
}

#[tokio::test]
async fn a_protocol_error_exits_two() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = single(&fake).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    fake.fail_next("POST", "/v1/workers", 401);
    assert_eq!(run_main(worker, pending()).await, 2);
}

#[tokio::test]
async fn a_shutdown_before_the_task_is_an_error_after_a_normal_drain() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = single(&fake).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    let running = spawn(worker);
    wait_until("the registration", || fake.registrations().len() == 1).await;
    let err = running.stop().await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Shutdown);
    assert_eq!(count(&fake, "DELETE"), 1);
}

#[tokio::test]
async fn a_task_that_finishes_during_the_drain_is_still_reported_without_deregistering() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = single(&fake).build().unwrap();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let (s, r) = (started.clone(), release.clone());
    worker
        .handle_raw("slow", move |_: TaskContext, input: Bytes| {
            let (s, r) = (s.clone(), r.clone());
            async move {
                s.notify_one();
                r.notified().await;
                Ok::<_, BoxError>(input)
            }
        })
        .unwrap();
    fake.enqueue(TestTask::new("slow", json!(1)));
    let running = spawn(worker);
    started.notified().await;
    let stopping = tokio::spawn(async move { running.stop().await });
    wait_until("the drain", || {
        fake.request_lines().iter().any(|l| l.ends_with("/drain"))
    })
    .await;
    release.notify_one();
    let stopped = stopping.await.unwrap().unwrap();
    assert_eq!(stopped, Stopped::TaskReported(ResultStatus::Succeeded));
    assert_eq!(count(&fake, "DELETE"), 0);
}

#[tokio::test]
async fn capacity_other_than_one_fails_at_build_time() {
    let fake = FakeOrchestrator::start().await;
    let err = single(&fake).capacity(2).build().unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Config);
    assert_eq!(
        err.to_string(),
        "worker: single-task lifecycle requires capacity 1, got 2"
    );

    let env = HashMap::from([("CELLO_WORKER_CAPACITY", "2")]);
    let err = single(&fake).env(env).build().unwrap_err();
    assert_eq!(
        err.to_string(),
        "worker: single-task lifecycle requires capacity 1, got 2"
    );

    // The environment wins over the builder, as for a long-running worker.
    let env = HashMap::from([("CELLO_WORKER_CAPACITY", "1")]);
    single(&fake).capacity(2).env(env).build().unwrap();
}

#[tokio::test]
async fn per_task_limits_are_refused() {
    let fake = FakeOrchestrator::start().await;
    let mut worker: Worker = single(&fake).build().unwrap();
    let err = worker
        .handle_raw("echo", echo)
        .unwrap()
        .limit(1)
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Config);
    assert_eq!(
        err.to_string(),
        "worker: limit: per-task limits are not available with the single-task lifecycle"
    );
}
