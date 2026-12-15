use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use jiff::{SignedDuration, Timestamp};
use serde_json::json;
use tokio::sync::{Notify, mpsc};

use super::{builder, spawn};
use crate::BoxError;
use crate::testkit::{FakeOrchestrator, TestTask};
use crate::worker::{CancelReason, TaskContext};

fn count(fake: &FakeOrchestrator, suffix: &str) -> usize {
    fake.requests()
        .iter()
        .filter(|r| r.path.ends_with(suffix))
        .count()
}

async fn recv<T>(rx: &mut mpsc::UnboundedReceiver<T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), rx.recv())
        .await
        .expect("timed out")
        .expect("the sender is alive")
}

/// A handler that waits until it is cancelled or released and reports how it ended.
fn waiting(
    started: mpsc::UnboundedSender<String>,
    ended: mpsc::UnboundedSender<(String, Option<CancelReason>)>,
    release: Arc<Notify>,
) -> impl Fn(TaskContext, Bytes) -> crate::BoxFuture<'static, Result<Bytes, BoxError>>
+ Send
+ Sync
+ 'static {
    move |ctx, _input| {
        let (started, ended, release) = (started.clone(), ended.clone(), release.clone());
        Box::pin(async move {
            let _ = started.send(ctx.id().to_owned());
            tokio::select! {
                () = ctx.cancelled() => {
                    let _ = ended.send((ctx.id().to_owned(), ctx.cancel_reason()));
                    Err("cancelled".into())
                }
                () = release.notified() => Ok(Bytes::from_static(b"\"released\"")),
            }
        })
    }
}

#[tokio::test]
async fn the_context_exposes_the_task_metadata_of_the_poll_response() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker
        .handle_raw("meta", |ctx: TaskContext, _input: Bytes| async move {
            let out = json!({
                "id": ctx.id(), "name": ctx.name(), "attempt": ctx.attempt(),
                "maxAttempts": ctx.max_attempts(), "priority": ctx.priority(),
                "workerId": ctx.worker_id(), "deadline": ctx.deadline().is_some(),
                "traceparent": ctx.traceparent(), "tracestate": ctx.tracestate(),
                "runId": ctx.run_id(), "namespace": ctx.namespace(), "pipeline": ctx.pipeline(),
                "stage": ctx.stage(), "stageIndex": ctx.stage_index(),
                "batchIndex": ctx.batch_index(), "batchCount": ctx.batch_count(),
                "cancelled": ctx.is_cancelled(), "reason": ctx.cancel_reason().is_some(),
            });
            Ok::<Bytes, BoxError>(Bytes::from(out.to_string()))
        })
        .unwrap();
    let running = spawn(worker);

    let traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let id = fake.enqueue(TestTask {
        attempt: 2,
        max_attempts: 3,
        deadline: Some(Timestamp::now() + SignedDuration::from_secs(60)),
        traceparent: Some(traceparent.into()),
        tracestate: Some("vendor=1".into()),
        run_id: Some("00000000-0000-4000-8000-0000000000aa".into()),
        namespace: Some("shop".into()),
        pipeline: Some("orders".into()),
        stage_index: 1,
        batch_index: 2,
        batch_count: 5,
        ..TestTask::new("meta", json!(null))
    });
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();

    let out = results[0].output.clone().unwrap();
    let worker_id = fake.registrations()[0].worker_id.clone();
    assert_eq!(
        out,
        json!({
            "id": id, "name": "meta", "attempt": 2, "maxAttempts": 3, "priority": 0,
            "workerId": worker_id, "deadline": true,
            "traceparent": traceparent, "tracestate": "vendor=1",
            "runId": "00000000-0000-4000-8000-0000000000aa", "namespace": "shop",
            "pipeline": "orders", "stage": "meta", "stageIndex": 1,
            "batchIndex": 2, "batchCount": 5, "cancelled": false, "reason": false,
        })
    );
}

#[tokio::test]
async fn a_task_queued_directly_has_no_origin_fields() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker
        .handle_raw("meta", |ctx: TaskContext, _input: Bytes| async move {
            let out = json!([
                ctx.run_id(),
                ctx.stage_index(),
                ctx.deadline().is_none(),
                ctx.traceparent()
            ]);
            Ok::<Bytes, BoxError>(Bytes::from(out.to_string()))
        })
        .unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("meta", json!(null)));
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();
    assert_eq!(results[0].output, Some(json!([null, null, true, null])));
}

#[tokio::test]
async fn current_returns_the_context_of_the_running_handler() {
    assert!(TaskContext::current().is_none());
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker
        .handle_raw("deep", |_ctx: TaskContext, _input: Bytes| async move {
            let id = nested().await;
            Ok::<Bytes, BoxError>(Bytes::from(json!(id).to_string()))
        })
        .unwrap();
    async fn nested() -> Option<String> {
        TaskContext::current().map(|c| c.id().to_owned())
    }
    let running = spawn(worker);
    let id = fake.enqueue(TestTask::new("deep", json!(null)));
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();
    assert_eq!(results[0].output, Some(json!(id)));
}

#[tokio::test]
async fn the_deadline_cancels_the_handler_and_nothing_is_reported_for_the_task() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    let (ended_tx, mut ended) = mpsc::unbounded_channel();
    worker
        .handle_raw("wait", move |ctx: TaskContext, _input: Bytes| {
            let ended_tx = ended_tx.clone();
            async move {
                ctx.cancelled().await;
                let _ = ended_tx.send(ctx.cancel_reason());
                // Returns at once: a result would reach the orchestrator before its own timeout.
                Err::<Bytes, BoxError>("cancelled".into())
            }
        })
        .unwrap();
    worker
        .handle_raw("echo", |_ctx: TaskContext, input: Bytes| async move {
            Ok::<Bytes, BoxError>(input)
        })
        .unwrap();
    let running = spawn(worker);
    let timed_out = fake.enqueue(TestTask {
        deadline: Some(Timestamp::now() + SignedDuration::from_millis(300)),
        ..TestTask::new("wait", json!(null))
    });

    assert_eq!(recv(&mut ended).await, Some(CancelReason::DeadlineExceeded));
    // The task keeps its slot until the stop list names it (the next heartbeat after the
    // orchestrator timed the delivery out). Then the next task runs, so the slot was freed.
    let next = fake.enqueue(TestTask::new("echo", json!(2)));
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();
    assert_eq!(results[0].task_id, next);
    assert_ne!(results[0].task_id, timed_out);
    assert_eq!(
        count(&fake, "/result"),
        1,
        "no result was sent for the timed out task"
    );
}

#[tokio::test]
async fn a_handler_that_ignores_its_deadline_is_aborted_two_seconds_later() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker
        .handle_raw("stubborn", |_ctx: TaskContext, _input: Bytes| async move {
            loop {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            #[allow(unreachable_code)]
            Ok::<Bytes, BoxError>(Bytes::new())
        })
        .unwrap();
    worker
        .handle_raw("echo", |_ctx: TaskContext, input: Bytes| async move {
            Ok::<Bytes, BoxError>(input)
        })
        .unwrap();
    let running = spawn(worker);
    let start = std::time::Instant::now();
    fake.enqueue(TestTask {
        deadline: Some(Timestamp::now() + SignedDuration::from_millis(200)),
        ..TestTask::new("stubborn", json!(null))
    });
    let second = fake.enqueue(TestTask::new("echo", json!(2)));
    // Capacity is 1: the echo task waits for the stubborn handler's slot.
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();
    assert_eq!(results[0].task_id, second);
    assert!(
        start.elapsed() >= Duration::from_millis(2100),
        "{:?}",
        start.elapsed()
    );
    assert_eq!(count(&fake, "/result"), 1);
}

#[tokio::test]
async fn the_stop_list_cancels_only_the_named_task_and_no_result_is_sent_for_it() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker.cfg.capacity = 2;
    let (started_tx, mut started) = mpsc::unbounded_channel();
    let (ended_tx, mut ended) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    worker
        .handle_raw("wait", waiting(started_tx, ended_tx, release.clone()))
        .unwrap();
    let running = spawn(worker);

    let a = fake.enqueue(TestTask::new("wait", json!("a")));
    let b = fake.enqueue(TestTask::new("wait", json!("b")));
    recv(&mut started).await;
    recv(&mut started).await;
    fake.stop(&a);

    assert_eq!(
        recv(&mut ended).await,
        (a.clone(), Some(CancelReason::Stopped))
    );
    // The other task keeps running until it is released.
    release.notify_one();
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].task_id, b);
    assert!(ended.try_recv().is_err());
    assert_eq!(count(&fake, "/result"), 1);
}

#[tokio::test]
async fn a_handler_that_ignores_cancellation_is_aborted_and_its_slot_is_reused() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    let (started_tx, mut started) = mpsc::unbounded_channel();
    worker
        .handle_raw("stubborn", move |_ctx: TaskContext, _input: Bytes| {
            let started_tx = started_tx.clone();
            async move {
                let _ = started_tx.send(());
                loop {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                #[allow(unreachable_code)]
                Ok::<Bytes, BoxError>(Bytes::new())
            }
        })
        .unwrap();
    worker
        .handle_raw("echo", |_ctx: TaskContext, input: Bytes| async move {
            Ok::<Bytes, BoxError>(input)
        })
        .unwrap();
    let running = spawn(worker);

    let first = fake.enqueue(TestTask::new("stubborn", json!(null)));
    recv(&mut started).await;
    let second = fake.enqueue(TestTask::new("echo", json!(2)));
    fake.stop(&first);
    let stopped_at = std::time::Instant::now();

    // Capacity is 1: the second task is polled only once the first one's slot is free.
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();
    assert_eq!(results[0].task_id, second);
    assert!(
        stopped_at.elapsed() >= Duration::from_millis(1900),
        "{:?}",
        stopped_at.elapsed()
    );
    assert_eq!(count(&fake, "/result"), 1);
}

#[tokio::test]
async fn a_lost_session_and_a_shutdown_record_their_reasons() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    let (started_tx, mut started) = mpsc::unbounded_channel();
    let (ended_tx, mut ended) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    worker
        .handle_raw("wait", waiting(started_tx, ended_tx, release))
        .unwrap();
    let running = spawn(worker);

    let first = fake.enqueue(TestTask::new("wait", json!(1)));
    recv(&mut started).await;
    fake.forget_workers();
    assert_eq!(
        recv(&mut ended).await,
        (first.clone(), Some(CancelReason::SessionLost))
    );

    // The orchestrator gave the task back: it is delivered again to the new session.
    recv(&mut started).await;
    running.stop().await.unwrap();
    assert_eq!(
        recv(&mut ended).await,
        (first, Some(CancelReason::Shutdown))
    );
}
