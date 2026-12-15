use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use serde_json::json;
use tokio::sync::Notify;

use super::{builder, spawn, wait_until};
use crate::BoxError;
use crate::testkit::{FakeOrchestrator, TestTask};
use crate::worker::{ErrorKind, Stopped, TaskContext};

async fn echo(_ctx: TaskContext, input: Bytes) -> Result<Bytes, BoxError> {
    Ok(input)
}

fn count(fake: &FakeOrchestrator, suffix: &str) -> usize {
    fake.requests()
        .iter()
        .filter(|r| r.path.ends_with(suffix))
        .count()
}

#[tokio::test]
async fn registers_polls_and_reports_the_handler_output() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    worker.handle_raw("alpha", echo).unwrap();
    let running = spawn(worker);

    let id = fake.enqueue(TestTask::new("echo", json!({"a": [1, 2]})));
    let results = fake.wait_results(1).await;
    assert_eq!(running.stop().await.unwrap(), Stopped::Shutdown);

    let regs = fake.registrations();
    assert_eq!(regs.len(), 1);
    assert_eq!(regs[0].name, "test-worker");
    assert_eq!(regs[0].tasks, ["alpha", "echo"]);
    assert_eq!(regs[0].capacity, 1);
    assert_eq!(regs[0].lifecycle, "long-running");
    assert_eq!(
        regs[0].protocol_versions,
        Some(vec!["1.0".into(), "1.1".into()])
    );
    assert_eq!(results[0].task_id, id);
    assert_eq!(results[0].worker_id, regs[0].worker_id);
    assert_eq!(results[0].status, "succeeded");
    assert_eq!(results[0].output, Some(json!({"a": [1, 2]})));
}

#[tokio::test]
async fn a_protocol_1_0_orchestrator_is_served_too() {
    let fake = FakeOrchestrator::builder()
        .with_protocol_version("")
        .start()
        .await;
    let mut worker = builder(&fake).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("echo", 7));
    fake.wait_results(1).await;
    // A 204 heartbeat answer is accepted: the session stays registered.
    wait_until("two heartbeats", || count(&fake, "/heartbeat") >= 2).await;
    assert_eq!(fake.registrations().len(), 1);
    running.stop().await.unwrap();
}

#[tokio::test]
async fn a_panic_is_reported_and_the_worker_keeps_polling() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker
        .handle_raw("boom", |_ctx: TaskContext, _input: Bytes| async move {
            if true {
                panic!("kaboom");
            }
            Ok::<Bytes, BoxError>(Bytes::new())
        })
        .unwrap();
    worker.handle_raw("echo", echo).unwrap();
    let running = spawn(worker);

    fake.enqueue(TestTask::new("boom", json!(null)));
    fake.enqueue(TestTask::new("echo", json!(1)));
    let results = fake.wait_results(2).await;
    running.stop().await.unwrap();

    assert_eq!(results[0].status, "failed");
    assert_eq!(results[0].error.as_deref(), Some("panic: kaboom"));
    assert_eq!(results[1].status, "succeeded");
}

#[tokio::test]
async fn a_handler_error_fails_the_task_with_its_message() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker
        .handle_raw("fail", |_ctx: TaskContext, _input: Bytes| async move {
            Err::<Bytes, BoxError>("boom".into())
        })
        .unwrap();
    worker
        .handle_raw("bad-json", |_ctx: TaskContext, _input: Bytes| async move {
            Ok::<Bytes, BoxError>(Bytes::from_static(b"{not json"))
        })
        .unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("fail", json!(null)));
    fake.enqueue(TestTask::new("bad-json", json!(null)));
    let results = fake.wait_results(2).await;
    running.stop().await.unwrap();

    assert_eq!(results[0].error.as_deref(), Some("boom"));
    assert_eq!(results[1].status, "failed");
    assert_eq!(
        results[1].error.as_deref(),
        Some("output is not valid JSON")
    );
}

#[tokio::test]
async fn a_404_heartbeat_registers_again_and_later_requests_use_the_new_id() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    fake.fail_next("POST", "/heartbeat", 404);
    let running = spawn(worker);

    wait_until("the second registration", || {
        fake.registrations().len() == 2
    })
    .await;
    fake.enqueue(TestTask::new("echo", json!("again")));
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();

    let regs = fake.registrations();
    assert_ne!(regs[0].worker_id, regs[1].worker_id);
    assert_eq!(results[0].worker_id, regs[1].worker_id);
}

#[tokio::test]
async fn forgetting_the_worker_during_a_poll_registers_again() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    let running = spawn(worker);
    wait_until("the first registration", || fake.registrations().len() == 1).await;
    fake.forget_workers();
    wait_until("the second registration", || {
        fake.registrations().len() == 2
    })
    .await;
    running.stop().await.unwrap();
}

#[tokio::test]
async fn a_lost_session_drops_the_result_of_a_running_handler() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    let started = Arc::new(Notify::new());
    let signal = started.clone();
    worker
        .handle_raw("slow", move |ctx: TaskContext, _input: Bytes| {
            let signal = signal.clone();
            async move {
                signal.notify_one();
                ctx.cancellation_token().cancelled().await;
                Ok::<Bytes, BoxError>(Bytes::from_static(b"1"))
            }
        })
        .unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("slow", json!(null)));
    started.notified().await;
    fake.forget_workers();
    wait_until("the second registration", || {
        fake.registrations().len() == 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    running.stop().await.unwrap();
    assert_eq!(count(&fake, "/result"), 0);
}

#[tokio::test]
async fn a_result_answered_500_is_sent_again_until_accepted() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake)
        .result_retry(5, Duration::from_millis(5))
        .build()
        .unwrap();
    worker.handle_raw("echo", echo).unwrap();
    fake.fail_next("POST", "/result", 500);
    fake.fail_next("POST", "/result", 500);
    let running = spawn(worker);
    fake.enqueue(TestTask::new("echo", json!(1)));
    fake.wait_results(1).await;
    running.stop().await.unwrap();
    assert_eq!(count(&fake, "/result"), 3);
}

#[tokio::test]
async fn a_409_result_is_dropped_without_a_retry() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake)
        .result_retry(5, Duration::from_millis(5))
        .build()
        .unwrap();
    worker.handle_raw("echo", echo).unwrap();
    fake.fail_next("POST", "/result", 409);
    let running = spawn(worker);
    fake.enqueue(TestTask::new("echo", json!(1)));
    wait_until("the result request", || count(&fake, "/result") >= 1).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    running.stop().await.unwrap();
    assert_eq!(count(&fake, "/result"), 1);
    assert!(fake.results().is_empty());
}

#[tokio::test]
async fn a_result_kept_failing_is_dropped_after_five_attempts() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake)
        .result_retry(5, Duration::from_millis(5))
        .build()
        .unwrap();
    worker.handle_raw("echo", echo).unwrap();
    for _ in 0..5 {
        fake.fail_next("POST", "/result", 500);
    }
    let running = spawn(worker);
    fake.enqueue(TestTask::new("echo", json!(1)));
    wait_until("five result requests", || count(&fake, "/result") >= 5).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    running.stop().await.unwrap();
    assert_eq!(count(&fake, "/result"), 5);
}

#[tokio::test]
async fn a_poll_answered_shutting_down_keeps_the_session() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    fake.fail_next("POST", "/poll", 503);
    let running = spawn(worker);
    wait_until("two polls", || count(&fake, "/poll") >= 2).await;
    fake.enqueue(TestTask::new("echo", json!(1)));
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();
    assert_eq!(fake.registrations().len(), 1);
    assert_eq!(results[0].worker_id, fake.registrations()[0].worker_id);
}

#[tokio::test]
async fn a_503_waits_its_retry_after_before_the_next_poll() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    fake.fail_next("POST", "/poll", 503);
    let start = std::time::Instant::now();
    let running = spawn(worker);
    wait_until("two polls", || count(&fake, "/poll") >= 2).await;
    assert!(start.elapsed() >= Duration::from_secs(1));
    running.stop().await.unwrap();
}

#[tokio::test]
async fn registration_retries_503_and_then_registers() {
    let fake = FakeOrchestrator::start().await;
    // The backoff is long: only the Retry-After of the 503 answers can make this fast.
    let mut worker = builder(&fake)
        .register_backoff(Duration::from_secs(60), Duration::from_secs(60))
        .build()
        .unwrap();
    worker.handle_raw("echo", echo).unwrap();
    fake.fail_next_after("POST", "/v1/workers", 503, 0);
    fake.fail_next_after("POST", "/v1/workers", 503, 0);
    let running = spawn(worker);
    wait_until("the registration", || fake.registrations().len() == 1).await;
    running.stop().await.unwrap();
    let posts = fake
        .request_lines()
        .iter()
        .filter(|l| *l == "POST /v1/workers")
        .count();
    assert_eq!(posts, 3);
}

#[tokio::test]
async fn registration_retries_network_errors_with_backoff() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake)
        .register_backoff(Duration::from_millis(20), Duration::from_millis(60))
        .build()
        .unwrap();
    worker.handle_raw("echo", echo).unwrap();
    for _ in 0..3 {
        fake.fail_next("POST", "/v1/workers", 500);
    }
    let start = std::time::Instant::now();
    let running = spawn(worker);
    wait_until("the registration", || fake.registrations().len() == 1).await;
    // 20 ms + 40 ms + 60 ms (capped) of backoff.
    assert!(start.elapsed() >= Duration::from_millis(120));
    running.stop().await.unwrap();
}

#[tokio::test]
async fn a_4xx_registration_answer_is_fatal() {
    for (status, kind) in [
        (400, ErrorKind::Rejected),
        (401, ErrorKind::Unauthorized),
        (403, ErrorKind::Forbidden),
    ] {
        let fake = FakeOrchestrator::start().await;
        let mut worker = builder(&fake).build().unwrap();
        worker.handle_raw("echo", echo).unwrap();
        fake.fail_next("POST", "/v1/workers", status);
        let err = worker.run(std::future::pending()).await.unwrap_err();
        assert_eq!(err.kind(), kind, "{status}");
        assert!(err.to_string().starts_with("worker: register: "), "{err}");
        assert_eq!(fake.request_lines().len(), 1);
    }
}

#[tokio::test]
async fn input_by_reference_is_fetched_and_a_large_output_is_uploaded() {
    let fake = FakeOrchestrator::builder()
        .with_payload_limits(256, 1 << 20)
        .start()
        .await;
    let mut worker = builder(&fake).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    let running = spawn(worker);

    let big = json!({"data": "x".repeat(400)});
    let id = fake.enqueue(TestTask::new("echo", &big));
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();

    let lines = fake.request_lines();
    assert!(lines.contains(&format!(
        "GET /v1/workers/{}/tasks/{id}/input",
        results[0].worker_id
    )));
    let reference = results[0]
        .output_ref
        .clone()
        .expect("reported by reference");
    assert_eq!(reference, format!("tasks/{id}/output"));
    assert_eq!(results[0].output, Some(big.clone()));
    let uploaded = fake.outputs();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&uploaded[&reference]).unwrap(),
        big
    );
    let put = fake
        .requests()
        .into_iter()
        .find(|r| r.method == "PUT")
        .expect("the output was uploaded");
    assert!(put.header("content-length").is_some());
}

#[tokio::test]
async fn input_that_is_gone_drops_the_task_without_a_report() {
    let fake = FakeOrchestrator::builder()
        .with_payload_limits(256, 1 << 20)
        .start()
        .await;
    let mut worker = builder(&fake).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    fake.fail_next("GET", "/input", 404);
    let running = spawn(worker);
    let mut task = TestTask::new("echo", json!(1));
    task.by_reference = true;
    fake.enqueue(task);
    wait_until("the input request", || count(&fake, "/input") >= 1).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    running.stop().await.unwrap();
    assert_eq!(count(&fake, "/result"), 0);
}

#[tokio::test]
async fn an_output_without_payload_storage_fails_with_the_documented_text() {
    let fake = FakeOrchestrator::builder()
        .with_payload_limits(256, 0)
        .start()
        .await;
    let mut worker = builder(&fake).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    let running = spawn(worker);
    let input = json!({"data": "y".repeat(300)});
    let size = input.to_string().len();
    fake.enqueue(TestTask::new("echo", input));
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();
    assert_eq!(results[0].status, "failed");
    assert_eq!(results[0].retryable, Some(false));
    assert_eq!(
        results[0].error.as_deref(),
        Some(
            format!(
                "output of {size} bytes exceeds the orchestrator's body limit of 256 bytes, and it stores no payloads"
            )
            .as_str()
        )
    );
}

#[tokio::test]
async fn an_error_message_is_cut_at_a_character_boundary_and_to_fit() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    // 3000 two-byte characters: 6000 bytes.
    worker
        .handle_raw("long", |_ctx: TaskContext, _input: Bytes| async move {
            Err::<Bytes, BoxError>("é".repeat(3000).into())
        })
        .unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("long", json!(null)));
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();
    let message = results[0].error.clone().unwrap();
    assert_eq!(message.len(), 4096);
    assert!(message.chars().all(|c| c == 'é'));
}

#[tokio::test]
async fn an_error_message_is_shortened_to_the_inline_limit() {
    let fake = FakeOrchestrator::builder()
        .with_payload_limits(300, 1 << 20)
        .start()
        .await;
    let mut worker = builder(&fake).build().unwrap();
    worker
        .handle_raw("long", |_ctx: TaskContext, _input: Bytes| async move {
            Err::<Bytes, BoxError>("e".repeat(1000).into())
        })
        .unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("long", json!(null)));
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();
    let message = results[0].error.clone().unwrap();
    assert!(
        !message.is_empty() && message.len() < 300,
        "{}",
        message.len()
    );
}
