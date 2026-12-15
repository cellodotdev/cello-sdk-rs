use std::time::Duration;

use bytes::Bytes;
use serde_json::json;

use super::{builder, capture_logs, spawn};
use crate::BoxError;
use crate::testkit::{FakeOrchestrator, TaskResult, TestTask};
use crate::worker::{NonRetryable, Retry, TaskContext, Worker};

/// Runs one task whose handler fails with `make()` and returns the accepted result.
async fn fail_with<E>(fake: &FakeOrchestrator, make: fn() -> E) -> TaskResult
where
    E: Into<BoxError> + 'static,
{
    let mut worker: Worker = builder(fake).build().unwrap();
    worker
        .handle_raw("work", move |_ctx: TaskContext, _input: Bytes| async move {
            Err::<Bytes, E>(make())
        })
        .unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask {
        max_attempts: 3,
        ..TestTask::new("work", json!(null))
    });
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();
    results[0].clone()
}

#[tokio::test]
async fn retry_after_is_an_uncounted_retry_with_a_delay() {
    let fake = FakeOrchestrator::start().await;
    let r = fail_with(&fake, || Retry::after(Duration::from_secs(30))).await;
    assert_eq!(r.status, "retry");
    assert_eq!(r.retry_after_seconds, Some(30));
    assert_eq!(r.count_attempt, Some(false));
    assert!(!r.pause_stage);
    assert_eq!(r.error.as_deref(), Some("retry requested"));
}

#[tokio::test]
async fn retry_counted_has_no_delay_and_counts_the_attempt() {
    let fake = FakeOrchestrator::start().await;
    let r = fail_with(&fake, || Retry::counted().with_message("flaky")).await;
    assert_eq!(r.status, "retry");
    assert_eq!(r.count_attempt, Some(true));
    assert_eq!(r.retry_after_seconds, None);
    assert_eq!(r.error.as_deref(), Some("flaky"));
}

#[tokio::test]
async fn rate_limited_pauses_the_stage() {
    let fake = FakeOrchestrator::start().await;
    let r = fail_with(&fake, || Retry::rate_limited(Duration::from_secs(45))).await;
    assert_eq!(r.status, "retry");
    assert!(r.pause_stage);
    assert_eq!(r.retry_after_seconds, Some(45));
    assert_eq!(r.count_attempt, Some(false));
    assert_eq!(r.error.as_deref(), Some("rate limited"));
}

#[tokio::test]
async fn the_delay_is_rounded_up_and_capped_at_24_hours() {
    let fake = FakeOrchestrator::start().await;
    let r = fail_with(&fake, || Retry::after(Duration::from_millis(1500))).await;
    assert_eq!(r.retry_after_seconds, Some(2));
    let fake = FakeOrchestrator::start().await;
    let r = fail_with(&fake, || Retry::after(Duration::from_secs(48 * 3600))).await;
    assert_eq!(r.retry_after_seconds, Some(86_400));
    let fake = FakeOrchestrator::start().await;
    let r = fail_with(&fake, || Retry::after(Duration::ZERO)).await;
    assert_eq!(r.retry_after_seconds, Some(0));
}

#[tokio::test]
async fn non_retryable_fails_the_task_for_good() {
    let fake = FakeOrchestrator::start().await;
    let r = fail_with(&fake, || NonRetryable::new("fatal")).await;
    assert_eq!(r.status, "failed");
    assert_eq!(r.retryable, Some(false));
    assert_eq!(r.error.as_deref(), Some("fatal"));
}

#[tokio::test]
async fn an_ordinary_error_has_no_retryable_field() {
    let fake = FakeOrchestrator::start().await;
    let r = fail_with(&fake, || "boom").await;
    assert_eq!(r.status, "failed");
    assert_eq!(r.retryable, None);
}

#[derive(Debug, thiserror::Error)]
enum Wrapped {
    #[error("wrapped")]
    NonRetryable(#[source] NonRetryable),
    #[error("slow down")]
    Retry(#[source] Retry),
}

#[tokio::test]
async fn an_outcome_deep_in_the_source_chain_is_recognised() {
    let fake = FakeOrchestrator::start().await;
    let r = fail_with(&fake, || Wrapped::NonRetryable(NonRetryable::new("inner"))).await;
    assert_eq!(r.status, "failed");
    assert_eq!(r.retryable, Some(false));
    // The message is the text of the outermost error.
    assert_eq!(r.error.as_deref(), Some("wrapped"));

    let fake = FakeOrchestrator::start().await;
    let r = fail_with(&fake, || {
        Wrapped::Retry(Retry::after(Duration::from_secs(3)))
    })
    .await;
    assert_eq!(r.status, "retry");
    assert_eq!(r.retry_after_seconds, Some(3));
    assert_eq!(r.error.as_deref(), Some("slow down"));
}

#[tokio::test]
async fn without_result_retry_a_non_retryable_failure_is_downgraded_and_logged() {
    let (logs, _guard) = capture_logs();
    let fake = FakeOrchestrator::builder()
        .with_protocol_version("1.0")
        .start()
        .await;
    let r = fail_with(&fake, || NonRetryable::new("fatal")).await;
    assert_eq!(r.status, "failed");
    assert_eq!(r.retryable, None);
    assert_eq!(r.error.as_deref(), Some("fatal"));
    let text = logs.text();
    assert!(text.contains("outcome downgraded"), "{text}");
    assert!(text.contains("feature=\"result-retry\""), "{text}");
    assert!(text.contains("outcome=\"non_retryable\""), "{text}");
}

#[tokio::test]
async fn without_result_retry_a_retry_is_a_plain_failure() {
    let (logs, _guard) = capture_logs();
    let fake = FakeOrchestrator::builder().with_features(&[]).start().await;
    let r = fail_with(&fake, Retry::counted).await;
    assert_eq!(r.status, "failed");
    assert_eq!(r.count_attempt, None);
    assert!(logs.text().contains("outcome=\"retry\""), "{}", logs.text());
}

#[tokio::test]
async fn without_stage_pause_the_pause_is_dropped_and_the_retry_stays() {
    let (logs, _guard) = capture_logs();
    let fake = FakeOrchestrator::builder()
        .with_features(&["result-retry"])
        .start()
        .await;
    let r = fail_with(&fake, || Retry::rate_limited(Duration::from_secs(5))).await;
    assert_eq!(r.status, "retry");
    assert!(!r.pause_stage);
    assert_eq!(r.retry_after_seconds, Some(5));
    let text = logs.text();
    assert!(text.contains("feature=\"stage-pause\""), "{text}");
    assert!(text.contains("outcome=\"pause_stage\""), "{text}");
}

#[test]
fn display_is_the_message_or_a_default() {
    assert_eq!(Retry::counted().to_string(), "retry requested");
    assert_eq!(
        Retry::after(Duration::from_secs(1)).to_string(),
        "retry requested"
    );
    assert_eq!(
        Retry::rate_limited(Duration::from_secs(1)).to_string(),
        "rate limited"
    );
    assert_eq!(Retry::counted().with_message("flaky").to_string(), "flaky");
    assert_eq!(NonRetryable::new("fatal").to_string(), "fatal");
}
