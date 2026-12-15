use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::{builder, spawn};
use crate::BoxError;
use crate::testkit::{FakeOrchestrator, TestTask};
use crate::worker::{ErrorKind, TaskContext};

#[derive(Deserialize, Debug)]
struct Greet {
    name: String,
}

#[derive(Serialize)]
struct Greeting {
    message: String,
}

async fn greet(_ctx: TaskContext, input: Greet) -> Result<Greeting, BoxError> {
    Ok(Greeting {
        message: format!("hello {}", input.name),
    })
}

#[tokio::test]
async fn a_typed_handler_gets_the_decoded_input_and_its_output_is_reported() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker.handle("greet", greet).unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("greet", json!({"name": "ada"})));
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();
    assert_eq!(results[0].status, "succeeded");
    assert_eq!(results[0].output, Some(json!({"message": "hello ada"})));
}

#[tokio::test]
async fn input_of_the_wrong_shape_fails_for_good_without_calling_the_handler_or_echoing_it() {
    let fake = FakeOrchestrator::start().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let mut worker = builder(&fake).build().unwrap();
    worker
        .handle("greet", move |ctx: TaskContext, input: Greet| {
            counted.fetch_add(1, Ordering::SeqCst);
            greet(ctx, input)
        })
        .unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new(
        "greet",
        json!({"name": 12345, "sentinel": "SENTINEL-XYZ"}),
    ));
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();

    assert_eq!(results[0].status, "failed");
    assert_eq!(results[0].retryable, Some(false));
    let message = results[0].error.clone().unwrap();
    assert!(
        !message.contains("SENTINEL-XYZ") && !message.contains("12345"),
        "{message}"
    );
    assert!(
        message.starts_with("input does not decode as ")
            && message.contains("Greet: data error at line 1 column "),
        "{message}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn an_output_that_does_not_encode_fails_with_the_encoding_error() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker
        .handle("keys", |_ctx: TaskContext, _input: ()| async move {
            let mut map = HashMap::new();
            map.insert((1u8, 2u8), 3u8);
            Ok::<_, BoxError>(map)
        })
        .unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("keys", json!(null)));
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();
    assert_eq!(results[0].status, "failed");
    assert_eq!(results[0].retryable, None);
    let message = results[0].error.clone().unwrap();
    assert!(message.starts_with("output does not encode: "), "{message}");
    assert!(message.contains("key must be a string"), "{message}");
}

#[tokio::test]
async fn a_handler_error_is_reported_with_its_message() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker
        .handle("fail", |_ctx: TaskContext, _input: ()| async move {
            Err::<(), _>("boom")
        })
        .unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("fail", json!(null)));
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();
    assert_eq!(results[0].error.as_deref(), Some("boom"));
}

#[tokio::test]
async fn the_raw_handler_gets_the_input_bytes_unchanged() {
    let fake = FakeOrchestrator::start().await;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut worker = builder(&fake).build().unwrap();
    worker
        .handle_raw("raw", move |_ctx: TaskContext, input: Bytes| {
            let _ = tx.send(input.clone());
            async move { Ok::<Bytes, BoxError>(input) }
        })
        .unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("raw", json!({"b": [1, 2.5, null], "a": "x"})));
    fake.wait_results(1).await;
    running.stop().await.unwrap();
    let seen = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(seen, Bytes::from_static(br#"{"a":"x","b":[1,2.5,null]}"#));
}

#[tokio::test]
async fn invalid_names_fail_before_any_request() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    let too_long = "a".repeat(64);
    for bad in ["Extract_1", "", "-a", "a-", "a_b", too_long.as_str()] {
        let err = worker
            .handle(bad, greet)
            .err()
            .unwrap_or_else(|| panic!("{bad:?} was accepted"));
        assert_eq!(err.kind(), ErrorKind::Config);
        assert_eq!(
            err.to_string(),
            format!(
                "worker: handle: task name \"{bad}\" must match ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ and have at most 63 characters"
            )
        );
    }
    assert!(fake.requests().is_empty());
}

#[tokio::test]
async fn names_of_63_characters_and_with_inner_dashes_are_valid() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker.handle(&"a".repeat(63), greet).unwrap();
    worker.handle("extract-1", greet).unwrap();
    worker
        .handle_raw("0", |_c: TaskContext, i: Bytes| async move {
            Ok::<Bytes, BoxError>(i)
        })
        .unwrap();
}

#[tokio::test]
async fn a_name_registered_twice_or_more_than_64_names_are_refused() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker.handle("extract", greet).unwrap();
    let err = worker.handle("extract", greet).err().unwrap();
    assert_eq!(
        err.to_string(),
        "worker: handle: task extract is registered twice"
    );
    let err = worker
        .handle_raw("extract", |_c: TaskContext, i: Bytes| async move {
            Ok::<Bytes, BoxError>(i)
        })
        .err()
        .unwrap();
    assert_eq!(err.kind(), ErrorKind::Config);

    for i in 1..64 {
        worker.handle(&format!("task-{i}"), greet).unwrap();
    }
    let err = worker.handle("one-too-many", greet).err().unwrap();
    assert_eq!(
        err.to_string(),
        "worker: handle: at most 64 task names can be registered"
    );
    assert!(fake.requests().is_empty());
}
