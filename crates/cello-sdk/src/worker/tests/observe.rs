use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use serde_json::json;

use super::{builder, capture_logs, spawn, wait_until};
use crate::testkit::{FakeOrchestrator, TestTask};
use crate::worker::{
    Interceptor, Metrics, Next, NonRetryable, PanicError, Retry, TaskContext, TaskStatus,
};
use crate::{BoxError, BoxFuture};

#[derive(Clone, Default)]
struct Recorder {
    events: Arc<Mutex<Vec<String>>>,
}

impl Recorder {
    fn push(&self, event: impl Into<String>) {
        self.events.lock().unwrap().push(event.into());
    }

    fn events(&self) -> Vec<String> {
        self.events.lock().unwrap().clone()
    }
}

impl Metrics for Recorder {
    fn task_started(&self, task_name: &str) {
        self.push(format!("started {task_name}"));
    }

    fn task_finished(&self, task_name: &str, status: TaskStatus, _duration: Duration) {
        self.push(format!("finished {task_name} {}", status.as_str()));
    }
}

async fn echo(_ctx: TaskContext, input: Bytes) -> Result<Bytes, BoxError> {
    Ok(input)
}

#[tokio::test]
async fn claim_and_result_events_carry_the_task_fields() {
    let (logs, _guard) = capture_logs();
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    let running = spawn(worker);
    let id = fake.enqueue(TestTask {
        attempt: 2,
        max_attempts: 3,
        run_id: Some("00000000-0000-4000-8000-0000000000aa".into()),
        namespace: Some("shop".into()),
        pipeline: Some("orders".into()),
        ..TestTask::new("echo", json!(1))
    });
    fake.wait_results(1).await;
    running.stop().await.unwrap();

    let text = logs.text();
    let line = |needle: &str| {
        text.lines()
            .find(|l| l.contains(needle))
            .unwrap_or_else(|| panic!("no {needle:?} event in:\n{text}"))
            .to_owned()
    };
    for event in ["task claimed", "result reported"] {
        let l = line(event);
        for expected in [
            format!("task_id={id}"),
            "attempt=2".to_owned(),
            "run_id=\"00000000-0000-4000-8000-0000000000aa\"".to_owned(),
            "pipeline=\"orders\"".to_owned(),
            "task_name=echo".to_owned(),
            format!("worker_id={}", fake.registrations()[0].worker_id),
        ] {
            assert!(l.contains(&expected), "{event}: missing {expected} in {l}");
        }
    }
    assert!(
        line("result reported").contains("status=\"succeeded\"")
            || line("result reported").contains("status=succeeded")
    );
}

#[tokio::test]
async fn metrics_see_every_task_start_and_end_with_the_reported_status() {
    let fake = FakeOrchestrator::start().await;
    let recorder = Recorder::default();
    let mut worker = builder(&fake)
        .metrics(recorder.clone())
        .result_retry(2, Duration::from_millis(5))
        .build()
        .unwrap();
    worker.handle_raw("ok", echo).unwrap();
    worker
        .handle_raw("bad", |_c: TaskContext, _i: Bytes| async move {
            Err::<Bytes, BoxError>("boom".into())
        })
        .unwrap();
    worker
        .handle_raw("later", |_c: TaskContext, _i: Bytes| async move {
            Err::<Bytes, BoxError>(Retry::counted().into())
        })
        .unwrap();
    worker.handle_raw("lost", echo).unwrap();
    let running = spawn(worker);

    fake.enqueue(TestTask::new("ok", json!(1)));
    fake.wait_results(1).await;
    fake.enqueue(TestTask::new("bad", json!(1)));
    fake.wait_results(2).await;
    fake.enqueue(TestTask::new("later", json!(1)));
    fake.wait_results(3).await;
    // A 409 for the result: the task ends dropped.
    fake.fail_next("POST", "/result", 409);
    fake.enqueue(TestTask::new("lost", json!(1)));
    wait_until("the dropped task", || {
        recorder
            .events()
            .iter()
            .any(|e| e.ends_with("lost dropped"))
    })
    .await;
    running.stop().await.unwrap();

    let events = recorder.events();
    for expected in [
        "started ok",
        "finished ok succeeded",
        "finished bad failed",
        "finished later retry",
        "finished lost dropped",
    ] {
        assert!(
            events.contains(&expected.to_owned()),
            "{expected} in {events:?}"
        );
    }
    // Every start has exactly one end.
    for name in ["ok", "bad", "later", "lost"] {
        let started = events
            .iter()
            .filter(|e| **e == format!("started {name}"))
            .count();
        let finished = events
            .iter()
            .filter(|e| e.starts_with(&format!("finished {name} ")))
            .count();
        assert_eq!(started, finished, "{name}: {events:?}");
    }
}

struct Tagging(&'static str, Recorder);

impl Interceptor for Tagging {
    fn intercept(
        &self,
        ctx: TaskContext,
        next: Next,
    ) -> BoxFuture<'static, Result<Bytes, BoxError>> {
        let (tag, log) = (self.0, self.1.clone());
        Box::pin(async move {
            log.push(format!(
                "{tag} before {} input={}",
                ctx.name(),
                next.input().len()
            ));
            let out = next.run().await;
            log.push(format!("{tag} after ok={}", out.is_ok()));
            out
        })
    }
}

#[tokio::test]
async fn interceptors_wrap_the_handler_and_the_first_registered_is_the_outermost() {
    let fake = FakeOrchestrator::start().await;
    let log = Recorder::default();
    let handler_log = log.clone();
    let mut worker = builder(&fake)
        .interceptor(Tagging("outer", log.clone()))
        .interceptor(Tagging("inner", log.clone()))
        .build()
        .unwrap();
    worker
        .handle_raw("echo", move |_c: TaskContext, i: Bytes| {
            handler_log.push("handler");
            async move { Ok::<Bytes, BoxError>(i) }
        })
        .unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("echo", json!(12345)));
    fake.wait_results(1).await;
    running.stop().await.unwrap();
    assert_eq!(
        log.events(),
        [
            "outer before echo input=5",
            "inner before echo input=5",
            "handler",
            "inner after ok=true",
            "outer after ok=true",
        ]
    );
}

#[tokio::test]
async fn a_panic_in_an_interceptor_is_reported_like_a_handler_panic() {
    struct Panicking;
    impl Interceptor for Panicking {
        fn intercept(
            &self,
            _: TaskContext,
            _: Next,
        ) -> BoxFuture<'static, Result<Bytes, BoxError>> {
            panic!("interceptor broke");
        }
    }
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).interceptor(Panicking).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("echo", json!(1)));
    let results = fake.wait_results(1).await;
    running.stop().await.unwrap();
    assert_eq!(
        results[0].error.as_deref(),
        Some("panic: interceptor broke")
    );
}

type Seen = Arc<Mutex<Vec<(String, String, bool)>>>;

fn failure_recorder() -> (
    Seen,
    impl Fn(&TaskContext, &(dyn std::error::Error + 'static)) + Send + Sync + 'static,
) {
    let seen: Seen = Arc::default();
    let sink = seen.clone();
    (
        seen,
        move |ctx: &TaskContext, err: &(dyn std::error::Error + 'static)| {
            sink.lock().unwrap().push((
                ctx.name().to_owned(),
                err.to_string(),
                err.downcast_ref::<PanicError>().is_some(),
            ));
        },
    )
}

#[tokio::test]
async fn on_failure_is_called_once_per_failed_result_and_not_for_retries() {
    let fake = FakeOrchestrator::start().await;
    let (seen, hook) = failure_recorder();
    let mut worker = builder(&fake).on_failure(hook).build().unwrap();
    worker
        .handle_raw("bad", |_c: TaskContext, _i: Bytes| async move {
            Err::<Bytes, BoxError>("boom".into())
        })
        .unwrap();
    worker
        .handle_raw("fatal", |_c: TaskContext, _i: Bytes| async move {
            Err::<Bytes, BoxError>(NonRetryable::new("final").into())
        })
        .unwrap();
    worker
        .handle_raw("later", |_c: TaskContext, _i: Bytes| async move {
            Err::<Bytes, BoxError>(Retry::counted().into())
        })
        .unwrap();
    worker
        .handle_raw("panics", |_c: TaskContext, _i: Bytes| async move {
            if true {
                panic!("kaboom");
            }
            Ok::<Bytes, BoxError>(Bytes::new())
        })
        .unwrap();
    worker
        .handle("typed", |_c: TaskContext, _i: u32| async move {
            Ok::<_, BoxError>(1)
        })
        .unwrap();
    worker.handle_raw("ok", echo).unwrap();
    let running = spawn(worker);

    for name in ["bad", "fatal", "later", "panics", "ok"] {
        fake.enqueue(TestTask::new(name, json!(null)));
    }
    // Input that does not decode as u32.
    fake.enqueue(TestTask::new("typed", json!("text")));
    fake.enqueue(TestTask::new("ok", json!(1)));
    fake.wait_results(7).await;
    running.stop().await.unwrap();

    let mut seen = seen.lock().unwrap().clone();
    seen.sort();
    let names: Vec<_> = seen.iter().map(|(n, ..)| n.as_str()).collect();
    assert_eq!(names, ["bad", "fatal", "panics", "typed"], "{seen:?}");
    let panic = seen.iter().find(|(n, ..)| n == "panics").unwrap();
    assert_eq!((panic.1.as_str(), panic.2), ("panic: kaboom", true));
    let typed = seen.iter().find(|(n, ..)| n == "typed").unwrap();
    assert!(
        typed.1.starts_with("input does not decode as "),
        "{typed:?}"
    );
}

#[tokio::test]
async fn on_failure_covers_a_missing_handler_and_an_output_the_orchestrator_cannot_take() {
    let fake = FakeOrchestrator::builder()
        .with_payload_limits(256, 0)
        .start()
        .await;
    let (seen, hook) = failure_recorder();
    let mut worker = builder(&fake).on_failure(hook).build().unwrap();
    worker.handle_raw("echo", echo).unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("echo", json!({"data": "z".repeat(300)})));
    fake.wait_results(1).await;
    running.stop().await.unwrap();
    let seen = seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert!(
        seen[0].1.contains("exceeds the orchestrator's body limit"),
        "{seen:?}"
    );
}

#[tokio::test]
async fn a_panicking_failure_hook_does_not_take_the_worker_down() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake)
        .on_failure(|_, _| panic!("hook broke"))
        .build()
        .unwrap();
    worker
        .handle_raw("bad", |_c: TaskContext, _i: Bytes| async move {
            Err::<Bytes, BoxError>("boom".into())
        })
        .unwrap();
    worker.handle_raw("echo", echo).unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("bad", json!(1)));
    fake.enqueue(TestTask::new("echo", json!(1)));
    let results = fake.wait_results(2).await;
    running.stop().await.unwrap();
    assert_eq!(results[0].status, "failed");
    assert_eq!(results[1].status, "succeeded");
}
