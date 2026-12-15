use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use serde_json::json;
use tokio::sync::{Notify, mpsc};

use super::{builder, spawn, wait_until};
use crate::BoxError;
use crate::testkit::{FakeOrchestrator, TestTask};
use crate::worker::{CancelReason, ErrorKind, Stopped, TaskContext, Worker};

fn position(lines: &[String], needle: &str) -> usize {
    lines
        .iter()
        .position(|l| l.contains(needle))
        .unwrap_or_else(|| panic!("no request containing {needle:?} in {lines:#?}"))
}

#[tokio::test]
async fn shutdown_drains_stops_polling_and_deregisters() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker
        .handle_raw("echo", |_c: TaskContext, i: Bytes| async move {
            Ok::<Bytes, BoxError>(i)
        })
        .unwrap();
    let running = spawn(worker);
    wait_until("a poll", || {
        fake.request_lines().iter().any(|l| l.ends_with("/poll"))
    })
    .await;
    assert_eq!(running.stop().await.unwrap(), Stopped::Shutdown);

    let lines = fake.request_lines();
    let drain = position(&lines, "/drain");
    let delete = position(&lines, "DELETE");
    assert!(drain < delete);
    // No poll starts after the drain request: the held poll was abandoned.
    assert!(
        !lines[drain..].iter().any(|l| l.ends_with("/poll")),
        "{lines:#?}"
    );
    assert_eq!(lines.iter().filter(|l| l.contains("DELETE")).count(), 1);
}

#[tokio::test]
async fn a_handler_that_finishes_within_the_drain_timeout_reports_before_deregistration() {
    let fake = Arc::new(FakeOrchestrator::start().await);
    let release = Arc::new(Notify::new());
    let (started_tx, mut started) = mpsc::unbounded_channel();
    let mut worker = builder(&fake)
        .drain_timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let gate = release.clone();
    worker
        .handle_raw("wait", move |_c: TaskContext, i: Bytes| {
            let (gate, started_tx) = (gate.clone(), started_tx.clone());
            async move {
                let _ = started_tx.send(());
                gate.notified().await;
                Ok::<Bytes, BoxError>(i)
            }
        })
        .unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("wait", json!("done")));
    started.recv().await.unwrap();

    let stopping = tokio::spawn(running.stop());
    wait_until("the drain request", || {
        fake.request_lines().iter().any(|l| l.ends_with("/drain"))
    })
    .await;
    // Heartbeats continue during the drain, and the handler is still running.
    let before = fake
        .request_lines()
        .iter()
        .filter(|l| l.ends_with("/heartbeat"))
        .count();
    wait_until("a heartbeat during the drain", || {
        fake.request_lines()
            .iter()
            .filter(|l| l.ends_with("/heartbeat"))
            .count()
            > before
    })
    .await;
    assert!(!fake.request_lines().iter().any(|l| l.contains("DELETE")));
    release.notify_one();
    assert_eq!(stopping.await.unwrap().unwrap(), Stopped::Shutdown);

    let lines = fake.request_lines();
    let (drain, result, delete) = (
        position(&lines, "/drain"),
        position(&lines, "/result"),
        position(&lines, "DELETE"),
    );
    assert!(drain < result && result < delete, "{lines:#?}");
    assert_eq!(fake.results()[0].status, "succeeded");
}

#[tokio::test]
async fn a_handler_that_outlives_the_drain_timeout_is_cancelled_with_shutdown_and_the_worker_deregisters()
 {
    let fake = FakeOrchestrator::start().await;
    let (tx, mut reasons) = mpsc::unbounded_channel();
    let mut worker = builder(&fake)
        .drain_timeout(Duration::from_millis(300))
        .build()
        .unwrap();
    worker
        .handle_raw("wait", move |c: TaskContext, _i: Bytes| {
            let tx = tx.clone();
            async move {
                let _ = tx.send(None);
                c.cancelled().await;
                let _ = tx.send(c.cancel_reason());
                Err::<Bytes, BoxError>("cancelled".into())
            }
        })
        .unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("wait", json!(1)));
    assert_eq!(reasons.recv().await.unwrap(), None);

    let started = std::time::Instant::now();
    running.stop().await.unwrap();
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert_eq!(reasons.recv().await.unwrap(), Some(CancelReason::Shutdown));
    let lines = fake.request_lines();
    assert!(lines.iter().any(|l| l.contains("DELETE")), "{lines:#?}");
    assert!(fake.results().is_empty());
}

#[tokio::test]
async fn hooks_run_once_each_in_order_after_deregistration_and_a_failing_hook_does_not_stop_the_next()
 {
    let fake = Arc::new(FakeOrchestrator::start().await);
    let log = Arc::new(Mutex::new(Vec::<String>::new()));
    let hook = |name: &'static str, fail: bool| {
        let (fake, log) = (fake.clone(), log.clone());
        move || async move {
            let deregistered = fake.request_lines().iter().any(|l| l.contains("DELETE"));
            log.lock()
                .unwrap()
                .push(format!("{name} after_delete={deregistered}"));
            if fail {
                Err::<(), BoxError>("hook failed".into())
            } else {
                Ok(())
            }
        }
    };
    let mut worker = builder(&fake)
        .on_shutdown(hook("first", true))
        .on_shutdown(hook("second", false))
        .build()
        .unwrap();
    worker
        .handle_raw("echo", |_c: TaskContext, i: Bytes| async move {
            Ok::<Bytes, BoxError>(i)
        })
        .unwrap();
    let running = spawn(worker);
    wait_until("the registration", || fake.registrations().len() == 1).await;
    running.stop().await.unwrap();
    assert_eq!(
        *log.lock().unwrap(),
        ["first after_delete=true", "second after_delete=true"]
    );
}

#[tokio::test]
async fn hooks_also_run_when_the_worker_stops_with_an_error() {
    let fake = FakeOrchestrator::start().await;
    fake.fail_next("POST", "/v1/workers", 401);
    let ran = Arc::new(Mutex::new(0));
    let counter = ran.clone();
    let mut worker = builder(&fake)
        .on_shutdown(move || async move {
            *counter.lock().unwrap() += 1;
            Ok(())
        })
        .build()
        .unwrap();
    worker
        .handle_raw("echo", |_c: TaskContext, i: Bytes| async move {
            Ok::<Bytes, BoxError>(i)
        })
        .unwrap();
    let err = worker.run(std::future::pending()).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unauthorized);
    assert_eq!(*ran.lock().unwrap(), 1);
}

#[tokio::test]
async fn shutdown_before_registration_succeeds_stops_without_a_deregister() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake)
        .register_backoff(Duration::from_secs(60), Duration::from_secs(60))
        .build()
        .unwrap();
    worker
        .handle_raw("echo", |_c: TaskContext, i: Bytes| async move {
            Ok::<Bytes, BoxError>(i)
        })
        .unwrap();
    fake.fail_next("POST", "/v1/workers", 500);
    let running = spawn(worker);
    wait_until("the failed registration", || {
        !fake.request_lines().is_empty()
    })
    .await;
    assert_eq!(running.stop().await.unwrap(), Stopped::Shutdown);
    assert_eq!(fake.request_lines(), ["POST /v1/workers"]);
}

#[tokio::test]
async fn without_the_drain_feature_no_drain_request_is_sent() {
    let fake = FakeOrchestrator::builder().with_features(&[]).start().await;
    let mut worker = builder(&fake).build().unwrap();
    worker
        .handle_raw("echo", |_c: TaskContext, i: Bytes| async move {
            Ok::<Bytes, BoxError>(i)
        })
        .unwrap();
    let running = spawn(worker);
    wait_until("the registration", || fake.registrations().len() == 1).await;
    running.stop().await.unwrap();
    let lines = fake.request_lines();
    assert!(!lines.iter().any(|l| l.ends_with("/drain")));
    assert!(lines.iter().any(|l| l.contains("DELETE")));
}

fn build_with(env: &[(&str, &str)]) -> Result<Worker, crate::worker::Error> {
    Worker::builder()
        .base_url("http://127.0.0.1:1")
        .env(env.iter().copied().collect::<HashMap<_, _>>())
        .build()
}

#[test]
fn the_drain_timeout_comes_from_the_environment_over_the_code_over_20_seconds() {
    assert_eq!(
        build_with(&[]).unwrap().cfg.drain_timeout,
        Duration::from_secs(20)
    );
    let env = HashMap::from([("CELLO_WORKER_DRAIN_TIMEOUT_SECONDS", "3")]);
    let worker = Worker::builder()
        .base_url("http://o")
        .drain_timeout(Duration::from_secs(9))
        .env(env)
        .build()
        .unwrap();
    assert_eq!(worker.cfg.drain_timeout, Duration::from_secs(3));
    let worker = Worker::builder()
        .base_url("http://o")
        .drain_timeout(Duration::from_secs(9))
        .env(HashMap::new())
        .build()
        .unwrap();
    assert_eq!(worker.cfg.drain_timeout, Duration::from_secs(9));
    assert_eq!(
        build_with(&[("CELLO_WORKER_DRAIN_TIMEOUT_SECONDS", "")])
            .unwrap()
            .cfg
            .drain_timeout,
        Duration::from_secs(20)
    );
}

#[test]
fn an_invalid_drain_timeout_fails_the_build() {
    for bad in ["0", "86401", "abc", "-5", "1.5"] {
        let err = build_with(&[("CELLO_WORKER_DRAIN_TIMEOUT_SECONDS", bad)]).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Config);
        assert_eq!(
            err.to_string(),
            format!(
                "worker: CELLO_WORKER_DRAIN_TIMEOUT_SECONDS=\"{bad}\" is not an integer from 1 to 86400"
            )
        );
    }
    let err = Worker::builder()
        .base_url("http://o")
        .drain_timeout(Duration::ZERO)
        .env(HashMap::new())
        .build()
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "worker: drain timeout must be greater than zero"
    );
}

#[tokio::test(start_paused = true)]
async fn with_a_drain_timeout_of_3_seconds_a_blocked_handler_is_cancelled_after_3_seconds() {
    let fake = FakeOrchestrator::start().await;
    let (tx, mut cancelled) = mpsc::unbounded_channel();
    let mut worker = Worker::builder()
        .base_url(fake.url())
        .name("w")
        .env(HashMap::from([("CELLO_WORKER_DRAIN_TIMEOUT_SECONDS", "3")]))
        .build()
        .unwrap();
    worker
        .handle_raw("wait", move |c: TaskContext, _i: Bytes| {
            let tx = tx.clone();
            async move {
                let _ = tx.send(None);
                c.cancelled().await;
                let _ = tx.send(Some(tokio::time::Instant::now()));
                Err::<Bytes, BoxError>("cancelled".into())
            }
        })
        .unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("wait", json!(1)));
    assert!(cancelled.recv().await.unwrap().is_none());

    let started = tokio::time::Instant::now();
    running.stop().await.unwrap();
    let at = cancelled.recv().await.unwrap().unwrap();
    let waited = at - started;
    assert!(
        waited >= Duration::from_secs(3) && waited < Duration::from_secs(4),
        "{waited:?}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_signal_completes_on_sigterm() {
    let signal = tokio::spawn(crate::worker::shutdown_signal());
    // Give the task time to install its handlers: a SIGTERM before that kills the process.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let status = std::process::Command::new("kill")
        .args(["-TERM", &std::process::id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
    tokio::time::timeout(Duration::from_secs(5), signal)
        .await
        .expect("shutdown_signal completes")
        .unwrap();
}
