use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use serde_json::json;

use super::{builder, spawn, wait_until};
use crate::BoxError;
use crate::testkit::{FakeOrchestrator, TestTask};
use crate::worker::{Error, ErrorKind, Worker};

fn build(env: &[(&str, &str)]) -> Result<Worker, Error> {
    Worker::builder()
        .base_url("http://127.0.0.1:1")
        .name("w")
        .env(env.iter().copied().collect::<HashMap<_, _>>())
        .build()
}

async fn echo(_ctx: crate::worker::TaskContext, input: Bytes) -> Result<Bytes, BoxError> {
    Ok(input)
}

#[tokio::test]
async fn capacity_comes_from_the_environment_over_the_code() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake)
        .capacity(2)
        .env(HashMap::from([("CELLO_WORKER_CAPACITY", "4")]))
        .build()
        .unwrap();
    worker.handle_raw("echo", echo).unwrap();
    let running = spawn(worker);
    wait_until("the registration", || fake.registrations().len() == 1).await;
    running.stop().await.unwrap();
    assert_eq!(fake.registrations()[0].capacity, 4);
}

#[tokio::test]
async fn capacity_defaults_to_one_and_takes_the_code_value() {
    assert_eq!(build(&[]).unwrap().cfg.capacity, 1);
    let worker = Worker::builder()
        .base_url("http://o")
        .capacity(7)
        .env(HashMap::new())
        .build()
        .unwrap();
    assert_eq!(worker.cfg.capacity, 7);
}

#[tokio::test]
async fn a_capacity_outside_1_to_1024_fails_at_build_time_and_sends_nothing() {
    let fake = FakeOrchestrator::start().await;
    for bad in ["0", "1025", "abc", "-1", "2.5"] {
        let err = builder(&fake)
            .env(HashMap::from([("CELLO_WORKER_CAPACITY", bad)]))
            .build()
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Config);
        assert_eq!(
            err.to_string(),
            format!("worker: CELLO_WORKER_CAPACITY=\"{bad}\" is not an integer from 1 to 1024")
        );
    }
    for bad in [0, 1025] {
        let err = builder(&fake).capacity(bad).build().unwrap_err();
        assert_eq!(
            err.to_string(),
            format!("worker: capacity {bad} is not an integer from 1 to 1024")
        );
    }
    assert!(fake.requests().is_empty());
}

#[test]
fn an_empty_capacity_variable_counts_as_unset() {
    assert_eq!(
        build(&[("CELLO_WORKER_CAPACITY", "")])
            .unwrap()
            .cfg
            .capacity,
        1
    );
}

#[tokio::test]
async fn limited_tasks_get_their_own_registration_and_never_exceed_their_limit() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).build().unwrap();
    let state = Arc::new(Gauges::default());
    // Handlers hold until the test opens the gate, so every task that can run is running.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    for (name, n, gauge) in [
        ("one", 1, state.one.clone()),
        ("three", 3, state.three.clone()),
    ] {
        let (gauge, gate) = (gauge.clone(), gate.clone());
        worker
            .handle_raw(name, move |_ctx, input: Bytes| {
                let (gauge, gate) = (gauge.clone(), gate.clone());
                async move {
                    gauge.enter();
                    let _ = gate.acquire().await;
                    gauge.leave();
                    Ok::<Bytes, BoxError>(input)
                }
            })
            .unwrap()
            .limit(n)
            .unwrap();
    }
    let running = spawn(worker);
    for i in 0..4 {
        fake.enqueue(TestTask::new("one", json!(i)));
    }
    for i in 0..9 {
        fake.enqueue(TestTask::new("three", json!(i)));
    }
    wait_until("every slot busy", || {
        state.one.now() == 1 && state.three.now() == 3
    })
    .await;
    // More polls would have been answered by now if the limit let them.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!((state.one.now(), state.three.now()), (1, 3));

    gate.add_permits(1000);
    fake.wait_results(13).await;
    running.stop().await.unwrap();

    assert_eq!(state.one.max(), 1);
    assert_eq!(state.three.max(), 3);
    // Every task is limited: there is no shared pool.
    let mut regs: Vec<_> = fake
        .registrations()
        .into_iter()
        .map(|r| (r.tasks, r.capacity))
        .collect();
    regs.sort();
    assert_eq!(
        regs,
        vec![(vec!["one".to_owned()], 1), (vec!["three".to_owned()], 3)]
    );
}

#[derive(Default)]
struct Gauges {
    one: Arc<Gauge>,
    three: Arc<Gauge>,
}

#[derive(Default)]
struct Gauge {
    now: AtomicUsize,
    max: AtomicUsize,
}

impl Gauge {
    fn enter(&self) {
        let now = self.now.fetch_add(1, Ordering::SeqCst) + 1;
        self.max.fetch_max(now, Ordering::SeqCst);
    }

    fn leave(&self) {
        self.now.fetch_sub(1, Ordering::SeqCst);
    }

    fn now(&self) -> usize {
        self.now.load(Ordering::SeqCst)
    }

    fn max(&self) -> usize {
        self.max.load(Ordering::SeqCst)
    }
}

#[tokio::test]
async fn unlimited_tasks_share_a_pool_with_the_worker_capacity() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake).capacity(5).build().unwrap();
    worker.handle_raw("a", echo).unwrap();
    worker.handle_raw("b", echo).unwrap();
    worker
        .handle_raw("limited", echo)
        .unwrap()
        .limit(2)
        .unwrap();
    let running = spawn(worker);
    wait_until("both registrations", || fake.registrations().len() == 2).await;
    running.stop().await.unwrap();
    let mut regs: Vec<_> = fake
        .registrations()
        .into_iter()
        .map(|r| (r.tasks, r.capacity, r.name))
        .collect();
    regs.sort();
    assert_eq!(
        regs,
        vec![
            (
                vec!["a".to_owned(), "b".to_owned()],
                5,
                "test-worker".to_owned()
            ),
            (vec!["limited".to_owned()], 2, "test-worker".to_owned()),
        ]
    );
}

#[tokio::test]
async fn limits_outside_1_to_1024_are_refused() {
    let mut worker = build(&[]).unwrap();
    for bad in [0, 1025] {
        let err = worker.handle_raw("echo", echo).and_then(|r| r.limit(bad));
        let err = err.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Config);
        assert_eq!(
            err.to_string(),
            format!("worker: limit: task echo: {bad} is not an integer from 1 to 1024")
        );
        worker = build(&[]).unwrap();
    }
}

#[tokio::test]
async fn both_scope_variables_put_the_scope_in_every_registration() {
    let fake = FakeOrchestrator::start().await;
    let mut worker = builder(&fake)
        .env(HashMap::from([
            ("CELLO_WORKER_NAMESPACE", "shop"),
            ("CELLO_WORKER_PIPELINE", "orders.v2"),
        ]))
        .build()
        .unwrap();
    worker.handle_raw("a", echo).unwrap();
    worker.handle_raw("b", echo).unwrap().limit(2).unwrap();
    let running = spawn(worker);
    wait_until("both registrations", || fake.registrations().len() == 2).await;
    running.stop().await.unwrap();
    for reg in fake.registrations() {
        assert_eq!(reg.scope, Some(("shop".to_owned(), "orders.v2".to_owned())));
    }
    let body: serde_json::Value = serde_json::from_slice(&fake.requests()[0].body).unwrap();
    assert_eq!(
        body["scope"],
        json!({"namespace": "shop", "pipeline": "orders.v2"})
    );
}

#[test]
fn the_environment_scope_overrides_the_code_scope_and_the_code_scope_is_used_alone() {
    let worker = Worker::builder()
        .base_url("http://o")
        .scope("code-ns", "code-pipe")
        .env(HashMap::from([
            ("CELLO_WORKER_NAMESPACE", "env-ns"),
            ("CELLO_WORKER_PIPELINE", "env-pipe"),
        ]))
        .build()
        .unwrap();
    assert_eq!(worker.cfg.scope.unwrap().namespace, "env-ns");
    let worker = Worker::builder()
        .base_url("http://o")
        .scope("code-ns", "code-pipe")
        .env(HashMap::new())
        .build()
        .unwrap();
    assert_eq!(worker.cfg.scope.unwrap().pipeline, "code-pipe");
    assert!(build(&[]).unwrap().cfg.scope.is_none());
}

#[test]
fn one_scope_variable_alone_fails_with_the_exact_text() {
    for env in [
        [("CELLO_WORKER_NAMESPACE", "shop")],
        [("CELLO_WORKER_PIPELINE", "orders")],
    ] {
        let err = build(&env).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Config);
        assert_eq!(
            err.to_string(),
            "worker: CELLO_WORKER_NAMESPACE and CELLO_WORKER_PIPELINE must be set together"
        );
    }
    // An empty variable counts as unset.
    assert!(
        build(&[
            ("CELLO_WORKER_NAMESPACE", "shop"),
            ("CELLO_WORKER_PIPELINE", "")
        ])
        .is_err()
    );
    assert!(
        build(&[
            ("CELLO_WORKER_NAMESPACE", ""),
            ("CELLO_WORKER_PIPELINE", "")
        ])
        .unwrap()
        .cfg
        .scope
        .is_none()
    );
}

#[test]
fn the_scope_must_follow_dns_1123() {
    let err = build(&[
        ("CELLO_WORKER_NAMESPACE", "Shop"),
        ("CELLO_WORKER_PIPELINE", "orders"),
    ])
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "worker: scope namespace \"Shop\" is not a DNS-1123 label"
    );
    // A namespace is a label: no dots.
    assert!(
        build(&[
            ("CELLO_WORKER_NAMESPACE", "a.b"),
            ("CELLO_WORKER_PIPELINE", "p")
        ])
        .is_err()
    );
    let err = build(&[
        ("CELLO_WORKER_NAMESPACE", "shop"),
        ("CELLO_WORKER_PIPELINE", "orders_1"),
    ])
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "worker: scope pipeline \"orders_1\" is not a DNS-1123 subdomain"
    );
    let too_long = "a".repeat(254);
    assert!(
        build(&[
            ("CELLO_WORKER_NAMESPACE", "shop"),
            ("CELLO_WORKER_PIPELINE", &too_long)
        ])
        .is_err()
    );
    assert!(
        build(&[
            ("CELLO_WORKER_NAMESPACE", "shop"),
            ("CELLO_WORKER_PIPELINE", "a..b")
        ])
        .is_err()
    );
    // The code value is validated the same way.
    let err = Worker::builder()
        .base_url("http://o")
        .scope("-x", "p")
        .env(HashMap::new())
        .build()
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Config);
}

#[tokio::test]
async fn a_failed_build_sends_no_request() {
    let fake = FakeOrchestrator::start().await;
    assert!(
        builder(&fake)
            .env(HashMap::from([("CELLO_WORKER_NAMESPACE", "shop")]))
            .build()
            .is_err()
    );
    assert!(fake.requests().is_empty());
}
