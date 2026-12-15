use std::collections::HashMap;

use crate::worker::{ErrorKind, Worker};

fn build(env: HashMap<&str, &str>) -> Result<Worker, crate::worker::Error> {
    Worker::builder().env(env).build()
}

#[test]
fn missing_url_is_a_config_error() {
    let err = build(HashMap::new()).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Config);
    assert_eq!(err.to_string(), "worker: CELLO_ORCHESTRATOR_URL is not set");
}

#[test]
fn url_comes_from_the_environment_and_loses_its_trailing_slash() {
    let env = HashMap::from([(
        "CELLO_ORCHESTRATOR_URL",
        "http://orchestrator.cello.svc:8080/",
    )]);
    let worker = build(env).unwrap();
    assert_eq!(
        worker.transport.url("/v1/workers"),
        "http://orchestrator.cello.svc:8080/v1/workers"
    );
}

#[test]
fn an_empty_url_counts_as_unset() {
    let err = build(HashMap::from([("CELLO_ORCHESTRATOR_URL", "")])).unwrap_err();
    assert_eq!(err.to_string(), "worker: CELLO_ORCHESTRATOR_URL is not set");
}

#[test]
fn the_url_must_be_http_or_https_with_a_host() {
    for bad in [
        "ftp://orchestrator",
        "orchestrator:8080",
        "http://",
        "not a url",
    ] {
        let err = Worker::builder()
            .base_url(bad)
            .env(HashMap::new())
            .build()
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Config, "{bad}");
        assert_eq!(
            err.to_string(),
            format!("worker: base URL \"{bad}\" must be http or https with a host")
        );
    }
}

#[test]
fn the_name_defaults_to_the_hostname_variable() {
    let env = HashMap::from([
        ("CELLO_ORCHESTRATOR_URL", "http://o"),
        ("HOSTNAME", "pod-1"),
    ]);
    assert_eq!(build(env).unwrap().cfg.name, "pod-1");
}

#[tokio::test]
async fn run_without_handlers_sends_nothing() {
    let fake = crate::testkit::FakeOrchestrator::start().await;
    let worker = super::builder(&fake).build().unwrap();
    let err = worker.run(std::future::pending()).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Config);
    assert_eq!(
        err.to_string(),
        "worker: run: no task handlers are registered"
    );
    assert!(fake.requests().is_empty());
}
