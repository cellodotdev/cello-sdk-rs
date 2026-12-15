use std::collections::HashMap;
use std::time::Duration;

use bytes::Bytes;
use serde_json::json;

use super::{builder, capture_logs, spawn, wait_until};
use crate::testkit::{FakeOrchestrator, TestTask};
use crate::worker::{ErrorKind, TaskContext, Worker};
use crate::{
    BoxError, BoxFuture, CredentialError, CredentialSource, StaticToken, Token, TokenFile,
};

const SECRET: &str = "SECRET-TOKEN-VALUE-0123";

fn authorizations(fake: &FakeOrchestrator) -> Vec<Option<String>> {
    fake.requests()
        .iter()
        .map(|r| r.header("authorization").map(str::to_owned))
        .collect()
}

fn with_echo(mut worker: Worker) -> Worker {
    worker
        .handle_raw("echo", |_c: TaskContext, i: Bytes| async move {
            Ok::<Bytes, BoxError>(i)
        })
        .unwrap();
    worker
}

#[tokio::test]
async fn a_static_token_is_sent_on_every_worker_request() {
    let fake = FakeOrchestrator::start().await;
    let worker = with_echo(
        builder(&fake)
            .credentials(StaticToken::new(SECRET).unwrap())
            .build()
            .unwrap(),
    );
    let running = spawn(worker);
    fake.enqueue(TestTask::new("echo", json!(1)));
    fake.wait_results(1).await;
    running.stop().await.unwrap();

    let sent = authorizations(&fake);
    assert!(sent.len() >= 5, "{:?}", fake.request_lines());
    assert!(
        sent.iter()
            .all(|a| a.as_deref() == Some(&format!("Bearer {SECRET}"))),
        "{:?}",
        fake.request_lines()
    );
}

#[tokio::test]
async fn rewriting_the_token_file_changes_the_header_of_the_next_request() {
    let fake = FakeOrchestrator::start().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    std::fs::write(&path, "first-token\n").unwrap();
    let worker = with_echo(
        builder(&fake)
            .credentials(TokenFile::new(&path))
            .build()
            .unwrap(),
    );
    let running = spawn(worker);
    wait_until("a heartbeat", || {
        fake.request_lines()
            .iter()
            .any(|l| l.ends_with("/heartbeat"))
    })
    .await;
    assert_eq!(
        authorizations(&fake)[0].as_deref(),
        Some("Bearer first-token")
    );

    std::fs::write(&path, "  second-token \n").unwrap();
    let seen = fake.requests().len();
    wait_until("a request with the new token", || {
        authorizations(&fake)
            .iter()
            .skip(seen)
            .any(|a| a.as_deref() == Some("Bearer second-token"))
    })
    .await;
    running.stop().await.unwrap();
    // Every request after the rewrite carries the new token.
    let later: Vec<_> = authorizations(&fake).into_iter().skip(seen + 1).collect();
    assert!(
        later
            .iter()
            .all(|a| a.as_deref() == Some("Bearer second-token"))
    );
}

#[tokio::test]
async fn no_credentials_sends_no_header_whatever_the_environment_says() {
    let fake = FakeOrchestrator::start().await;
    let worker = with_echo(
        builder(&fake)
            .env(HashMap::from([("CELLO_TOKEN", SECRET)]))
            .no_credentials()
            .build()
            .unwrap(),
    );
    let running = spawn(worker);
    wait_until("the registration", || fake.registrations().len() == 1).await;
    running.stop().await.unwrap();
    assert!(authorizations(&fake).iter().all(Option::is_none));
}

#[tokio::test]
async fn the_environment_supplies_the_credentials_when_none_are_given() {
    let fake = FakeOrchestrator::start().await;
    let worker = with_echo(
        builder(&fake)
            .env(HashMap::from([("CELLO_TOKEN", "  env-token\n")]))
            .build()
            .unwrap(),
    );
    let running = spawn(worker);
    wait_until("the registration", || fake.registrations().len() == 1).await;
    running.stop().await.unwrap();
    assert_eq!(
        authorizations(&fake)[0].as_deref(),
        Some("Bearer env-token")
    );
}

#[tokio::test]
async fn the_token_file_wins_over_the_token_variable() {
    let fake = FakeOrchestrator::start().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    std::fs::write(&path, "from-file").unwrap();
    let worker = with_echo(
        builder(&fake)
            .env(HashMap::from([
                ("CELLO_TOKEN_FILE", path.to_str().unwrap()),
                ("CELLO_TOKEN", "from-variable"),
            ]))
            .build()
            .unwrap(),
    );
    let running = spawn(worker);
    wait_until("the registration", || fake.registrations().len() == 1).await;
    running.stop().await.unwrap();
    assert_eq!(
        authorizations(&fake)[0].as_deref(),
        Some("Bearer from-file")
    );
}

#[test]
fn empty_variables_count_as_unset_and_a_bad_static_token_fails_the_build() {
    let env = |pairs: &[(&'static str, &'static str)]| -> HashMap<&str, &str> {
        pairs.iter().copied().collect()
    };
    let build = |env| Worker::builder().base_url("http://o").env(env).build();
    assert!(build(env(&[("CELLO_TOKEN", ""), ("CELLO_TOKEN_FILE", "")])).is_ok());
    assert!(build(env(&[("CELLO_TOKEN", "  \n")])).is_ok());
    let err = build(env(&[("CELLO_TOKEN", "a\nb")])).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Credentials);
    assert_eq!(
        err.to_string(),
        "worker: credentials: cello: token contains control characters"
    );
}

#[tokio::test]
async fn a_401_on_registration_returns_unauthorized_after_exactly_one_request() {
    let fake = FakeOrchestrator::start().await;
    fake.fail_next("POST", "/v1/workers", 401);
    let worker = with_echo(
        builder(&fake)
            .credentials(StaticToken::new(SECRET).unwrap())
            .build()
            .unwrap(),
    );
    let err = worker.run(std::future::pending()).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unauthorized);
    assert_eq!(fake.request_lines(), ["POST /v1/workers"]);
    assert!(!err.to_string().contains(SECRET));
}

#[tokio::test]
async fn a_403_is_forbidden_and_not_retried() {
    let fake = FakeOrchestrator::start().await;
    fake.fail_next("POST", "/v1/workers", 403);
    let worker = with_echo(builder(&fake).build().unwrap());
    let err = worker.run(std::future::pending()).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Forbidden);
    assert_eq!(fake.request_lines().len(), 1);
}

#[tokio::test]
async fn a_401_on_heartbeat_ends_the_worker_without_registering_again() {
    let fake = FakeOrchestrator::start().await;
    fake.fail_next("POST", "/heartbeat", 401);
    let worker = with_echo(builder(&fake).build().unwrap());
    let err = worker.run(std::future::pending()).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unauthorized);
    assert_eq!(fake.registrations().len(), 1);
}

#[tokio::test]
async fn a_missing_token_file_fails_startup_and_names_the_path() {
    let fake = FakeOrchestrator::start().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("missing-token");
    let worker = with_echo(
        builder(&fake)
            .credentials(TokenFile::new(&path))
            .build()
            .unwrap(),
    );
    let err = worker.run(std::future::pending()).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Credentials);
    assert!(err.to_string().contains(path.to_str().unwrap()), "{err}");
    assert!(
        err.to_string()
            .starts_with("worker: register: cello: token file "),
        "{err}"
    );
    // Nothing was sent: there was no token to send.
    assert!(fake.requests().is_empty());
}

#[tokio::test]
async fn an_empty_token_file_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    std::fs::write(&path, " \n").unwrap();
    let err = TokenFile::new(&path).token().await.unwrap_err();
    assert_eq!(
        err.to_string(),
        format!("cello: token file {} is empty", path.display())
    );
}

#[test]
fn credential_types_print_redacted_and_never_the_token() {
    let token = Token::new(SECRET).unwrap();
    let static_token = StaticToken::new(SECRET).unwrap();
    for text in [
        format!("{token} {token:?} {token:#?}"),
        format!("{static_token} {static_token:?} {static_token:#?}"),
        format!("{:?}", TokenFile::new("/var/run/token")),
    ] {
        assert!(text.contains("REDACTED"), "{text}");
        assert!(!text.contains(SECRET), "{text}");
    }
    assert_eq!(token.expose(), SECRET);
}

#[test]
fn tokens_with_control_characters_or_nothing_are_rejected() {
    for bad in ["a\nb", "a\tb", "tok\r", "x\u{7f}"] {
        assert!(
            matches!(Token::new(bad), Err(CredentialError::ControlCharacters)),
            "{bad:?}"
        );
    }
    assert!(matches!(Token::new(""), Err(CredentialError::Empty)));
    assert!(matches!(
        StaticToken::new("  "),
        Err(CredentialError::EmptyStatic)
    ));
    let err = StaticToken::new("a\nb").unwrap_err();
    assert_eq!(err.to_string(), "cello: token contains control characters");
    assert_eq!(
        StaticToken::new("  padded \n").unwrap().token_value(),
        "padded"
    );
}

impl StaticToken {
    fn token_value(&self) -> String {
        futures_lite_block(self.token()).expose().to_owned()
    }
}

/// Resolves a future that is already ready.
fn futures_lite_block(fut: BoxFuture<'_, Result<Token, CredentialError>>) -> Token {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(fut)
        .unwrap()
}

struct Failing;

impl CredentialSource for Failing {
    fn token(&self) -> BoxFuture<'_, Result<Token, CredentialError>> {
        Box::pin(async { Token::new("not\nvalid") })
    }
}

struct NonAscii;

impl CredentialSource for NonAscii {
    fn token(&self) -> BoxFuture<'_, Result<Token, CredentialError>> {
        Box::pin(async { Token::new("tökén") })
    }
}

#[tokio::test]
async fn a_custom_source_that_fails_or_is_not_header_safe_ends_the_worker_before_sending() {
    let fake = FakeOrchestrator::start().await;
    let worker = with_echo(builder(&fake).credentials(Failing).build().unwrap());
    let err = worker.run(std::future::pending()).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Credentials);
    assert!(
        err.to_string()
            .ends_with("cello: token contains control characters"),
        "{err}"
    );

    let worker = with_echo(builder(&fake).credentials(NonAscii).build().unwrap());
    let err = worker.run(std::future::pending()).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Credentials);
    assert!(!err.to_string().contains("tökén"), "{err}");
    assert!(fake.requests().is_empty());
}

#[tokio::test]
async fn logs_and_errors_contain_no_token_value() {
    let (logs, _guard) = capture_logs();
    let fake = FakeOrchestrator::start().await;
    // Provoke warnings and errors on every path.
    fake.fail_next("POST", "/heartbeat", 500);
    fake.fail_next("POST", "/result", 500);
    let mut worker = builder(&fake)
        .credentials(StaticToken::new(SECRET).unwrap())
        .result_retry(3, Duration::from_millis(5))
        .build()
        .unwrap();
    assert!(!format!("{worker:?}").contains(SECRET));
    worker
        .handle_raw("echo", |_c: TaskContext, i: Bytes| async move {
            Ok::<Bytes, BoxError>(i)
        })
        .unwrap();
    let running = spawn(worker);
    fake.enqueue(TestTask::new("echo", json!(1)));
    fake.wait_results(1).await;
    wait_until("a failed heartbeat", || {
        logs.text().contains("heartbeat failed")
    })
    .await;
    running.stop().await.unwrap();

    fake.fail_next("POST", "/v1/workers", 403);
    let worker = with_echo(
        builder(&fake)
            .credentials(StaticToken::new(SECRET).unwrap())
            .build()
            .unwrap(),
    );
    let err = worker.run(std::future::pending()).await.unwrap_err();
    assert!(!err.to_string().contains(SECRET));
    assert!(!format!("{err:?}").contains(SECRET));
    let text = logs.text();
    // The heartbeat warning was captured, so a leak on any logged path would show up here.
    assert!(text.contains("heartbeat failed"), "{text}");
    assert!(!text.contains(SECRET), "{text}");
}
