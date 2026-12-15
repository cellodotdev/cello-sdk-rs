//! The client against a stub orchestrator on loopback.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;

use super::*;
use crate::testkit::http::{HandlerFn, Response, Server};
use crate::{StaticToken, TokenFile};

const RUN_ID: &str = "00000000-0000-4000-8000-000000000001";

fn run_json(state: &str) -> serde_json::Value {
    json!({
        "id": RUN_ID, "namespace": "shop", "pipeline": "orders", "state": state,
        "stage": "extract", "stageIndex": 0, "stageCount": 2, "failedTasks": 0, "priority": 0,
        "startedAt": "2026-12-10T10:00:00Z",
    })
}

/// A stub that answers every request with `answer`.
async fn stub(
    answer: impl Fn(&crate::testkit::RecordedRequest) -> Response + Send + Sync + 'static,
) -> Server {
    let handler: HandlerFn = Arc::new(move |req| {
        let response = answer(&req);
        Box::pin(async move { response })
    });
    Server::start(handler).await.unwrap()
}

fn client(server: &Server) -> Client {
    Client::builder()
        .base_url(server.url())
        .env(HashMap::new())
        .build()
        .unwrap()
}

fn error_body(status: u16, code: &str, message: &str) -> Response {
    Response::json(status, &json!({"code": code, "error": message}))
}

#[tokio::test]
async fn trigger_sends_the_keys_the_body_and_reports_created_for_201_and_200() {
    let created = Arc::new(Mutex::new(true));
    let flag = created.clone();
    let server = stub(move |_| {
        let status = if *flag.lock().unwrap() { 201 } else { 200 };
        Response::json(status, &run_json("running"))
    })
    .await;
    let client = client(&server);
    let options = TriggerOptions {
        input: Some(json!({"count": 6})),
        priority: Some(5),
        idempotency_key: Some("key-1".into()),
        concurrency_key: Some("lane-a".into()),
        traceparent: Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into()),
        tracestate: Some("vendor=1".into()),
    };

    let (run, was_created) = client
        .trigger_run("shop", "orders", &options)
        .await
        .unwrap();
    assert!(was_created);
    assert_eq!(run.id, RUN_ID);
    assert_eq!(run.state, RunState::Running);

    *created.lock().unwrap() = false;
    let (_, was_created) = client
        .trigger_run("shop", "orders", &options)
        .await
        .unwrap();
    assert!(!was_created);

    let request = &server.requests()[0];
    assert_eq!(
        (request.method.as_str(), request.path.as_str()),
        ("POST", "/v1/pipelines/shop/orders/runs")
    );
    assert_eq!(request.header("idempotency-key"), Some("key-1"));
    assert_eq!(request.header("concurrency-key"), Some("lane-a"));
    assert_eq!(
        request.header("traceparent"),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    );
    assert_eq!(request.header("tracestate"), Some("vendor=1"));
    assert_eq!(request.header("content-type"), Some("application/json"));
    let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
    assert_eq!(body, json!({"input": {"count": 6}, "priority": 5}));
}

#[tokio::test]
async fn a_trigger_without_options_sends_an_empty_object_and_no_key_headers() {
    let server = stub(|_| Response::json(201, &run_json("running"))).await;
    client(&server)
        .trigger_run("shop", "orders", &TriggerOptions::default())
        .await
        .unwrap();
    let request = &server.requests()[0];
    assert_eq!(request.body, "{}");
    for header in [
        "idempotency-key",
        "concurrency-key",
        "traceparent",
        "tracestate",
    ] {
        assert!(request.header(header).is_none(), "{header}");
    }
}

#[tokio::test]
async fn an_invalid_header_value_is_refused_before_sending() {
    let server = stub(|_| Response::json(201, &run_json("running"))).await;
    let options = TriggerOptions {
        idempotency_key: Some("line\nbreak".into()),
        ..TriggerOptions::default()
    };
    let err = client(&server)
        .trigger_run("shop", "orders", &options)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Config);
    assert_eq!(
        err.to_string(),
        "client: trigger_run: Idempotency-Key is not a valid header value"
    );
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn get_run_of_an_unknown_id_is_not_found_with_its_code() {
    let server = stub(|_| error_body(404, "run_not_found", "run not found")).await;
    let err = client(&server).get_run(RUN_ID).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::NotFound);
    assert_eq!(err.code(), Some("run_not_found"));
    assert_eq!(err.status(), Some(404));
    assert_eq!(
        err.to_string(),
        "client: get_run: status 404 run_not_found: run not found"
    );
}

#[tokio::test]
async fn statuses_map_to_error_kinds() {
    for (status, code, kind) in [
        (400, "invalid_request", ErrorKind::Rejected),
        (413, "payload_too_large", ErrorKind::Rejected),
        (401, "unauthenticated", ErrorKind::Unauthorized),
        (403, "forbidden", ErrorKind::Forbidden),
        (404, "pipeline_not_found", ErrorKind::NotFound),
        (409, "run_not_failed", ErrorKind::Conflict),
        (429, "rate_limited", ErrorKind::RateLimited),
        (500, "internal", ErrorKind::Unavailable),
        (503, "unavailable", ErrorKind::Unavailable),
    ] {
        let server = stub(move |_| error_body(status, code, "x")).await;
        let err = client(&server).get_run(RUN_ID).await.unwrap_err();
        assert_eq!(err.kind(), kind, "{status}");
        assert_eq!(err.code(), Some(code));
    }
}

#[tokio::test]
async fn a_429_carries_retry_after_and_an_http_date_counts_as_absent() {
    let server =
        stub(|_| error_body(429, "rate_limited", "slow down").header("retry-after", "7")).await;
    let err = client(&server)
        .trigger_run("shop", "orders", &TriggerOptions::default())
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::RateLimited);
    assert_eq!(err.retry_after(), Some(Duration::from_secs(7)));

    let server = stub(|_| {
        error_body(503, "unavailable", "db").header("retry-after", "Wed, 21 Oct 2026 07:28:00 GMT")
    })
    .await;
    let err = client(&server).get_run(RUN_ID).await.unwrap_err();
    assert_eq!(err.retry_after(), None);
}

#[tokio::test]
async fn a_refused_connection_is_unavailable() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let client = Client::builder()
        .base_url(url)
        .env(HashMap::new())
        .build()
        .unwrap();
    let err = client.get_run(RUN_ID).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unavailable);
    assert_eq!(err.status(), None);
}

#[tokio::test]
async fn an_answer_that_does_not_decode_is_a_protocol_error_without_the_body() {
    let server = stub(|_| Response::json(200, &json!({"secret": "SENTINEL"}))).await;
    let err = client(&server).get_run(RUN_ID).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Protocol);
    assert!(
        err.to_string()
            .starts_with("client: get_run: response does not decode"),
        "{err}"
    );
    assert!(!err.to_string().contains("SENTINEL"));
}

#[tokio::test]
async fn list_runs_sends_its_filters_and_cursor_as_query_parameters() {
    let server = stub(|_| {
        Response::json(
            200,
            &json!({"runs": [run_json("failed")], "nextCursor": "abc"}),
        )
    })
    .await;
    let page = client(&server)
        .list_runs(&ListRunsQuery {
            namespace: Some("shop".into()),
            pipeline: Some("orders".into()),
            state: Some(RunState::Failed),
            started_after: Some("2026-12-01T00:00:00Z".parse().unwrap()),
            started_before: Some("2026-12-10T00:00:00Z".parse().unwrap()),
            limit: Some(25),
            cursor: Some("c ur&sor".into()),
        })
        .await
        .unwrap();
    assert_eq!(page.runs.len(), 1);
    assert_eq!(page.next_cursor.as_deref(), Some("abc"));

    let request = &server.requests()[0];
    assert_eq!(request.path, "/v1/runs");
    let query: HashMap<String, String> = url_pairs(request.query.as_deref().unwrap());
    assert_eq!(
        query,
        HashMap::from([
            ("namespace".to_owned(), "shop".to_owned()),
            ("pipeline".to_owned(), "orders".to_owned()),
            ("state".to_owned(), "failed".to_owned()),
            ("startedAfter".to_owned(), "2026-12-01T00:00:00Z".to_owned()),
            (
                "startedBefore".to_owned(),
                "2026-12-10T00:00:00Z".to_owned()
            ),
            ("limit".to_owned(), "25".to_owned()),
            ("cursor".to_owned(), "c ur&sor".to_owned()),
        ])
    );
}

fn url_pairs(query: &str) -> HashMap<String, String> {
    reqwest::Url::parse(&format!("http://x/?{query}"))
        .unwrap()
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect()
}

#[tokio::test]
async fn unset_filters_send_no_query_string() {
    let server = stub(|_| Response::json(200, &json!({"runs": []}))).await;
    let page = client(&server)
        .list_runs(&ListRunsQuery::default())
        .await
        .unwrap();
    assert!(page.runs.is_empty() && page.next_cursor.is_none());
    assert_eq!(server.requests()[0].query, None);
}

/// Every operation sends the method, path and query the OpenAPI documents name.
#[tokio::test]
async fn every_operation_calls_its_route() {
    let server = stub(|req| match req.path.as_str() {
        "/v1/pipelines" => Response::json(200, &json!({"pipelines": []})),
        "/v1/queues" => Response::json(200, &json!({"queues": []})),
        "/v1/runs" => Response::json(200, &json!({"runs": []})),
        "/v1/audit" => Response::json(200, &json!({"records": []})),
        "/v1/workers" => Response::json(200, &json!({"workers": []})),
        "/v1/tasks" => Response::json(201, &task_json()),
        p if p.ends_with("/orders/runs") => Response::json(201, &run_json("running")),
        p if p.ends_with("/events") => Response::json(200, &json!({"events": [], "nextAfter": 12})),
        p if p.ends_with("/tasks") => Response::json(200, &json!({"tasks": []})),
        p if p.starts_with("/v1/tasks/") => Response::json(200, &task_json()),
        p if p.ends_with("/cancel") || p.ends_with("/retry") => Response::json(200, &run_json("cancelled")),
        p if p.starts_with("/v1/runs/") => Response::json(200, &json!({"stages": [], "id": RUN_ID, "namespace": "n", "pipeline": "p", "state": "running", "stage": "s", "stageIndex": 0, "stageCount": 1, "failedTasks": 0, "priority": 0, "startedAt": "2026-12-10T10:00:00Z"})),
        _ => Response::json(200, &json!({
            "namespace": "shop", "name": "orders", "generation": 3, "stageCount": 2,
            "observedAt": "2026-12-10T10:00:00Z", "suspended": false,
            "accepted": {"status": "True", "reason": "Valid", "message": ""},
            "stages": [{"name": "extract", "image": "img"}], "recentRuns": [],
        })),
    })
    .await;
    let c = client(&server);
    c.list_pipelines(&ListPipelinesQuery {
        namespace: Some("shop".into()),
    })
    .await
    .unwrap();
    c.get_pipeline("shop", "orders").await.unwrap();
    c.trigger_run("shop", "orders", &TriggerOptions::default())
        .await
        .unwrap();
    c.list_queues(&ListQueuesQuery::default()).await.unwrap();
    c.list_runs(&ListRunsQuery::default()).await.unwrap();
    c.get_run(RUN_ID).await.unwrap();
    let events = c
        .list_run_events(
            RUN_ID,
            &ListRunEventsQuery {
                after: Some(3),
                limit: Some(10),
            },
        )
        .await
        .unwrap();
    assert_eq!(events.next_after, Some(12));
    c.list_run_tasks(
        RUN_ID,
        &ListRunTasksQuery {
            stage_index: Some(1),
            state: Some(TaskState::Failed),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    c.cancel_run(RUN_ID).await.unwrap();
    c.retry_run(RUN_ID).await.unwrap();
    c.list_audit_records(&ListAuditRecordsQuery {
        namespace: Some("shop".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    c.enqueue_task(&EnqueueRequest {
        name: "echo".into(),
        input: Some(json!([1])),
    })
    .await
    .unwrap();
    c.get_task(RUN_ID).await.unwrap();
    c.list_workers(&ListWorkersQuery {
        available: Some(true),
        lifecycle: Some(Lifecycle::SingleTask),
        task_name: Some("echo".into()),
        namespace: None,
    })
    .await
    .unwrap();

    let seen: Vec<String> = server
        .requests()
        .iter()
        .map(|r| match &r.query {
            Some(q) => format!("{} {}?{q}", r.method, r.path),
            None => format!("{} {}", r.method, r.path),
        })
        .collect();
    let id = RUN_ID;
    assert_eq!(
        seen,
        [
            "GET /v1/pipelines?namespace=shop".to_owned(),
            "GET /v1/pipelines/shop/orders".to_owned(),
            "POST /v1/pipelines/shop/orders/runs".to_owned(),
            "GET /v1/queues".to_owned(),
            "GET /v1/runs".to_owned(),
            format!("GET /v1/runs/{id}"),
            format!("GET /v1/runs/{id}/events?after=3&limit=10"),
            format!("GET /v1/runs/{id}/tasks?stageIndex=1&state=failed"),
            format!("POST /v1/runs/{id}/cancel"),
            format!("POST /v1/runs/{id}/retry"),
            "GET /v1/audit?namespace=shop".to_owned(),
            "POST /v1/tasks".to_owned(),
            format!("GET /v1/tasks/{id}"),
            "GET /v1/workers?taskName=echo&lifecycle=single-task&available=true".to_owned(),
        ]
    );
    let enqueue: serde_json::Value = serde_json::from_slice(&server.requests()[11].body).unwrap();
    assert_eq!(enqueue, json!({"name": "echo", "input": [1]}));
}

fn task_json() -> serde_json::Value {
    json!({
        "id": RUN_ID, "name": "echo", "state": "queued", "attempt": 0, "maxAttempts": 1, "priority": 0,
        "createdAt": "2026-12-10T10:00:00Z",
    })
}

#[tokio::test]
async fn wait_run_returns_on_a_terminal_state() {
    let polls = Arc::new(Mutex::new(0));
    let counter = polls.clone();
    let server = stub(move |_| {
        let mut n = counter.lock().unwrap();
        *n += 1;
        // running, then a 503, then succeeded.
        match *n {
            1 => Response::json(200, &detail("running")),
            2 => error_body(503, "unavailable", "db"),
            _ => Response::json(200, &detail("succeeded")),
        }
    })
    .await;
    let run = client(&server)
        .wait_run_with_interval(RUN_ID, Duration::from_millis(10))
        .await
        .unwrap();
    assert_eq!(run.state, RunState::Succeeded);
    assert_eq!(*polls.lock().unwrap(), 3);
}

fn detail(state: &str) -> serde_json::Value {
    let mut v = run_json(state);
    v["stages"] = json!([]);
    v
}

#[tokio::test]
async fn wait_run_stops_when_the_callers_timeout_elapses() {
    let server = stub(|_| Response::json(200, &detail("running"))).await;
    let c = client(&server);
    let waited = tokio::time::timeout(
        Duration::from_millis(200),
        c.wait_run_with_interval(RUN_ID, Duration::from_millis(20)),
    )
    .await;
    assert!(
        waited.is_err(),
        "the run never ends, so the wait is cut by the timeout"
    );
    assert!(server.requests().len() >= 3);
}

#[tokio::test]
async fn wait_run_returns_other_errors_at_once() {
    let server = stub(|_| error_body(404, "run_not_found", "no")).await;
    let err = client(&server)
        .wait_run_with_interval(RUN_ID, Duration::from_millis(10))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::NotFound);
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn a_static_token_is_sent_on_client_requests() {
    let server = stub(|_| Response::json(200, &json!({"runs": []}))).await;
    let c = Client::builder()
        .base_url(server.url())
        .credentials(StaticToken::new("client-secret").unwrap())
        .env(HashMap::new())
        .build()
        .unwrap();
    c.list_runs(&ListRunsQuery::default()).await.unwrap();
    assert_eq!(
        server.requests()[0].header("authorization"),
        Some("Bearer client-secret")
    );
    assert!(!format!("{c:?}").contains("client-secret"));
}

#[tokio::test]
async fn rewriting_the_token_file_changes_the_header_of_the_next_client_request() {
    let server = stub(|_| Response::json(200, &json!({"runs": []}))).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    std::fs::write(&path, "first\n").unwrap();
    let c = Client::builder()
        .base_url(server.url())
        .credentials(TokenFile::new(&path))
        .env(HashMap::new())
        .build()
        .unwrap();
    c.list_runs(&ListRunsQuery::default()).await.unwrap();
    std::fs::write(&path, "second\n").unwrap();
    c.list_runs(&ListRunsQuery::default()).await.unwrap();
    let seen: Vec<_> = server
        .requests()
        .iter()
        .map(|r| r.header("authorization").map(str::to_owned))
        .collect();
    assert_eq!(
        seen,
        [
            Some("Bearer first".to_owned()),
            Some("Bearer second".to_owned())
        ]
    );
}

#[tokio::test]
async fn a_credential_error_is_reported_without_sending_a_request() {
    let server = stub(|_| Response::json(200, &json!({"runs": []}))).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("missing");
    let c = Client::builder()
        .base_url(server.url())
        .credentials(TokenFile::new(&path))
        .env(HashMap::new())
        .build()
        .unwrap();
    let err = c.list_runs(&ListRunsQuery::default()).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Credentials);
    assert!(err.to_string().contains(path.to_str().unwrap()), "{err}");
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn the_environment_supplies_the_url_and_the_token() {
    let server = stub(|_| Response::json(200, &json!({"runs": []}))).await;
    let url = server.url();
    let c = Client::builder()
        .env(HashMap::from([
            ("CELLO_ORCHESTRATOR_URL", url.as_str()),
            ("CELLO_TOKEN", "env-token"),
        ]))
        .build()
        .unwrap();
    c.list_runs(&ListRunsQuery::default()).await.unwrap();
    assert_eq!(
        server.requests()[0].header("authorization"),
        Some("Bearer env-token")
    );
}

#[test]
fn building_without_a_url_or_with_a_bad_one_fails() {
    let err = Client::builder().env(HashMap::new()).build().unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Config);
    assert_eq!(err.to_string(), "client: CELLO_ORCHESTRATOR_URL is not set");
    let err = Client::builder()
        .base_url("ftp://x")
        .env(HashMap::new())
        .build()
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "client: base URL \"ftp://x\" must be http or https with a host"
    );
}

#[test]
fn types_ignore_unknown_fields_and_keep_unknown_enum_values() {
    let run: Run = serde_json::from_value(json!({
        "id": RUN_ID, "namespace": "n", "pipeline": "p", "state": "paused-by-aliens",
        "stage": "s", "stageIndex": 0, "stageCount": 1, "failedTasks": 0, "priority": 0,
        "startedAt": "2026-12-10T10:00:00Z", "newField": {"a": 1},
    }))
    .unwrap();
    assert_eq!(run.state, RunState::Other("paused-by-aliens".to_owned()));
    assert_eq!(run.state.as_str(), "paused-by-aliens");
    assert!(!run.state.is_terminal());
    assert_eq!(
        serde_json::to_string(&run.state).unwrap(),
        "\"paused-by-aliens\""
    );
    assert_eq!(RunState::from("failed"), RunState::Failed);
    assert_eq!(
        RunEventType::from("task_retried").to_string(),
        "task_retried"
    );
}

#[test]
fn task_payloads_are_optional_raw_json_and_a_bare_task_has_no_origin() {
    let bare: Task = serde_json::from_value(task_json()).unwrap();
    assert!(bare.input.is_none() && bare.output.is_none() && bare.run_id.is_none());
    let with: Task = serde_json::from_str(
        r#"{"id":"t","name":"echo","state":"succeeded","attempt":1,"maxAttempts":3,"priority":-2,
            "createdAt":"2026-12-10T10:00:00Z","input":{"b":1,  "a":2},"output":[1, 2],
            "runId":"r","namespace":"n","pipeline":"p","stage":"echo","stageIndex":1,"batchIndex":2,"batchCount":5}"#,
    )
    .unwrap();
    assert_eq!(with.input.as_ref().unwrap().get(), r#"{"b":1,  "a":2}"#);
    assert_eq!(with.output.as_ref().unwrap().get(), "[1, 2]");
    assert_eq!(
        (with.stage_index, with.batch_index, with.batch_count),
        (Some(1), Some(2), Some(5))
    );
}

#[test]
fn workers_decode_with_their_scope() {
    let list: WorkerList = serde_json::from_value(json!({"workers": [{
        "id": "w", "name": "pod-1", "tasks": ["echo"], "capacity": 2, "activeTasks": 1,
        "draining": false, "available": true, "lifecycle": "long-running",
        "scope": {"namespace": "shop", "pipeline": "orders"}, "protocolVersion": "1.1",
        "registeredAt": "2026-12-10T10:00:00Z", "lastSeenAt": "2026-12-10T10:00:01Z",
    }]}))
    .unwrap();
    let w = &list.workers[0];
    assert_eq!(w.lifecycle, Lifecycle::LongRunning);
    assert_eq!(
        w.scope,
        Some(Scope {
            namespace: "shop".into(),
            pipeline: "orders".into()
        })
    );
}
