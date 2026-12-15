//! The values of `CONFORMANCE_FAULT`, ported from cello-sdk-ts's `conformance/worker/faults.ts`.
//! Each breaks one rule of the worker contract by putting a proxy on loopback between the worker
//! and the orchestrator.

use std::convert::Infallible;
use std::sync::Arc;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{HeaderName, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

/// Never lets a heartbeat reach the orchestrator.
const NO_HEARTBEAT: &str = "no-heartbeat";
/// Sends results whose status field is misnamed.
const BAD_RESULT: &str = "bad-result";

/// What the proxy does with a request.
#[derive(Clone, Copy)]
enum Fault {
    NoHeartbeat,
    BadResult,
}

/// Arms `fault` and returns the orchestrator URL the worker must use: a proxy on 127.0.0.1 in
/// front of `upstream` that breaks the protocol exchange. An unknown fault is an error.
pub(crate) async fn install(fault: &str, upstream: &str) -> Result<String, String> {
    let fault = match fault {
        NO_HEARTBEAT => Fault::NoHeartbeat,
        BAD_RESULT => Fault::BadResult,
        other => return Err(format!("unknown CONFORMANCE_FAULT \"{other}\"")),
    };
    let upstream = upstream.trim_end_matches('/').to_owned();
    if !(upstream.starts_with("http://") || upstream.starts_with("https://")) {
        return Err(format!(
            "CELLO_ORCHESTRATOR_URL \"{upstream}\" is not a URL"
        ));
    }
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|e| format!("cannot start the fault proxy: {e}"))?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;
    let upstream = Arc::new(upstream);
    let client = reqwest::Client::new();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let (upstream, client) = (upstream.clone(), client.clone());
            tokio::spawn(async move {
                let service = service_fn(move |req| {
                    let (upstream, client) = (upstream.clone(), client.clone());
                    async move { Ok::<_, Infallible>(handle(fault, &upstream, &client, req).await) }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    Ok(format!("http://{addr}"))
}

async fn handle(
    fault: Fault,
    upstream: &str,
    client: &reqwest::Client,
    req: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let (parts, body) = req.into_parts();
    let path_and_query = parts
        .uri
        .path_and_query()
        .map_or("/", |pq| pq.as_str())
        .to_owned();
    let is_post = parts.method == Method::POST;
    let body = match body.collect().await {
        Ok(b) => b.to_bytes(),
        Err(e) => return bad_gateway(&e),
    };
    let body = match fault {
        Fault::NoHeartbeat if is_post && path_and_query.ends_with("/heartbeat") => {
            // The orchestrator never hears from the worker, so it must release the worker's task
            // as a lost delivery.
            return json_response(r#"{"stopTaskIds":[]}"#);
        }
        Fault::BadResult if is_post && path_and_query.ends_with("/result") => rename_status(&body),
        _ => body,
    };
    forward(
        upstream,
        client,
        &parts.method,
        &path_and_query,
        &parts.headers,
        body,
    )
    .await
}

/// Renames `status` to `state` in a result body. The orchestrator answers 400, so a task never
/// gets its result: the `result` scenario must fail.
fn rename_status(body: &Bytes) -> Bytes {
    let Ok(serde_json::Value::Object(mut result)) = serde_json::from_slice(body) else {
        return body.clone();
    };
    if let Some(status) = result.remove("status") {
        result.insert("state".to_owned(), status);
    }
    Bytes::from(serde_json::Value::Object(result).to_string())
}

/// Headers that describe one connection, not the message.
fn is_hop_by_hop(name: &str) -> bool {
    matches!(
        name,
        "host" | "content-length" | "connection" | "keep-alive" | "transfer-encoding"
    )
}

async fn forward(
    upstream: &str,
    client: &reqwest::Client,
    method: &Method,
    path_and_query: &str,
    headers: &hyper::HeaderMap,
    body: Bytes,
) -> Response<Full<Bytes>> {
    let Ok(method) = reqwest::Method::from_bytes(method.as_str().as_bytes()) else {
        return bad_gateway(&"unsupported method");
    };
    let mut request = client.request(method, format!("{upstream}{path_and_query}"));
    for (name, value) in headers {
        if !is_hop_by_hop(name.as_str()) {
            request = request.header(name.as_str(), value.as_bytes());
        }
    }
    if !body.is_empty() {
        request = request.body(body);
    }
    let answer = match request.send().await {
        Ok(a) => a,
        Err(e) => return bad_gateway(&e),
    };
    let status = StatusCode::from_u16(answer.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut response = Response::new(Full::new(Bytes::new()));
    *response.status_mut() = status;
    for (name, value) in answer.headers() {
        if is_hop_by_hop(name.as_str()) {
            continue;
        }
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_str().as_bytes()),
            HeaderValue::from_bytes(value.as_bytes()),
        ) {
            response.headers_mut().append(name, value);
        }
    }
    match answer.bytes().await {
        Ok(bytes) => *response.body_mut() = Full::new(bytes),
        Err(e) => return bad_gateway(&e),
    }
    response
}

fn json_response(body: &'static str) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::from_static(body.as_bytes())));
    response
        .headers_mut()
        .insert("content-type", HeaderValue::from_static("application/json"));
    response
}

fn bad_gateway(error: &dyn std::fmt::Display) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::from(error.to_string())));
    *response.status_mut() = StatusCode::BAD_GATEWAY;
    response
}
