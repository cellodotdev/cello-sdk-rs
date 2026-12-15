//! HTTP transport shared by the worker and the client: one `reqwest::Client`, the base URL
//! and the decoding of the protocol's error bodies.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue, RETRY_AFTER};
use reqwest::{Method, Url};
use serde::Deserialize;

use crate::credentials::{CredentialError, CredentialSource};

/// A failed request: the network failed, or the orchestrator answered with a non-2xx status.
#[derive(Debug, Clone)]
pub(crate) enum TransportError {
    /// No usable response: connect, timeout or body-read failure.
    Network(String),
    /// A non-2xx response.
    Status(StatusError),
    /// The credentials could not be read. Nothing was sent.
    Credentials(Arc<CredentialError>),
}

/// A non-2xx response with the protocol's error body decoded.
#[derive(Debug, Clone)]
pub(crate) struct StatusError {
    pub(crate) status: u16,
    /// The error `code` of the body, empty when the body is not the protocol's error body.
    pub(crate) code: String,
    pub(crate) message: String,
    /// The `Retry-After` header in whole seconds; an HTTP-date counts as absent.
    pub(crate) retry_after: Option<Duration>,
}

impl TransportError {
    /// The status of a non-2xx response.
    pub(crate) fn status(&self) -> Option<u16> {
        match self {
            Self::Network(_) | Self::Credentials(_) => None,
            Self::Status(s) => Some(s.status),
        }
    }

    pub(crate) fn code(&self) -> Option<&str> {
        match self {
            Self::Network(_) | Self::Credentials(_) => None,
            Self::Status(s) => Some(&s.code),
        }
    }

    /// A network failure or a 5xx answer: sending the same request again can succeed.
    pub(crate) fn is_transient(&self) -> bool {
        match self {
            Self::Network(_) => true,
            Self::Status(s) => s.status >= 500,
            Self::Credentials(_) => false,
        }
    }

    pub(crate) fn is_unavailable(&self) -> bool {
        self.status() == Some(503)
    }

    /// How long a 503 asks to wait: its `Retry-After`, else `default`.
    pub(crate) fn unavailable_wait(&self, default: Duration) -> Duration {
        match self {
            Self::Status(s) if s.status == 503 => s.retry_after.unwrap_or(default),
            _ => default,
        }
    }
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Network(msg) => write!(f, "request failed: {msg}"),
            Self::Credentials(e) => write!(f, "{e}"),
            Self::Status(s) => {
                write!(f, "status {}", s.status)?;
                if !s.code.is_empty() {
                    write!(f, " {}", s.code)?;
                }
                if !s.message.is_empty() {
                    write!(f, ": {}", s.message)?;
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for TransportError {}

#[derive(Deserialize)]
struct ErrorBody {
    #[serde(default)]
    code: String,
    #[serde(default)]
    error: String,
}

/// Validates a base URL: `http` or `https` with a host. The trailing slash is trimmed.
/// The error is the detail that follows `<area>: `.
pub(crate) fn normalize_base_url(raw: &str) -> Result<String, String> {
    let bad = || format!("base URL \"{raw}\" must be http or https with a host");
    let url = Url::parse(raw).map_err(|_| bad())?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err(bad());
    }
    Ok(raw.trim_end_matches('/').to_owned())
}

pub(crate) struct Transport {
    client: reqwest::Client,
    base: String,
    credentials: Option<Arc<dyn CredentialSource>>,
}

impl Transport {
    /// `base` must come from [`normalize_base_url`].
    pub(crate) fn new(
        client: reqwest::Client,
        base: String,
        credentials: Option<Arc<dyn CredentialSource>>,
    ) -> Self {
        Self {
            client,
            base,
            credentials,
        }
    }

    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn set_base(&mut self, base: String) {
        self.base = base;
    }

    pub(crate) fn url(&self, path: &str) -> String {
        format!("{}{}", self.base, path)
    }

    /// Sends one request and returns the body of a 2xx answer. A JSON `body` is sent with
    /// `Content-Type: application/json`.
    pub(crate) async fn call(
        &self,
        method: Method,
        path: &str,
        timeout: Duration,
        body: Option<Bytes>,
    ) -> Result<Bytes, TransportError> {
        let request = Request {
            method,
            path,
            query: &[],
            headers: &[],
            body,
        };
        self.send(request, timeout).await.map(|reply| reply.body)
    }

    /// Sends one request and returns the status and the body of a 2xx answer.
    pub(crate) async fn send(
        &self,
        request: Request<'_>,
        timeout: Duration,
    ) -> Result<Reply, TransportError> {
        let mut url = Url::parse(&self.url(request.path))
            .map_err(|e| TransportError::Network(format!("invalid URL: {e}")))?;
        if !request.query.is_empty() {
            let mut pairs = url.query_pairs_mut();
            for (key, value) in request.query {
                pairs.append_pair(key, value);
            }
        }
        let mut req = self.client.request(request.method, url).timeout(timeout);
        if let Some(source) = &self.credentials {
            req = req.header(AUTHORIZATION, authorization(source.as_ref()).await?);
        }
        for (name, value) in request.headers {
            req = req.header(*name, value);
        }
        if let Some(body) = request.body {
            req = req
                .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                .body(body);
        }
        let resp = req.send().await.map_err(network)?;
        let status = resp.status();
        let retry_after = retry_after(resp.headers());
        let bytes = resp.bytes().await.map_err(network)?;
        if status.is_success() {
            return Ok(Reply {
                status: status.as_u16(),
                body: bytes,
            });
        }
        let (code, message) = match serde_json::from_slice::<ErrorBody>(&bytes) {
            Ok(b) => (b.code, b.error),
            Err(_) => (String::new(), String::new()),
        };
        Err(TransportError::Status(StatusError {
            status: status.as_u16(),
            code,
            message,
            retry_after,
        }))
    }
}

/// A request to send: the method, the path, query parameters, extra headers and a JSON body.
pub(crate) struct Request<'a> {
    pub(crate) method: Method,
    pub(crate) path: &'a str,
    pub(crate) query: &'a [(&'a str, String)],
    pub(crate) headers: &'a [(&'a str, String)],
    pub(crate) body: Option<Bytes>,
}

/// The answer to a request that succeeded.
pub(crate) struct Reply {
    pub(crate) status: u16,
    pub(crate) body: Bytes,
}

/// The `Authorization` header for the next request. It is marked sensitive, so it is kept out
/// of the HTTP stack's debug output.
async fn authorization(source: &dyn CredentialSource) -> Result<HeaderValue, TransportError> {
    let credentials = |e: CredentialError| TransportError::Credentials(Arc::new(e));
    let token = source.token().await.map_err(credentials)?;
    // A Token has no control characters; it can still be non-ASCII.
    let mut value = HeaderValue::from_str(&format!("Bearer {}", token.expose()))
        .map_err(|_| credentials(CredentialError::NotHeaderSafe))?;
    value.set_sensitive(true);
    Ok(value)
}

/// Parses `Retry-After` as integer seconds; an HTTP-date counts as absent.
fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let secs = headers
        .get(RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()?;
    Some(Duration::from_secs(secs))
}

fn network(err: reqwest::Error) -> TransportError {
    let err = err.without_url();
    let mut msg = err.to_string();
    let mut source = std::error::Error::source(&err);
    while let Some(s) = source {
        msg.push_str(": ");
        msg.push_str(&s.to_string());
        source = s.source();
    }
    TransportError::Network(msg)
}
