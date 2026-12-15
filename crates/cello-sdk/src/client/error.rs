use std::fmt;
use std::time::Duration;

use crate::BoxError;
use crate::transport::TransportError;

/// What went wrong in a [`Client`](super::Client) call.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorKind {
    /// 404: the pipeline, run or task does not exist, or the caller may not see it.
    NotFound,
    /// 409: for example a run that is not failed cannot be retried.
    Conflict,
    /// 401: the token is missing, invalid or expired.
    Unauthorized,
    /// 403: the credential is valid but not permitted, for example a namespace outside the
    /// caller's.
    Forbidden,
    /// 429: see [`Error::retry_after`].
    RateLimited,
    /// The orchestrator could not be reached or answered 5xx, including `503 unavailable`.
    Unavailable,
    /// Another 4xx: the request is invalid, for example 400 or 413.
    Rejected,
    /// The credentials could not be read.
    Credentials,
    /// The client is misconfigured, or an argument is not valid; nothing was sent.
    Config,
    /// The orchestrator's answer does not follow the API.
    Protocol,
}

/// The error type of [`Client`](super::Client).
///
/// Its text is `client: <operation>: <detail>`. It never contains a credential.
#[derive(Debug)]
pub struct Error {
    kind: ErrorKind,
    text: String,
    status: Option<u16>,
    code: Option<String>,
    retry_after: Option<Duration>,
    source: Option<BoxError>,
}

impl Error {
    /// What kind of failure this is.
    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// The HTTP status of the answer, if there was one.
    pub fn status(&self) -> Option<u16> {
        self.status
    }

    /// The `code` of the error body, for example `run_not_found` or `rate_limited`.
    pub fn code(&self) -> Option<&str> {
        self.code.as_deref().filter(|c| !c.is_empty())
    }

    /// The `Retry-After` header of the answer in whole seconds, as a 429 or 503 carries it. An
    /// HTTP-date counts as absent.
    pub fn retry_after(&self) -> Option<Duration> {
        self.retry_after
    }

    /// `text` is everything after the `client: ` prefix.
    pub(crate) fn new(kind: ErrorKind, text: impl Into<String>) -> Self {
        Self {
            kind,
            text: text.into(),
            status: None,
            code: None,
            retry_after: None,
            source: None,
        }
    }

    pub(crate) fn with_source(mut self, source: impl Into<BoxError>) -> Self {
        self.source = Some(source.into());
        self
    }

    /// Maps a failed request: 404 not found, 409 conflict, 401, 403, 429 rate limited, a network
    /// failure or 5xx unavailable, any other 4xx rejected.
    pub(crate) fn from_transport(op: &str, err: &TransportError) -> Self {
        let kind = match err {
            TransportError::Credentials(_) => ErrorKind::Credentials,
            TransportError::Network(_) => ErrorKind::Unavailable,
            TransportError::Status(s) => match s.status {
                404 => ErrorKind::NotFound,
                409 => ErrorKind::Conflict,
                401 => ErrorKind::Unauthorized,
                403 => ErrorKind::Forbidden,
                429 => ErrorKind::RateLimited,
                500.. => ErrorKind::Unavailable,
                _ => ErrorKind::Rejected,
            },
        };
        let mut error = Self::new(kind, format!("{op}: {err}")).with_source(err.clone());
        if let TransportError::Status(s) = err {
            error.status = Some(s.status);
            error.code = Some(s.code.clone());
            error.retry_after = s.retry_after;
        }
        error
    }

    pub(crate) fn protocol(op: &str, detail: impl fmt::Display) -> Self {
        Self::new(ErrorKind::Protocol, format!("{op}: {detail}"))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "client: {}", self.text)
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_ref()
            .map(|e| e.as_ref() as &(dyn std::error::Error + 'static))
    }
}
