use std::fmt;

use crate::BoxError;
use crate::transport::TransportError;

/// What went wrong in a [`Worker`](super::Worker) call.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorKind {
    /// The configuration is invalid; nothing was sent.
    Config,
    /// A credential could not be read.
    Credentials,
    /// The orchestrator answered 401: restart the process with a valid token.
    Unauthorized,
    /// The orchestrator answered 403: the credential is not permitted to do this.
    Forbidden,
    /// The orchestrator refused the request with another 4xx status.
    Rejected,
    /// The orchestrator's answer does not follow the protocol.
    Protocol,
    /// The orchestrator forgot the worker and the lifecycle does not allow registering again.
    SessionLost,
    /// A single-task worker was shut down before its task's result was reported.
    Shutdown,
}

/// The error type of [`Worker`](super::Worker).
///
/// Its text is `worker: <op>: <detail>`. It never contains a credential or task data.
#[derive(Debug)]
pub struct Error {
    kind: ErrorKind,
    text: String,
    source: Option<BoxError>,
}

impl Error {
    /// What kind of failure this is.
    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// `text` is everything after the `worker: ` prefix.
    pub(crate) fn new(kind: ErrorKind, text: impl Into<String>) -> Self {
        Self {
            kind,
            text: text.into(),
            source: None,
        }
    }

    pub(crate) fn with_source(mut self, source: impl Into<BoxError>) -> Self {
        self.source = Some(source.into());
        self
    }

    /// Maps an answer that ends the worker: 401, 403 and every other 4xx.
    pub(crate) fn from_transport(op: &str, err: &TransportError) -> Self {
        let kind = match err.status() {
            _ if matches!(err, TransportError::Credentials(_)) => ErrorKind::Credentials,
            Some(401) => ErrorKind::Unauthorized,
            Some(403) => ErrorKind::Forbidden,
            Some(s) if (400..500).contains(&s) => ErrorKind::Rejected,
            _ => ErrorKind::Protocol,
        };
        Self::new(kind, format!("{op}: {err}")).with_source(err.clone())
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "worker: {}", self.text)
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_ref()
            .map(|e| e.as_ref() as &(dyn std::error::Error + 'static))
    }
}
