//! A client for the orchestrator's `/v1` API: pipelines, runs, queues, tasks, workers and the
//! audit log.
//!
//! Build a [`Client`] with [`Client::builder`]; every operation of
//! `orchestrator-v1.openapi.yaml` (and `listWorkers` of the worker API) is one method, named after
//! the operation: the path parameters come first, then the query struct or the body. Types mirror
//! the OpenAPI schemas: unknown fields are ignored and enums keep values this SDK does not know.
//!
//! ```
//! use cello_sdk::client::{Client, ListRunsQuery, RunState, TriggerOptions};
//!
//! let client = Client::builder()
//!     .base_url("http://orchestrator.cello.svc:8080")
//!     .no_credentials()
//!     .build()
//!     .unwrap();
//!
//! // A run is started with an idempotency key, so that a retry does not start a second one.
//! let options = TriggerOptions {
//!     input: Some(serde_json::json!({"count": 6})),
//!     idempotency_key: Some("nightly-2026-12-10".to_owned()),
//!     ..TriggerOptions::default()
//! };
//! # let _ = (&client, options);
//! let query = ListRunsQuery {
//!     pipeline: Some("squares".to_owned()),
//!     state: Some(RunState::Running),
//!     limit: Some(20),
//!     ..ListRunsQuery::default()
//! };
//! assert_eq!(query.state.as_ref().map(RunState::as_str), Some("running"));
//! ```
//!
//! # Errors
//!
//! [`Error::kind`] says what happened: [`NotFound`](ErrorKind::NotFound),
//! [`Conflict`](ErrorKind::Conflict), [`Unauthorized`](ErrorKind::Unauthorized),
//! [`Forbidden`](ErrorKind::Forbidden), [`RateLimited`](ErrorKind::RateLimited) (with
//! [`Error::retry_after`]), [`Unavailable`](ErrorKind::Unavailable) (network failures and 5xx,
//! including `503 unavailable`) and [`Rejected`](ErrorKind::Rejected) (other 4xx). Calls are never
//! retried automatically, and a trigger least of all: use an idempotency key and retry yourself.

mod error;
mod ops;
mod types;

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

pub use error::{Error, ErrorKind};
pub use ops::{
    ListAuditRecordsQuery, ListPipelinesQuery, ListQueuesQuery, ListRunEventsQuery,
    ListRunTasksQuery, ListRunsQuery, ListWorkersQuery, OPERATIONS, Operation, TriggerOptions,
};
pub use types::*;

use crate::credentials::{CredentialSource, Credentials};
use crate::env::{EnvLookup, process_env};
use crate::transport::{Transport, normalize_base_url};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_WAIT_INTERVAL: Duration = Duration::from_secs(2);

/// Configures a [`Client`].
pub struct ClientBuilder {
    base_url: Option<String>,
    timeout: Duration,
    http_client: Option<reqwest::Client>,
    credentials: Credentials,
    env: EnvLookup,
}

impl ClientBuilder {
    /// The orchestrator's base URL, `http` or `https`. Default: `CELLO_ORCHESTRATOR_URL`.
    #[must_use]
    pub fn base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = Some(url.into());
        self
    }

    /// The timeout of every request. Default 10 seconds.
    #[must_use]
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// The HTTP client to use, for custom TLS roots or proxies. Default: a new client.
    #[must_use]
    pub fn http_client(mut self, client: reqwest::Client) -> Self {
        self.http_client = Some(client);
        self
    }

    /// The credentials every request carries as `Authorization: Bearer <token>`. They override
    /// the environment (`CELLO_TOKEN_FILE`, `CELLO_TOKEN`).
    #[must_use]
    pub fn credentials(mut self, source: impl CredentialSource) -> Self {
        self.credentials = Credentials::Source(Arc::new(source));
        self
    }

    /// Sends no `Authorization` header, whatever the environment says.
    #[must_use]
    pub fn no_credentials(mut self) -> Self {
        self.credentials = Credentials::Nothing;
        self
    }

    /// Replaces the environment the builder reads. For tests.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn env(mut self, map: std::collections::HashMap<&str, &str>) -> Self {
        self.env = crate::env::map_env(map);
        self
    }

    /// Validates the configuration and creates the client. Nothing is sent.
    pub fn build(self) -> Result<Client, Error> {
        let config = |text: String| Error::new(ErrorKind::Config, text);
        let base = match self.base_url {
            Some(url) => url,
            None => (self.env)("CELLO_ORCHESTRATOR_URL")
                .ok_or_else(|| config("CELLO_ORCHESTRATOR_URL is not set".to_owned()))?,
        };
        let base = normalize_base_url(&base).map_err(config)?;
        let credentials = self
            .credentials
            .resolve(&self.env)
            .map_err(|e| config(format!("credentials: {e}")).with_source(e))?;
        let http = match self.http_client {
            Some(c) => c,
            None => reqwest::Client::builder()
                .build()
                .map_err(|e| config(format!("http client: {e}")).with_source(e))?,
        };
        Ok(Client {
            transport: Transport::new(http, base, credentials),
            timeout: self.timeout,
        })
    }
}

impl fmt::Debug for ClientBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientBuilder")
            .field("base_url", &self.base_url)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

/// A client for the orchestrator's `/v1` API. See the [module docs](self).
pub struct Client {
    transport: Transport,
    timeout: Duration,
}

impl Client {
    /// Starts configuring a client.
    pub fn builder() -> ClientBuilder {
        ClientBuilder {
            base_url: None,
            timeout: DEFAULT_TIMEOUT,
            http_client: None,
            credentials: Credentials::FromEnv,
            env: process_env(),
        }
    }

    /// Waits until the run is `succeeded`, `failed` or `cancelled` and returns it, polling every
    /// 2 seconds. See [`wait_run_with_interval`](Self::wait_run_with_interval).
    pub async fn wait_run(&self, run_id: &str) -> Result<RunDetail, Error> {
        self.wait_run_with_interval(run_id, DEFAULT_WAIT_INTERVAL)
            .await
    }

    /// Waits until the run has ended, reading it every `interval`.
    ///
    /// An [`Unavailable`](ErrorKind::Unavailable) answer is retried at the next tick; any other
    /// error ends the wait. There is no deadline of its own: bound it with
    /// `tokio::time::timeout`, or drop the future to cancel it.
    pub async fn wait_run_with_interval(
        &self,
        run_id: &str,
        interval: Duration,
    ) -> Result<RunDetail, Error> {
        loop {
            match self.get_run(run_id).await {
                Ok(run) if run.state.is_terminal() => return Ok(run),
                Ok(_) => {}
                Err(err) if err.kind() == ErrorKind::Unavailable => {}
                Err(err) => return Err(err),
            }
            tokio::time::sleep(interval).await;
        }
    }
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests;
