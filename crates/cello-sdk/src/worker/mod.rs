//! The worker runtime: registers with the cello orchestrator, heartbeats, polls for tasks and
//! runs a handler for each one.
//!
//! Build a [`Worker`] with [`Worker::builder`], register handlers with
//! [`Worker::handle_raw`], and drive it with [`Worker::run`].
//!
//! # Example
//!
//! A worker with one typed handler. `main` of a real worker passes [`shutdown_signal()`] to
//! [`Worker::run`], which then runs until SIGTERM or SIGINT; this one is shut down at once, so
//! it registers nothing and returns:
//!
//! ```
//! use std::convert::Infallible;
//!
//! use cello_sdk::worker::{Stopped, TaskContext, Worker};
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Deserialize)]
//! struct Greet {
//!     name: String,
//! }
//!
//! #[derive(Serialize)]
//! struct Greeting {
//!     message: String,
//! }
//!
//! async fn greet(_: TaskContext, input: Greet) -> Result<Greeting, Infallible> {
//!     Ok(Greeting { message: format!("hello {}", input.name) })
//! }
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let mut worker = Worker::builder()
//!     .base_url("http://orchestrator.example:8080")
//!     .no_credentials()
//!     .build()
//!     .unwrap();
//! worker.handle("greet", greet).unwrap();
//!
//! let stopped = worker.run(std::future::ready(())).await.unwrap();
//! assert_eq!(stopped, Stopped::Shutdown);
//! # }
//! ```
//!
//! # Delivery
//!
//! Delivery is at-least-once: the orchestrator can hand a task to a handler more than once,
//! for example after a worker was lost. Handlers must be idempotent.
//!
//! # Runtime
//!
//! The worker needs a tokio runtime. Handlers run on their own tokio tasks, so a panic in a
//! handler is reported as a failed result and the worker keeps polling. Handlers must be
//! cancel-safe at their await points: the orchestrator can end a task at any time.
//!
//! # Errors
//!
//! Handler errors are sent to the orchestrator as the task's error message, cut to 4096 bytes.
//! The message is stored with the run and shown to everyone who can read it: never put task
//! input or output into an error.

mod context;
mod error;
mod handler;
mod names;
mod observe;
mod outcome;
mod result;
mod session;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::fmt;
use std::marker::PhantomData;
use std::pin::pin;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::warn;

pub use context::{CancelReason, TaskContext};
pub use error::{Error, ErrorKind};
pub use handler::PanicError;
use handler::{ErasedHandler, RawHandler, TypedHandler};
use names::{is_dns_label, is_dns_subdomain};
use observe::{FailureHook, NoMetrics, Observe};
pub use observe::{Interceptor, Metrics, Next, TaskStatus};
pub use outcome::{NonRetryable, Retry};

use crate::credentials::{CredentialSource, Credentials};
use crate::env::{EnvLookup, process_env};
use crate::transport::{Transport, normalize_base_url};
use crate::{BoxError, BoxFuture};

/// The orchestrator accepts at most this many task names per registration.
const MAX_TASK_NAMES: usize = 64;
const MAX_CAPACITY: u32 = 1024;
const CAPACITY_ENV: &str = "CELLO_WORKER_CAPACITY";
const SCOPE_NAMESPACE_ENV: &str = "CELLO_WORKER_NAMESPACE";
const SCOPE_PIPELINE_ENV: &str = "CELLO_WORKER_PIPELINE";
const DRAIN_TIMEOUT_ENV: &str = "CELLO_WORKER_DRAIN_TIMEOUT_SECONDS";
const MAX_DRAIN_TIMEOUT_SECONDS: u64 = 86_400;
const DEFAULT_DRAIN_TIMEOUT: Duration = Duration::from_secs(20);
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_POLL_TIMEOUT_MARGIN: Duration = Duration::from_secs(10);
const DEFAULT_RESULT_ATTEMPTS: u32 = 5;
const DEFAULT_RESULT_DELAY: Duration = Duration::from_secs(1);
const DEFAULT_REGISTER_DELAY: Duration = Duration::from_secs(1);
const MAX_REGISTER_DELAY: Duration = Duration::from_secs(10);

/// A cleanup hook registered with [`WorkerBuilder::on_shutdown`].
type ShutdownHook = Box<dyn FnOnce() -> BoxFuture<'static, Result<(), BoxError>> + Send>;

/// How a worker stopped.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stopped {
    /// The shutdown future given to [`Worker::run`] completed.
    Shutdown,
    /// A [`Lifecycle::SingleTask`] worker ran its task and the orchestrator accepted the result.
    TaskReported(ResultStatus),
}

/// What a worker does after it registered, set with [`WorkerBuilder::lifecycle`].
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Lifecycle {
    /// Polls for tasks until it is shut down, and registers again after a lost session. The
    /// default.
    #[default]
    LongRunning,
    /// Handles one task and ends once the orchestrator accepted its result, without
    /// deregistering; the capacity is 1. This is what a stage in Job mode
    /// (`Worker::job()` of the pipeline builders) runs: see [`main`].
    SingleTask,
}

impl Lifecycle {
    /// The value of `lifecycle` in the register request.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::LongRunning => "long-running",
            Self::SingleTask => "single-task",
        }
    }
}

/// The result a [`Lifecycle::SingleTask`] worker reported, in [`Stopped::TaskReported`].
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultStatus {
    /// The handler succeeded.
    Succeeded,
    /// The handler failed. `retryable` is false for a [`NonRetryable`] error: the orchestrator
    /// does not deliver the task again.
    Failed {
        /// Whether the stage's retry policy may deliver the task again.
        retryable: bool,
    },
    /// The handler asked for another delivery with [`Retry`].
    Retry,
}

/// Attempts and first delay of a retry with doubling delay.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RetryPolicy {
    pub(crate) attempts: u32,
    pub(crate) initial: Duration,
}

/// First and longest delay of a backoff that doubles.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Backoff {
    pub(crate) initial: Duration,
    pub(crate) max: Duration,
}

/// The resolved configuration of a worker.
pub(crate) struct Config {
    pub(crate) name: String,
    pub(crate) request_timeout: Duration,
    pub(crate) poll_timeout_margin: Duration,
    pub(crate) result_retry: RetryPolicy,
    pub(crate) register_backoff: Backoff,
    pub(crate) capacity: u32,
    pub(crate) lifecycle: Lifecycle,
    pub(crate) scope: Option<Scope>,
    pub(crate) drain_timeout: Duration,
}

/// The pipeline stage whose task queue a worker serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Scope {
    pub(crate) namespace: String,
    pub(crate) pipeline: String,
}

/// What every session of a running worker shares.
pub(crate) struct Shared {
    pub(crate) cfg: Config,
    pub(crate) transport: Transport,
    pub(crate) handlers: BTreeMap<String, Arc<dyn ErasedHandler>>,
    pub(crate) observe: Observe,
}

/// One registration: the task names it offers and its capacity.
pub(crate) struct Pool {
    pub(crate) tasks: Vec<String>,
    pub(crate) capacity: u32,
    pub(crate) scope: Option<Scope>,
}

/// Configures a [`Worker`]. Every method takes and returns the builder; [`build`](Self::build)
/// validates everything that needs no network.
pub struct WorkerBuilder {
    base_url: Option<String>,
    name: Option<String>,
    http_client: Option<reqwest::Client>,
    request_timeout: Duration,
    poll_timeout_margin: Duration,
    result_retry: RetryPolicy,
    register_backoff: Backoff,
    capacity: Option<u32>,
    lifecycle: Lifecycle,
    scope: Option<(String, String)>,
    drain_timeout: Option<Duration>,
    hooks: Vec<ShutdownHook>,
    credentials: Credentials,
    metrics: Option<Arc<dyn Metrics>>,
    interceptors: Vec<Arc<dyn Interceptor>>,
    on_failure: Option<FailureHook>,
    env: EnvLookup,
}

impl WorkerBuilder {
    /// The orchestrator's base URL, `http` or `https`. Default: `CELLO_ORCHESTRATOR_URL`.
    #[must_use]
    pub fn base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = Some(url.into());
        self
    }

    /// The worker's name as the orchestrator lists it. Default: the host name, or `worker`
    /// when it cannot be read.
    #[must_use]
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// The HTTP client to use, for custom TLS roots or proxies. Default: a new client.
    #[must_use]
    pub fn http_client(mut self, client: reqwest::Client) -> Self {
        self.http_client = Some(client);
        self
    }

    /// The timeout of every request except poll. Default 10 seconds.
    #[must_use]
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// How long past the orchestrator's poll hold a poll request may take. Default 10 seconds.
    #[must_use]
    pub fn poll_timeout_margin(mut self, margin: Duration) -> Self {
        self.poll_timeout_margin = margin;
        self
    }

    /// How often a result, an input read or an output upload is tried (default 5), and the
    /// first delay between tries, which doubles (default 1 second).
    #[must_use]
    pub fn result_retry(mut self, attempts: u32, initial: Duration) -> Self {
        self.result_retry = RetryPolicy { attempts, initial };
        self
    }

    /// The delay between registration attempts: starts at `initial`, doubles up to `max`.
    /// Defaults 1 and 10 seconds.
    #[must_use]
    pub fn register_backoff(mut self, initial: Duration, max: Duration) -> Self {
        self.register_backoff = Backoff { initial, max };
        self
    }

    /// The number of tasks the shared pool runs at once, 1 to 1024. Default 1.
    /// `CELLO_WORKER_CAPACITY` overrides it.
    #[must_use]
    pub fn capacity(mut self, capacity: u32) -> Self {
        self.capacity = Some(capacity);
        self
    }

    /// What the worker does after it registered. Default [`Lifecycle::LongRunning`].
    /// [`Lifecycle::SingleTask`] needs capacity 1, whether set with
    /// [`capacity`](Self::capacity) or `CELLO_WORKER_CAPACITY`, and refuses
    /// [`Registration::limit`]; [`build`](Self::build) fails otherwise.
    #[must_use]
    pub fn lifecycle(mut self, lifecycle: Lifecycle) -> Self {
        self.lifecycle = lifecycle;
        self
    }

    /// Restricts the worker to the task queue of one pipeline: `namespace` must be a DNS-1123
    /// label and `pipeline` a DNS-1123 subdomain. A worker without a scope is refused by an
    /// orchestrator that authorizes by namespace, unless its ServiceAccount is cluster-wide.
    /// `CELLO_WORKER_NAMESPACE` and `CELLO_WORKER_PIPELINE` together override it.
    #[must_use]
    pub fn scope(mut self, namespace: impl Into<String>, pipeline: impl Into<String>) -> Self {
        self.scope = Some((namespace.into(), pipeline.into()));
        self
    }

    /// How long [`Worker::run`] waits for running handlers after the shutdown future completes,
    /// before it cancels them with [`CancelReason::Shutdown`]. Default 20 seconds.
    /// `CELLO_WORKER_DRAIN_TIMEOUT_SECONDS` (1 to 86400) overrides it: managed pods get it set
    /// so that the worker drains before the pod's grace period ends.
    #[must_use]
    pub fn drain_timeout(mut self, timeout: Duration) -> Self {
        self.drain_timeout = Some(timeout);
        self
    }

    /// Registers a cleanup hook that [`Worker::run`] calls once, after the worker deregistered
    /// and just before it returns. Hooks run in registration order; one that fails is logged
    /// and the next one still runs.
    #[must_use]
    pub fn on_shutdown<F, Fut>(mut self, hook: F) -> Self
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        self.hooks.push(Box::new(move || Box::pin(hook())));
        self
    }

    /// The credentials every request carries as `Authorization: Bearer <token>`. They override
    /// the environment (`CELLO_TOKEN_FILE`, `CELLO_TOKEN`).
    ///
    /// A credential error on any request, and a 401 or 403 answer, end [`Worker::run`]
    /// ([`ErrorKind::Credentials`], [`ErrorKind::Unauthorized`], [`ErrorKind::Forbidden`]).
    /// They are not retried: restart the process, which registers a new session.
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

    /// Receives the start and end of every task. Default: nothing. See [`Metrics`].
    #[must_use]
    pub fn metrics(mut self, metrics: impl Metrics) -> Self {
        self.metrics = Some(Arc::new(metrics));
        self
    }

    /// Wraps every handler call in `interceptor`. The first interceptor registered is the
    /// outermost. See [`Interceptor`].
    #[must_use]
    pub fn interceptor(mut self, interceptor: impl Interceptor) -> Self {
        self.interceptors.push(Arc::new(interceptor));
        self
    }

    /// Calls `hook` once for every result the worker is about to send as `failed`, for error
    /// reporters such as Sentry: handler errors, panics (a [`PanicError`]), a missing handler,
    /// input that does not decode, an output that does not encode and an output the
    /// orchestrator cannot take. It is not called for `retry` results. A panic in the hook is
    /// caught and logged.
    ///
    /// The error is the one the handler returned, so it may contain task data: do not forward
    /// it to systems that must not see it.
    #[must_use]
    pub fn on_failure<F>(mut self, hook: F) -> Self
    where
        F: Fn(&TaskContext, &(dyn std::error::Error + 'static)) + Send + Sync + 'static,
    {
        self.on_failure = Some(Box::new(hook));
        self
    }

    /// Replaces the environment the builder reads. For tests.
    #[cfg(any(test, feature = "testkit"))]
    #[must_use]
    pub(crate) fn env(mut self, map: std::collections::HashMap<&str, &str>) -> Self {
        self.env = crate::env::map_env(map);
        self
    }

    /// Validates the configuration and creates the worker. Nothing is sent.
    pub fn build(self) -> Result<Worker, Error> {
        let base = match self.base_url {
            Some(url) => url,
            None => (self.env)("CELLO_ORCHESTRATOR_URL").ok_or_else(|| {
                Error::new(ErrorKind::Config, "CELLO_ORCHESTRATOR_URL is not set")
            })?,
        };
        let base = normalize_base_url(&base).map_err(|m| Error::new(ErrorKind::Config, m))?;
        if self.result_retry.attempts == 0 {
            return Err(Error::new(
                ErrorKind::Config,
                "result retry attempts must be at least 1",
            ));
        }
        let client = match self.http_client {
            Some(c) => c,
            None => reqwest::Client::builder().build().map_err(|e| {
                Error::new(ErrorKind::Config, format!("http client: {e}")).with_source(e)
            })?,
        };
        let credentials = self.credentials.resolve(&self.env).map_err(|e| {
            Error::new(ErrorKind::Credentials, format!("credentials: {e}")).with_source(e)
        })?;
        let capacity = resolve_capacity(self.capacity, &self.env)?;
        if self.lifecycle == Lifecycle::SingleTask && capacity != 1 {
            return Err(Error::new(
                ErrorKind::Config,
                format!("single-task lifecycle requires capacity 1, got {capacity}"),
            ));
        }
        let scope = resolve_scope(self.scope, &self.env)?;
        let drain_timeout = resolve_drain_timeout(self.drain_timeout, &self.env)?;
        let name = self.name.unwrap_or_else(|| default_name(&self.env));
        Ok(Worker {
            cfg: Config {
                name,
                request_timeout: self.request_timeout,
                poll_timeout_margin: self.poll_timeout_margin,
                result_retry: self.result_retry,
                register_backoff: self.register_backoff,
                capacity,
                lifecycle: self.lifecycle,
                scope,
                drain_timeout,
            },
            transport: Transport::new(client, base, credentials),
            handlers: BTreeMap::new(),
            limits: BTreeMap::new(),
            hooks: self.hooks,
            observe: Observe {
                metrics: self.metrics.unwrap_or_else(|| Arc::new(NoMetrics)),
                interceptors: self.interceptors.into(),
                on_failure: self.on_failure,
            },
        })
    }
}

/// Completes on the first SIGTERM or SIGINT (Ctrl-C), the signals that stop a pod and an
/// interactive process. Pass it to [`Worker::run`]. On platforms without Unix signals it
/// completes on Ctrl-C.
///
/// If a signal handler cannot be installed the failure is logged and that signal is ignored.
pub async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::SignalKind;
        tokio::select! {
            () = signal_or_never(SignalKind::terminate(), "SIGTERM") => {}
            () = signal_or_never(SignalKind::interrupt(), "SIGINT") => {}
        }
    }
    #[cfg(not(unix))]
    {
        if let Err(error) = tokio::signal::ctrl_c().await {
            warn!(%error, "cannot listen for Ctrl-C");
            std::future::pending::<()>().await;
        }
    }
}

/// The exit status of [`main`] for the end of [`Worker::run`].
fn exit_status(result: &Result<Stopped, Error>) -> u8 {
    match result {
        Ok(Stopped::Shutdown | Stopped::TaskReported(ResultStatus::Succeeded)) => 0,
        Ok(Stopped::TaskReported(ResultStatus::Failed { retryable: false })) => 3,
        Ok(Stopped::TaskReported(_)) => 1,
        Err(_) => 2,
    }
}

/// [`main`] with the shutdown future of the caller.
async fn run_main(worker: Worker, shutdown: impl Future<Output = ()> + Send) -> u8 {
    let result = worker.run(shutdown).await;
    if let Err(error) = &result {
        eprintln!("{error}");
    }
    exit_status(&result)
}

/// The whole `main` of a worker that handles one task, the entry point of a stage in Job mode:
/// runs `worker` until SIGTERM or SIGINT ([`shutdown_signal`]) and returns the process exit
/// status, which is all that a Kubernetes Job sees.
///
/// | Exit status | Meaning |
/// | --- | --- |
/// | 0 | the task succeeded, or a long-running worker was shut down |
/// | 1 | the task failed with a retryable error, or asked for a retry |
/// | 3 | the task failed with a [`NonRetryable`] error |
/// | 2 | anything else: [`Worker::run`] returned an error (printed to stderr), such as a lost session, a refused result or a shutdown before the task was reported |
///
/// Build the worker with [`Lifecycle::SingleTask`], register the handlers, and return this
/// function's value from `#[tokio::main] async fn main() -> ExitCode`; a build error is
/// the caller's to print and map to 2.
///
/// ```no_run
/// use std::convert::Infallible;
/// use std::process::ExitCode;
///
/// use cello_sdk::worker::{Lifecycle, TaskContext, Worker};
///
/// async fn shout(_: TaskContext, text: String) -> Result<String, Infallible> {
///     Ok(text.to_uppercase())
/// }
///
/// #[tokio::main]
/// async fn main() -> ExitCode {
///     let built = Worker::builder().lifecycle(Lifecycle::SingleTask).build();
///     let mut worker = match built {
///         Ok(worker) => worker,
///         Err(error) => {
///             eprintln!("{error}");
///             return ExitCode::from(2);
///         }
///     };
///     if let Err(error) = worker.handle("shout", shout) {
///         eprintln!("{error}");
///         return ExitCode::from(2);
///     }
///     cello_sdk::worker::main(worker).await
/// }
/// ```
pub async fn main(worker: Worker) -> ExitCode {
    ExitCode::from(run_main(worker, shutdown_signal()).await)
}

#[cfg(unix)]
async fn signal_or_never(kind: tokio::signal::unix::SignalKind, name: &str) {
    match tokio::signal::unix::signal(kind) {
        Ok(mut signal) => {
            signal.recv().await;
        }
        Err(error) => {
            warn!(%error, signal = name, "cannot listen for signal");
            std::future::pending::<()>().await;
        }
    }
}

impl fmt::Debug for WorkerBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerBuilder")
            .field("base_url", &self.base_url)
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// The capacity of the shared pool: `CELLO_WORKER_CAPACITY` over the builder's value over 1.
fn resolve_capacity(code: Option<u32>, env: &EnvLookup) -> Result<u32, Error> {
    let config = |text: String| Error::new(ErrorKind::Config, text);
    if let Some(v) = env(CAPACITY_ENV) {
        return match v.trim().parse::<u32>() {
            Ok(n) if (1..=MAX_CAPACITY).contains(&n) => Ok(n),
            _ => Err(config(format!(
                "{CAPACITY_ENV}=\"{v}\" is not an integer from 1 to {MAX_CAPACITY}"
            ))),
        };
    }
    match code {
        None => Ok(1),
        Some(n) if (1..=MAX_CAPACITY).contains(&n) => Ok(n),
        Some(n) => Err(config(format!(
            "capacity {n} is not an integer from 1 to {MAX_CAPACITY}"
        ))),
    }
}

/// The drain timeout: `CELLO_WORKER_DRAIN_TIMEOUT_SECONDS` over the builder's value over 20 s.
fn resolve_drain_timeout(code: Option<Duration>, env: &EnvLookup) -> Result<Duration, Error> {
    if let Some(v) = env(DRAIN_TIMEOUT_ENV) {
        return match v.trim().parse::<u64>() {
            Ok(n) if (1..=MAX_DRAIN_TIMEOUT_SECONDS).contains(&n) => Ok(Duration::from_secs(n)),
            _ => Err(Error::new(
                ErrorKind::Config,
                format!(
                    "{DRAIN_TIMEOUT_ENV}=\"{v}\" is not an integer from 1 to {MAX_DRAIN_TIMEOUT_SECONDS}"
                ),
            )),
        };
    }
    match code {
        None => Ok(DEFAULT_DRAIN_TIMEOUT),
        Some(d) if d.is_zero() => Err(Error::new(
            ErrorKind::Config,
            "drain timeout must be greater than zero",
        )),
        Some(d) => Ok(d),
    }
}

/// The scope: both environment variables over the builder's value; neither means the builder's.
fn resolve_scope(code: Option<(String, String)>, env: &EnvLookup) -> Result<Option<Scope>, Error> {
    let config = |text: String| Error::new(ErrorKind::Config, text);
    let (namespace, pipeline) = match (env(SCOPE_NAMESPACE_ENV), env(SCOPE_PIPELINE_ENV)) {
        (Some(n), Some(p)) => (n, p),
        (None, None) => match code {
            Some(pair) => pair,
            None => return Ok(None),
        },
        _ => {
            return Err(config(format!(
                "{SCOPE_NAMESPACE_ENV} and {SCOPE_PIPELINE_ENV} must be set together"
            )));
        }
    };
    if !is_dns_label(&namespace) {
        return Err(config(format!(
            "scope namespace \"{namespace}\" is not a DNS-1123 label"
        )));
    }
    if !is_dns_subdomain(&pipeline) {
        return Err(config(format!(
            "scope pipeline \"{pipeline}\" is not a DNS-1123 subdomain"
        )));
    }
    Ok(Some(Scope {
        namespace,
        pipeline,
    }))
}

/// The host name: `HOSTNAME`, then the kernel's, then `/etc/hostname`; `worker` if none is set.
fn default_name(env: &EnvLookup) -> String {
    let read = |path: &str| {
        std::fs::read_to_string(path)
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
    };
    env("HOSTNAME")
        .or_else(|| read("/proc/sys/kernel/hostname"))
        .or_else(|| read("/etc/hostname"))
        .unwrap_or_else(|| "worker".to_owned())
}

/// A cello worker: task handlers plus the connection to the orchestrator.
///
/// Create one with [`Worker::builder`], register handlers, then [`run`](Self::run) it.
pub struct Worker {
    cfg: Config,
    transport: Transport,
    handlers: BTreeMap<String, Arc<dyn ErasedHandler>>,
    /// Tasks with a limit of their own: each gets a registration (a pool).
    limits: BTreeMap<String, u32>,
    hooks: Vec<ShutdownHook>,
    observe: Observe,
}

/// A handler that was just registered. [`limit`](Self::limit) caps how many tasks of its name
/// run at once.
pub struct Registration<'a> {
    worker: &'a mut Worker,
    name: String,
}

impl Registration<'_> {
    /// Runs at most `n` tasks of this name at once, 1 to 1024.
    ///
    /// The protocol has no per-task limit, so a limited task gets a registration of its own
    /// with `capacity = n`; tasks without a limit share the registration whose capacity is
    /// [`WorkerBuilder::capacity`]. The worker then appears as several workers in the
    /// orchestrator's list. See the README, "Capacity, limits and scope".
    pub fn limit(self, n: u32) -> Result<(), Error> {
        if self.worker.cfg.lifecycle == Lifecycle::SingleTask {
            return Err(Error::new(
                ErrorKind::Config,
                "limit: per-task limits are not available with the single-task lifecycle",
            ));
        }
        if !(1..=MAX_CAPACITY).contains(&n) {
            return Err(Error::new(
                ErrorKind::Config,
                format!(
                    "limit: task {}: {n} is not an integer from 1 to {MAX_CAPACITY}",
                    self.name
                ),
            ));
        }
        self.worker.limits.insert(self.name, n);
        Ok(())
    }
}

impl Worker {
    /// Starts configuring a worker.
    pub fn builder() -> WorkerBuilder {
        WorkerBuilder {
            base_url: None,
            name: None,
            http_client: None,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            poll_timeout_margin: DEFAULT_POLL_TIMEOUT_MARGIN,
            result_retry: RetryPolicy {
                attempts: DEFAULT_RESULT_ATTEMPTS,
                initial: DEFAULT_RESULT_DELAY,
            },
            register_backoff: Backoff {
                initial: DEFAULT_REGISTER_DELAY,
                max: MAX_REGISTER_DELAY,
            },
            capacity: None,
            lifecycle: Lifecycle::LongRunning,
            scope: None,
            drain_timeout: None,
            hooks: Vec::new(),
            credentials: Credentials::FromEnv,
            metrics: None,
            interceptors: Vec::new(),
            on_failure: None,
            env: process_env(),
        }
    }

    /// Registers a handler that gets the task's input decoded as `In` and returns an `Out` that
    /// is encoded as the task's output.
    ///
    /// Input that does not decode as `In` fails the task for good, without calling the handler:
    /// the message names the type and the position of the problem, never the input's values.
    /// An output that does not encode fails the task with the encoding error.
    ///
    /// Delivery is at-least-once, so the handler must be idempotent, and it must be cancel-safe
    /// at its await points. Errors it returns are stored with the run: see the module docs.
    ///
    /// The name must match `^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`, have at most 63 characters and
    /// not be registered already; a worker takes at most 64 names. Nothing is sent before
    /// [`run`](Self::run).
    pub fn handle<F, Fut, In, Out, E>(
        &mut self,
        name: &str,
        f: F,
    ) -> Result<Registration<'_>, Error>
    where
        F: Fn(TaskContext, In) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Out, E>> + Send + 'static,
        In: DeserializeOwned + Send + 'static,
        Out: Serialize + Send + 'static,
        E: Into<BoxError> + 'static,
    {
        self.register(name, Arc::new(TypedHandler(f, PhantomData)))
    }

    /// Registers a handler that gets the task's input as raw JSON bytes and returns the output
    /// as JSON bytes. The name rules of [`handle`](Self::handle) apply.
    ///
    /// An output that is not valid JSON fails the task with `output is not valid JSON`.
    /// Delivery is at-least-once, so the handler must be idempotent, and it must be cancel-safe
    /// at its await points.
    pub fn handle_raw<F, Fut, E>(&mut self, name: &str, f: F) -> Result<Registration<'_>, Error>
    where
        F: Fn(TaskContext, Bytes) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Bytes, E>> + Send + 'static,
        E: Into<BoxError> + 'static,
    {
        self.register(name, Arc::new(RawHandler(f)))
    }

    fn register(
        &mut self,
        name: &str,
        handler: Arc<dyn ErasedHandler>,
    ) -> Result<Registration<'_>, Error> {
        let config = |text: String| Error::new(ErrorKind::Config, text);
        if !is_dns_label(name) {
            return Err(config(format!(
                "handle: task name \"{name}\" must match ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ and have at most 63 characters"
            )));
        }
        if self.handlers.contains_key(name) {
            return Err(config(format!("handle: task {name} is registered twice")));
        }
        if self.handlers.len() >= MAX_TASK_NAMES {
            return Err(config(format!(
                "handle: at most {MAX_TASK_NAMES} task names can be registered"
            )));
        }
        self.handlers.insert(name.to_owned(), handler);
        Ok(Registration {
            worker: self,
            name: name.to_owned(),
        })
    }

    /// Runs the worker until `shutdown` completes or the orchestrator refuses it for good.
    ///
    /// It registers (retrying while the orchestrator is unreachable), heartbeats, polls while
    /// capacity is free and runs a handler per task. After a lost session it registers again.
    ///
    /// When `shutdown` completes (see [`shutdown_signal`]), the worker, for every registration:
    ///
    /// 1. stops polling and abandons a held poll;
    /// 2. tells the orchestrator to drain it (`POST .../drain`, best effort), and keeps
    ///    heartbeating;
    /// 3. waits for the running handlers to finish and report, up to the drain timeout
    ///    ([`WorkerBuilder::drain_timeout`]);
    /// 4. cancels the handlers still running with [`CancelReason::Shutdown`] and aborts those
    ///    that ignore it after two seconds;
    /// 5. deregisters (`DELETE`), which gives unfinished tasks back without counting the attempt.
    ///
    /// Then it runs the [`on_shutdown`](WorkerBuilder::on_shutdown) hooks and returns
    /// [`Stopped::Shutdown`]. The caller owns the process exit.
    ///
    /// A [`Lifecycle::SingleTask`] worker registers once, polls until it has a task, and returns
    /// [`Stopped::TaskReported`] when the orchestrator accepted the task's result; the
    /// orchestrator removes the worker then, so it neither polls nor deregisters. It never
    /// registers again: a lost session ends the call with [`ErrorKind::SessionLost`], a result
    /// the orchestrator refuses with [`ErrorKind::Rejected`], and a shutdown before the result
    /// was reported with [`ErrorKind::Shutdown`], so that a Kubernetes Job does not count the
    /// unfinished task as done.
    ///
    /// A 401 answer ends the call with [`ErrorKind::Unauthorized`] and a 403 with
    /// [`ErrorKind::Forbidden`]; restart the process with a valid credential.
    pub async fn run(self, shutdown: impl Future<Output = ()> + Send) -> Result<Stopped, Error> {
        if self.handlers.is_empty() {
            return Err(Error::new(
                ErrorKind::Config,
                "run: no task handlers are registered",
            ));
        }
        let pools = self.pools();
        let hooks = self.hooks;
        let shared = Arc::new(Shared {
            cfg: self.cfg,
            transport: self.transport,
            handlers: self.handlers,
            observe: self.observe,
        });

        let stop = CancellationToken::new();
        let mut running = JoinSet::new();
        for pool in pools {
            running.spawn(session::run_pool(shared.clone(), pool, stop.clone()));
        }

        let mut shutdown = pin!(shutdown);
        let mut signalled = false;
        let mut failure = None;
        let mut reported = None;
        loop {
            tokio::select! {
                () = &mut shutdown, if !signalled => {
                    signalled = true;
                    stop.cancel();
                }
                joined = running.join_next() => match joined {
                    None => break,
                    Some(Ok(Ok(session::PoolEnd::Shutdown))) => {}
                    Some(Ok(Ok(session::PoolEnd::Reported(status)))) => reported = Some(status),
                    Some(Ok(Err(err))) => {
                        // The first fatal error ends every pool.
                        failure.get_or_insert(err);
                        stop.cancel();
                    }
                    Some(Err(_)) => {
                        failure.get_or_insert(Error::new(ErrorKind::Protocol, "run: session task failed"));
                        stop.cancel();
                    }
                },
            }
        }
        for hook in hooks {
            if let Err(error) = hook().await {
                warn!(%error, "shutdown hook failed");
            }
        }
        match failure {
            Some(err) => Err(err),
            None => Ok(reported.map_or(Stopped::Shutdown, Stopped::TaskReported)),
        }
    }
}

impl Worker {
    /// Points the worker at another orchestrator. For the test kit.
    #[cfg(any(test, feature = "testkit"))]
    pub(crate) fn rebind(&mut self, base_url: String) {
        self.transport.set_base(base_url);
    }

    /// The registrations: one for every limited task, and a shared one for the other tasks.
    fn pools(&self) -> Vec<Pool> {
        let scope = self.cfg.scope.clone();
        let shared: Vec<String> = self
            .handlers
            .keys()
            .filter(|name| !self.limits.contains_key(*name))
            .cloned()
            .collect();
        let mut pools = Vec::new();
        if !shared.is_empty() {
            pools.push(Pool {
                tasks: shared,
                capacity: self.cfg.capacity,
                scope: scope.clone(),
            });
        }
        for (name, n) in &self.limits {
            pools.push(Pool {
                tasks: vec![name.clone()],
                capacity: *n,
                scope: scope.clone(),
            });
        }
        pools
    }
}

impl fmt::Debug for Worker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Worker")
            .field("name", &self.cfg.name)
            .field("tasks", &self.handlers.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}
