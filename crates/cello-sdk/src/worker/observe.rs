//! Hooks that observe the tasks of a worker: metrics, interceptors and a failure hook.

use std::error::Error as StdError;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tracing::error;

use super::TaskContext;
use super::handler::ErasedHandler;
use crate::{BoxError, BoxFuture};

/// How a task ended, as reported to [`Metrics::task_finished`].
///
/// The first three are the protocol's result statuses; `Dropped` means the worker reported
/// nothing, or the orchestrator did not take the result.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TaskStatus {
    /// A succeeded result was accepted.
    Succeeded,
    /// A failed result was accepted.
    Failed,
    /// A retry result was accepted.
    Retry,
    /// Nothing was reported: the task was cancelled or released, or the orchestrator refused
    /// the result.
    Dropped,
}

impl TaskStatus {
    /// `succeeded`, `failed`, `retry` or `dropped`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Retry => "retry",
            Self::Dropped => "dropped",
        }
    }
}

/// Receives the lifecycle of every task. Calls come from the tasks that run handlers, so
/// implementations must be safe for concurrent use. The `cello-sdk-prometheus` crate
/// implements it for Prometheus.
pub trait Metrics: Send + Sync + 'static {
    /// A task started: it was received and a slot is free for it, before its handler runs.
    fn task_started(&self, _task_name: &str) {}

    /// A task that [`task_started`](Self::task_started) announced ended, once, with the status
    /// that was reported and the time since it started.
    fn task_finished(&self, _task_name: &str, _status: TaskStatus, _duration: Duration) {}
}

/// Wraps handler calls: it runs around the registered handler and may start a span, record
/// the outcome or stop the call. Register it with
/// [`WorkerBuilder::interceptor`](super::WorkerBuilder::interceptor); the first interceptor
/// registered is the outermost. The `cello-sdk-otel` crate provides a tracing one.
///
/// Call [`Next::run`] to continue the chain. The returned future runs inside the task that
/// runs the handler, so a panic in it is reported like a handler panic.
pub trait Interceptor: Send + Sync + 'static {
    /// Runs the call for `ctx`; `next` is the rest of the chain, ending in the handler.
    fn intercept(
        &self,
        ctx: TaskContext,
        next: Next,
    ) -> BoxFuture<'static, Result<Bytes, BoxError>>;
}

/// The rest of an interceptor chain, ending in the registered handler.
pub struct Next {
    ctx: TaskContext,
    input: Bytes,
    index: usize,
    interceptors: Arc<[Arc<dyn Interceptor>]>,
    handler: Arc<dyn ErasedHandler>,
}

impl Next {
    pub(crate) fn new(
        ctx: TaskContext,
        input: Bytes,
        interceptors: Arc<[Arc<dyn Interceptor>]>,
        handler: Arc<dyn ErasedHandler>,
    ) -> Self {
        Self {
            ctx,
            input,
            index: 0,
            interceptors,
            handler,
        }
    }

    /// The raw JSON input of the task.
    pub fn input(&self) -> &Bytes {
        &self.input
    }

    /// Calls the next interceptor, or the handler after the last one.
    pub fn run(self) -> BoxFuture<'static, Result<Bytes, BoxError>> {
        match self.interceptors.get(self.index).cloned() {
            Some(interceptor) => {
                let ctx = self.ctx.clone();
                let next = Self {
                    index: self.index + 1,
                    ..self
                };
                interceptor.intercept(ctx, next)
            }
            None => self.handler.call(self.ctx, self.input),
        }
    }
}

/// The hook behind [`WorkerBuilder::on_failure`](super::WorkerBuilder::on_failure).
pub(crate) type FailureHook = Box<dyn Fn(&TaskContext, &(dyn StdError + 'static)) + Send + Sync>;

/// The observers of a worker.
pub(crate) struct Observe {
    pub(crate) metrics: Arc<dyn Metrics>,
    pub(crate) interceptors: Arc<[Arc<dyn Interceptor>]>,
    pub(crate) on_failure: Option<FailureHook>,
}

/// The default [`Metrics`]: records nothing.
pub(crate) struct NoMetrics;

impl Metrics for NoMetrics {}

impl Observe {
    /// Calls the failure hook for a result about to be sent as failed. A panic in the hook
    /// must not take the worker down.
    pub(crate) fn failed(&self, ctx: &TaskContext, err: &(dyn StdError + 'static)) {
        let Some(hook) = &self.on_failure else { return };
        if let Err(panic) = catch_unwind(AssertUnwindSafe(|| hook(ctx, err))) {
            error!(
                task_id = %ctx.id(),
                panic = %super::handler::panic_message(panic),
                "failure hook panicked"
            );
        }
    }
}
