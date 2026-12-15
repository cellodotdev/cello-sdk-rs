use std::sync::{Arc, OnceLock};

use tokio_util::sync::CancellationToken;

use crate::protocol::AssignedTask;

tokio::task_local! {
    pub(crate) static TASK_CONTEXT: TaskContext;
}

/// Why a task's context was cancelled. The first reason recorded wins.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CancelReason {
    /// The task's deadline passed.
    DeadlineExceeded,
    /// The orchestrator no longer assigns the task to this worker: its run was cancelled or
    /// failed, or the delivery timed out.
    Stopped,
    /// The session ended: the orchestrator forgot the worker or refused its credentials.
    SessionLost,
    /// The worker is shutting down.
    Shutdown,
}

/// What a handler knows about the task it runs: the delivery's metadata, and a cancellation
/// signal.
///
/// Cloning is cheap. A handler is cancelled when its deadline passes, when the orchestrator
/// stops the task, when the session is lost and when the worker shuts down; see
/// [`cancelled`](Self::cancelled) and [`cancel_reason`](Self::cancel_reason).
///
/// Handlers must be cancel-safe at their await points: a handler that does not return within
/// two seconds of its cancellation is aborted, which drops its future at the next await.
#[derive(Clone)]
pub struct TaskContext {
    inner: Arc<Inner>,
}

struct Inner {
    id: String,
    name: String,
    attempt: u32,
    max_attempts: u32,
    priority: i32,
    worker_id: String,
    deadline: Option<jiff::Timestamp>,
    traceparent: Option<String>,
    tracestate: Option<String>,
    run_id: Option<String>,
    namespace: Option<String>,
    pipeline: Option<String>,
    stage: Option<String>,
    stage_index: Option<u32>,
    batch_index: Option<u32>,
    batch_count: Option<u32>,
    cancel: CancellationToken,
    reason: Arc<OnceLock<CancelReason>>,
}

impl TaskContext {
    pub(crate) fn new(
        worker_id: &str,
        task: &AssignedTask,
        cancel: CancellationToken,
        reason: Arc<OnceLock<CancelReason>>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                id: task.id.clone(),
                name: task.name.clone(),
                attempt: task.attempt,
                max_attempts: task.max_attempts,
                priority: task.priority,
                worker_id: worker_id.to_owned(),
                deadline: task.deadline,
                traceparent: task.traceparent.clone(),
                tracestate: task.tracestate.clone(),
                run_id: task.run_id.clone(),
                namespace: task.namespace.clone(),
                pipeline: task.pipeline.clone(),
                stage: task.stage.clone(),
                stage_index: task.stage_index,
                batch_index: task.batch_index,
                batch_count: task.batch_count,
                cancel,
                reason,
            }),
        }
    }

    /// The context of the handler running on the current tokio task, for code deep in the call
    /// stack. It is `None` outside a handler, and inside tasks a handler spawns itself:
    /// tokio task-locals are not inherited.
    pub fn current() -> Option<TaskContext> {
        TASK_CONTEXT.try_with(Clone::clone).ok()
    }

    /// The task id.
    pub fn id(&self) -> &str {
        &self.inner.id
    }

    /// The task name the handler is registered for.
    pub fn name(&self) -> &str {
        &self.inner.name
    }

    /// The 1-based number of this delivery.
    pub fn attempt(&self) -> u32 {
        self.inner.attempt
    }

    /// The deliveries the task may use; 1 without a retry policy.
    pub fn max_attempts(&self) -> u32 {
        self.inner.max_attempts
    }

    /// The priority of the task's run, -100 to 100.
    pub fn priority(&self) -> i32 {
        self.inner.priority
    }

    /// The id of the worker session that received the task.
    pub fn worker_id(&self) -> &str {
        &self.inner.worker_id
    }

    /// When this delivery times out; present when the task's stage has a timeout.
    pub fn deadline(&self) -> Option<jiff::Timestamp> {
        self.inner.deadline
    }

    /// The W3C `traceparent` of this delivery, for tasks of a run that has a trace.
    pub fn traceparent(&self) -> Option<&str> {
        self.inner.traceparent.as_deref()
    }

    /// The W3C `tracestate` of the run, when it carries one.
    pub fn tracestate(&self) -> Option<&str> {
        self.inner.tracestate.as_deref()
    }

    /// The id of the pipeline run the task belongs to; `None` for a task queued directly.
    pub fn run_id(&self) -> Option<&str> {
        self.inner.run_id.as_deref()
    }

    /// The namespace of the run's pipeline.
    pub fn namespace(&self) -> Option<&str> {
        self.inner.namespace.as_deref()
    }

    /// The name of the run's pipeline.
    pub fn pipeline(&self) -> Option<&str> {
        self.inner.pipeline.as_deref()
    }

    /// The name of the stage; equals [`name`](Self::name).
    pub fn stage(&self) -> Option<&str> {
        self.inner.stage.as_deref()
    }

    /// The 0-based index of the stage in the pipeline.
    pub fn stage_index(&self) -> Option<u32> {
        self.inner.stage_index
    }

    /// The 0-based position of the task among the tasks of its stage.
    pub fn batch_index(&self) -> Option<u32> {
        self.inner.batch_index
    }

    /// The number of tasks of the stage.
    pub fn batch_count(&self) -> Option<u32> {
        self.inner.batch_count
    }

    /// Completes when the task is cancelled. Await it in a `select!` next to the handler's
    /// work, and return promptly.
    pub async fn cancelled(&self) {
        self.inner.cancel.cancelled().await;
    }

    /// Whether the task is cancelled.
    pub fn is_cancelled(&self) -> bool {
        self.inner.cancel.is_cancelled()
    }

    /// Why the task was cancelled; `None` while it is not.
    pub fn cancel_reason(&self) -> Option<CancelReason> {
        self.inner.reason.get().copied()
    }

    /// The token behind [`cancelled`](Self::cancelled), for APIs that take a
    /// `CancellationToken`.
    pub fn cancellation_token(&self) -> &CancellationToken {
        &self.inner.cancel
    }
}

impl std::fmt::Debug for TaskContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskContext")
            .field("id", &self.inner.id)
            .field("name", &self.inner.name)
            .field("attempt", &self.inner.attempt)
            .finish_non_exhaustive()
    }
}
