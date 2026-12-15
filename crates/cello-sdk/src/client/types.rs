//! The schemas of `orchestrator-v1.openapi.yaml` and `worker-v1.openapi.yaml`.
//!
//! Unknown fields are ignored. Enums keep values this SDK does not know in an `Other` variant,
//! because changes within v1 are additive. Task payloads are raw JSON.

use std::fmt;
use std::ops::Deref;

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;

/// Defines a string enum of the API: known variants, an `Other` variant that keeps any other
/// value, and serde, `as_str` and `Display` that round-trip it.
macro_rules! wire_enum {
    ($(#[$meta:meta])* $name:ident { $($(#[$vmeta:meta])* $variant:ident = $wire:literal,)+ }) => {
        $(#[$meta])*
        #[non_exhaustive]
        #[derive(Debug, Clone, PartialEq, Eq, Hash)]
        pub enum $name {
            $($(#[$vmeta])* $variant,)+
            /// A value this version of the SDK does not know.
            Other(String),
        }

        impl $name {
            /// The value as the API writes it.
            pub fn as_str(&self) -> &str {
                match self {
                    $(Self::$variant => $wire,)+
                    Self::Other(value) => value,
                }
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                match value {
                    $($wire => Self::$variant,)+
                    other => Self::Other(other.to_owned()),
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.serialize_str(self.as_str())
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                String::deserialize(d).map(|value| Self::from(value.as_str()))
            }
        }
    };
}

wire_enum! {
    /// The state of a run.
    RunState {
        /// The run is in progress.
        Running = "running",
        /// Every stage succeeded.
        Succeeded = "succeeded",
        /// A stage failed.
        Failed = "failed",
        /// The run was cancelled.
        Cancelled = "cancelled",
    }
}

impl RunState {
    /// Whether the run has ended: `succeeded`, `failed` or `cancelled`.
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}

wire_enum! {
    /// The state of a task.
    TaskState {
        /// Waiting for a worker.
        Queued = "queued",
        /// Assigned to a worker.
        Assigned = "assigned",
        /// Finished successfully.
        Succeeded = "succeeded",
        /// Failed for good.
        Failed = "failed",
        /// Cancelled with its run.
        Cancelled = "cancelled",
    }
}

wire_enum! {
    /// The lifecycle of a worker.
    Lifecycle {
        /// Serves tasks until it is shut down.
        LongRunning = "long-running",
        /// Serves one task and ends.
        SingleTask = "single-task",
    }
}

wire_enum! {
    /// The type of a run event; `detail` depends on it.
    RunEventType {
        /// The run started.
        RunStarted = "run_started",
        /// A stage's tasks were queued.
        StageQueued = "stage_queued",
        /// A task was assigned to a worker.
        TaskAssigned = "task_assigned",
        /// A task was given back.
        TaskReleased = "task_released",
        /// A task will be delivered again.
        TaskRetried = "task_retried",
        /// A task failed.
        TaskFailed = "task_failed",
        /// The run ended.
        RunFinished = "run_finished",
        /// A failed run was retried.
        RunRetried = "run_retried",
    }
}

wire_enum! {
    /// Whether the orchestrator accepted a pipeline.
    AcceptanceStatus {
        /// Accepted.
        True = "True",
        /// Rejected.
        False = "False",
        /// Not decided yet.
        Unknown = "Unknown",
    }
}

/// A pipeline in a list.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Pipeline {
    /// The namespace.
    pub namespace: String,
    /// The name.
    pub name: String,
    /// The generation of the resource that was last seen.
    pub generation: i64,
    /// The number of stages.
    pub stage_count: u32,
    /// When the orchestrator last observed it.
    pub observed_at: Timestamp,
}

/// The answer of `list_pipelines`.
#[derive(Debug, Clone, Deserialize)]
pub struct PipelineList {
    /// The pipelines the caller may see.
    pub pipelines: Vec<Pipeline>,
}

/// A pipeline with its stages and recent runs.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PipelineDetail {
    /// The fields of the list entry.
    #[serde(flatten)]
    pub pipeline: Pipeline,
    /// The cron schedule, if any.
    pub schedule: Option<String>,
    /// When the next scheduled run starts.
    pub next_run_at: Option<Timestamp>,
    /// Whether runs are suspended.
    pub suspended: bool,
    /// Whether the orchestrator accepted the pipeline.
    pub accepted: Acceptance,
    /// The stages.
    pub stages: Vec<PipelineStage>,
    /// The newest runs.
    pub recent_runs: Vec<Run>,
}

impl Deref for PipelineDetail {
    type Target = Pipeline;

    fn deref(&self) -> &Pipeline {
        &self.pipeline
    }
}

/// A stage of a pipeline.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PipelineStage {
    /// The stage name, which is also the task name.
    pub name: String,
    /// The image.
    pub image: String,
    /// The command that overrides the entrypoint.
    #[serde(default)]
    pub command: Vec<String>,
    /// `PerItem` or `PerAvailableWorker`; absent when the stage does not fan out.
    pub fan_out: Option<String>,
}

/// Whether the orchestrator accepted a pipeline, and why.
#[derive(Debug, Clone, Deserialize)]
pub struct Acceptance {
    /// The status.
    pub status: AcceptanceStatus,
    /// A machine-readable reason.
    pub reason: String,
    /// A human-readable message.
    pub message: String,
}

/// The answer of `list_queues`.
#[derive(Debug, Clone, Deserialize)]
pub struct QueueList {
    /// One queue per task name.
    pub queues: Vec<Queue>,
}

/// The queue of one task name.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Queue {
    /// The task name.
    pub task_name: String,
    /// Tasks waiting for a worker.
    pub queued: u64,
    /// Tasks assigned to workers.
    pub assigned: u64,
    /// The age of the oldest queued task, in seconds.
    pub oldest_queued_age_seconds: f64,
    /// Workers that serve the task name.
    pub workers: u64,
    /// Their total capacity.
    pub capacity: u64,
}

/// A run of a pipeline.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Run {
    /// The run id.
    pub id: String,
    /// The namespace of the pipeline.
    pub namespace: String,
    /// The name of the pipeline.
    pub pipeline: String,
    /// The state.
    pub state: RunState,
    /// The name of the current stage.
    pub stage: String,
    /// The index of the current stage.
    pub stage_index: u32,
    /// The number of stages.
    pub stage_count: u32,
    /// Why a failed run failed.
    pub error: Option<String>,
    /// How many tasks failed.
    pub failed_tasks: u64,
    /// The priority of the run's tasks, -100 to 100.
    pub priority: i32,
    /// When the schedule made the run due.
    pub scheduled_at: Option<Timestamp>,
    /// When the run started.
    pub started_at: Timestamp,
    /// When the run ended.
    pub finished_at: Option<Timestamp>,
}

/// The answer of `list_runs`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunList {
    /// The runs, newest first.
    pub runs: Vec<Run>,
    /// The cursor of the next page; `None` on the last page.
    pub next_cursor: Option<String>,
}

/// A run with the progress of its stages.
#[derive(Debug, Clone, Deserialize)]
pub struct RunDetail {
    /// The fields of the list entry.
    #[serde(flatten)]
    pub run: Run,
    /// The stages.
    pub stages: Vec<RunStage>,
}

impl Deref for RunDetail {
    type Target = Run;

    fn deref(&self) -> &Run {
        &self.run
    }
}

/// The progress of one stage of a run.
#[derive(Debug, Clone, Deserialize)]
pub struct RunStage {
    /// The index of the stage.
    pub index: u32,
    /// The name of the stage.
    pub name: String,
    /// The number of tasks of the stage.
    pub total: u64,
    /// The tasks by state.
    pub tasks: RunStageTasks,
}

/// The number of tasks of a stage in each state.
#[derive(Debug, Clone, Deserialize)]
pub struct RunStageTasks {
    /// Waiting for a worker.
    pub queued: u64,
    /// Assigned to a worker.
    pub assigned: u64,
    /// Succeeded.
    pub succeeded: u64,
    /// Failed.
    pub failed: u64,
    /// Cancelled.
    pub cancelled: u64,
}

/// The answer of `list_run_events`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunEvents {
    /// The events, oldest first.
    pub events: Vec<RunEvent>,
    /// Pass it as `after` to read the next page; `None` when there is nothing more yet.
    pub next_after: Option<u64>,
}

/// One event of a run's log.
#[derive(Debug, Clone, Deserialize)]
pub struct RunEvent {
    /// The sequence number.
    pub seq: u64,
    /// The type of event.
    #[serde(rename = "type")]
    pub kind: RunEventType,
    /// When it happened.
    pub at: Timestamp,
    /// Details that depend on the type (see the OpenAPI document).
    pub detail: Value,
}

/// The answer of `list_run_tasks`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunTaskList {
    /// The tasks.
    pub tasks: Vec<RunTask>,
    /// The cursor of the next page; `None` on the last page.
    pub next_cursor: Option<String>,
}

/// A task of a run, without its payloads.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunTask {
    /// The task id.
    pub id: String,
    /// The task name, equal to the stage name.
    pub name: String,
    /// The index of the stage.
    pub stage_index: u32,
    /// The position among the tasks of the stage.
    pub batch_index: u32,
    /// The state.
    pub state: TaskState,
    /// The number of the current or last delivery.
    pub attempt: u32,
    /// The worker the task is or was assigned to.
    pub worker_id: Option<String>,
    /// When it was assigned.
    pub assigned_at: Option<Timestamp>,
    /// When it finished.
    pub finished_at: Option<Timestamp>,
    /// The error of a failed task.
    pub error: Option<TaskError>,
}

/// The error a worker reported, at most 4096 bytes.
#[derive(Debug, Clone, Deserialize)]
pub struct TaskError {
    /// The message.
    pub message: String,
}

/// The answer of `list_audit_records`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuditRecordList {
    /// The records, newest first.
    pub records: Vec<AuditRecord>,
    /// The cursor of the next page; `None` on the last page.
    pub next_cursor: Option<String>,
}

/// One request the orchestrator audited.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuditRecord {
    /// The record id.
    pub id: u64,
    /// When the request arrived.
    pub at: Timestamp,
    /// The caller, for example `serviceaccount:shop/ci`.
    pub principal: String,
    /// The HTTP method.
    pub method: String,
    /// The route template.
    pub route: String,
    /// The HTTP status.
    pub status: u16,
    /// The namespace the request concerned.
    pub namespace: Option<String>,
    /// The pipeline the request concerned.
    pub pipeline: Option<String>,
    /// The run the request concerned.
    pub run_id: Option<String>,
    /// The worker the request concerned.
    pub worker_id: Option<String>,
    /// The caller's address.
    pub source_address: String,
}

/// A task. A bare task (`enqueue_task`) has no origin fields.
///
/// `input` and `output` are present only for callers on the orchestrator's payload allow list
/// (ADR-0016 in cello); a payload held by reference has `input_ref` or `output_ref` instead.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Task {
    /// The task id.
    pub id: String,
    /// The task name.
    pub name: String,
    /// The state.
    pub state: TaskState,
    /// The number of the current or last delivery.
    pub attempt: u32,
    /// The deliveries the task may use.
    pub max_attempts: u32,
    /// The priority, -100 to 100.
    pub priority: i32,
    /// The object key of an input held by reference.
    pub input_ref: Option<String>,
    /// The object key of an output held by reference.
    pub output_ref: Option<String>,
    /// When the current delivery times out.
    pub deadline: Option<Timestamp>,
    /// The input, as the raw JSON that was sent.
    pub input: Option<Box<RawValue>>,
    /// The output, as the raw JSON the worker sent.
    pub output: Option<Box<RawValue>>,
    /// The error of a failed task.
    pub error: Option<TaskError>,
    /// The worker the task is or was assigned to.
    pub worker_id: Option<String>,
    /// When the task was created.
    pub created_at: Timestamp,
    /// When it was assigned.
    pub assigned_at: Option<Timestamp>,
    /// When it finished.
    pub finished_at: Option<Timestamp>,
    /// The run the task belongs to.
    pub run_id: Option<String>,
    /// The namespace of the run's pipeline.
    pub namespace: Option<String>,
    /// The name of the run's pipeline.
    pub pipeline: Option<String>,
    /// The stage name.
    pub stage: Option<String>,
    /// The index of the stage.
    pub stage_index: Option<u32>,
    /// The position among the tasks of the stage.
    pub batch_index: Option<u32>,
    /// The number of tasks of the stage.
    pub batch_count: Option<u32>,
}

/// The body of `enqueue_task`.
#[derive(Debug, Clone, Serialize)]
pub struct EnqueueRequest {
    /// The task name.
    pub name: String,
    /// The input; `None` stores JSON `null`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
}

/// The answer of `list_workers`.
#[derive(Debug, Clone, Deserialize)]
pub struct WorkerList {
    /// The workers, ordered by registration time.
    pub workers: Vec<Worker>,
}

/// A registered worker session.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Worker {
    /// The worker id.
    pub id: String,
    /// The worker name, for example the pod name.
    pub name: String,
    /// The task names it serves.
    pub tasks: Vec<String>,
    /// The most tasks it runs at once.
    pub capacity: u32,
    /// The tasks assigned to it now.
    pub active_tasks: u32,
    /// Whether it is accepting tasks: not draining and below capacity.
    pub available: bool,
    /// Its lifecycle.
    pub lifecycle: Lifecycle,
    /// Whether it was told to drain.
    pub draining: bool,
    /// The pipeline it was registered for; `None` when it is not scoped.
    pub scope: Option<Scope>,
    /// The protocol version it negotiated.
    pub protocol_version: String,
    /// When it registered.
    pub registered_at: Timestamp,
    /// When the orchestrator last heard from it.
    pub last_seen_at: Timestamp,
}

/// The pipeline a worker was registered for.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Scope {
    /// The namespace.
    pub namespace: String,
    /// The pipeline name.
    pub pipeline: String,
}
