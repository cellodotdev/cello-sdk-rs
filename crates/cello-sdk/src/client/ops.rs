//! One method per operation of the orchestrator API.

use std::fmt::Display;

use bytes::Bytes;
use jiff::Timestamp;
use reqwest::Method;
use reqwest::header::HeaderValue;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::types::*;
use super::{Client, Error, ErrorKind};
use crate::transport::Request;

/// An operation of the API: its id in the OpenAPI document, its method and its path template.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Operation {
    /// The `operationId`.
    pub id: &'static str,
    /// The HTTP method, upper case.
    pub method: &'static str,
    /// The path template, for example `/v1/runs/{runId}`.
    pub path: &'static str,
}

const fn op(id: &'static str, method: &'static str, path: &'static str) -> Operation {
    Operation { id, method, path }
}

const LIST_PIPELINES: Operation = op("listPipelines", "GET", "/v1/pipelines");
const GET_PIPELINE: Operation = op("getPipeline", "GET", "/v1/pipelines/{namespace}/{name}");
const TRIGGER_RUN: Operation = op(
    "triggerRun",
    "POST",
    "/v1/pipelines/{namespace}/{name}/runs",
);
const LIST_QUEUES: Operation = op("listQueues", "GET", "/v1/queues");
const LIST_RUNS: Operation = op("listRuns", "GET", "/v1/runs");
const GET_RUN: Operation = op("getRun", "GET", "/v1/runs/{runId}");
const LIST_RUN_EVENTS: Operation = op("listRunEvents", "GET", "/v1/runs/{runId}/events");
const LIST_RUN_TASKS: Operation = op("listRunTasks", "GET", "/v1/runs/{runId}/tasks");
const CANCEL_RUN: Operation = op("cancelRun", "POST", "/v1/runs/{runId}/cancel");
const RETRY_RUN: Operation = op("retryRun", "POST", "/v1/runs/{runId}/retry");
const LIST_AUDIT_RECORDS: Operation = op("listAuditRecords", "GET", "/v1/audit");
const ENQUEUE_TASK: Operation = op("enqueueTask", "POST", "/v1/tasks");
const GET_TASK: Operation = op("getTask", "GET", "/v1/tasks/{taskId}");
const LIST_WORKERS: Operation = op("listWorkers", "GET", "/v1/workers");

/// Every operation this client implements, with the method and path template of the OpenAPI
/// documents it was written from. A contract test compares it with the pinned documents.
pub const OPERATIONS: &[Operation] = &[
    LIST_PIPELINES,
    GET_PIPELINE,
    TRIGGER_RUN,
    LIST_QUEUES,
    LIST_RUNS,
    GET_RUN,
    LIST_RUN_EVENTS,
    LIST_RUN_TASKS,
    CANCEL_RUN,
    RETRY_RUN,
    LIST_AUDIT_RECORDS,
    ENQUEUE_TASK,
    GET_TASK,
    LIST_WORKERS,
];

/// Percent-encodes a path segment.
fn encode(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for b in segment.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

impl Operation {
    /// The path with its `{parameters}` replaced, in order, by `values`.
    fn path_with(&self, values: &[&str]) -> String {
        let mut out = String::with_capacity(self.path.len());
        let mut values = values.iter();
        let mut rest = self.path;
        while let Some(start) = rest.find('{') {
            out.push_str(&rest[..start]);
            let end = rest[start..]
                .find('}')
                .map_or(rest.len(), |e| start + e + 1);
            out.push_str(&encode(values.next().copied().unwrap_or_default()));
            rest = &rest[end..];
        }
        out.push_str(rest);
        out
    }
}

/// A list of query parameters under construction.
#[derive(Default)]
struct Query(Vec<(&'static str, String)>);

impl Query {
    fn put(&mut self, name: &'static str, value: Option<impl Display>) {
        if let Some(value) = value {
            self.0.push((name, value.to_string()));
        }
    }
}

/// The query of `list_pipelines`.
#[derive(Debug, Clone, Default)]
pub struct ListPipelinesQuery {
    /// Only the pipelines of this namespace.
    pub namespace: Option<String>,
}

/// The query of `list_queues`.
#[derive(Debug, Clone, Default)]
pub struct ListQueuesQuery {
    /// Only the queues of this namespace.
    pub namespace: Option<String>,
}

/// The query of `list_runs`.
#[derive(Debug, Clone, Default)]
pub struct ListRunsQuery {
    /// Only the runs of this namespace.
    pub namespace: Option<String>,
    /// Only the runs of this pipeline.
    pub pipeline: Option<String>,
    /// Only the runs in this state.
    pub state: Option<RunState>,
    /// Only the runs that started after this time.
    pub started_after: Option<Timestamp>,
    /// Only the runs that started before this time.
    pub started_before: Option<Timestamp>,
    /// The page size, 1 to 200. Default 50.
    pub limit: Option<u32>,
    /// The `next_cursor` of the previous page.
    pub cursor: Option<String>,
}

/// The query of `list_run_events`.
#[derive(Debug, Clone, Default)]
pub struct ListRunEventsQuery {
    /// Only the events after this sequence number. Default 0.
    pub after: Option<u64>,
    /// The page size, 1 to 500. Default 100.
    pub limit: Option<u32>,
}

/// The query of `list_run_tasks`.
#[derive(Debug, Clone, Default)]
pub struct ListRunTasksQuery {
    /// Only the tasks of this stage.
    pub stage_index: Option<u32>,
    /// Only the tasks in this state.
    pub state: Option<TaskState>,
    /// The page size, 1 to 500. Default 100.
    pub limit: Option<u32>,
    /// The `next_cursor` of the previous page.
    pub cursor: Option<String>,
}

/// The query of `list_audit_records`.
#[derive(Debug, Clone, Default)]
pub struct ListAuditRecordsQuery {
    /// Only the records of this namespace.
    pub namespace: Option<String>,
    /// The page size, 1 to 200. Default 50.
    pub limit: Option<u32>,
    /// The `next_cursor` of the previous page.
    pub cursor: Option<String>,
}

/// The query of `list_workers`.
#[derive(Debug, Clone, Default)]
pub struct ListWorkersQuery {
    /// Only the workers scoped to this namespace.
    pub namespace: Option<String>,
    /// Only the workers that serve this task name.
    pub task_name: Option<String>,
    /// Only the workers with this lifecycle.
    pub lifecycle: Option<Lifecycle>,
    /// `true`: only workers that are not draining and have free capacity; `false`: only the
    /// others.
    pub available: Option<bool>,
}

/// The options of `trigger_run`.
#[derive(Debug, Clone, Default)]
pub struct TriggerOptions {
    /// The input of the first stage's task, as JSON. `None` is `null`.
    pub input: Option<serde_json::Value>,
    /// The priority of the run's tasks, -100 to 100. `None` is 0.
    pub priority: Option<i32>,
    /// `Idempotency-Key`: a second trigger with the same key returns the first run (status 200,
    /// so `created` is false). At most 255 characters.
    pub idempotency_key: Option<String>,
    /// `Concurrency-Key`: only one active run per key; another trigger is 409
    /// `concurrency_key_active`. At most 255 characters.
    pub concurrency_key: Option<String>,
    /// The W3C `traceparent` the run's trace continues.
    pub traceparent: Option<String>,
    /// The W3C `tracestate`.
    pub tracestate: Option<String>,
}

#[derive(Serialize)]
struct TriggerBody<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    input: Option<&'a serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    priority: Option<i32>,
}

impl Client {
    /// Sends one request and decodes the 2xx answer as `T`.
    async fn fetch<T: DeserializeOwned>(
        &self,
        op: &Operation,
        name: &str,
        path_values: &[&str],
        query: &Query,
    ) -> Result<(u16, T), Error> {
        self.fetch_with(op, name, path_values, query, &[], None)
            .await
    }

    async fn fetch_with<T: DeserializeOwned>(
        &self,
        op: &Operation,
        name: &str,
        path_values: &[&str],
        query: &Query,
        headers: &[(&str, String)],
        body: Option<Bytes>,
    ) -> Result<(u16, T), Error> {
        let path = op.path_with(path_values);
        let method = Method::from_bytes(op.method.as_bytes()).unwrap_or(Method::GET);
        let request = Request {
            method,
            path: &path,
            query: &query.0,
            headers,
            body,
        };
        let reply = self
            .transport
            .send(request, self.timeout)
            .await
            .map_err(|e| Error::from_transport(name, &e))?;
        let value = serde_json::from_slice(&reply.body)
            .map_err(|e| Error::protocol(name, format_args!("response does not decode: {e}")))?;
        Ok((reply.status, value))
    }

    /// `GET /v1/pipelines`: the pipelines the caller may see.
    pub async fn list_pipelines(&self, query: &ListPipelinesQuery) -> Result<PipelineList, Error> {
        let mut q = Query::default();
        q.put("namespace", query.namespace.as_ref());
        Ok(self
            .fetch(&LIST_PIPELINES, "list_pipelines", &[], &q)
            .await?
            .1)
    }

    /// `GET /v1/pipelines/{namespace}/{name}`: a pipeline with its stages and recent runs.
    pub async fn get_pipeline(&self, namespace: &str, name: &str) -> Result<PipelineDetail, Error> {
        let path = [namespace, name];
        Ok(self
            .fetch(&GET_PIPELINE, "get_pipeline", &path, &Query::default())
            .await?
            .1)
    }

    /// `POST /v1/pipelines/{namespace}/{name}/runs`: starts a run. Returns the run and whether it
    /// was created (status 201) rather than found through the idempotency key (200).
    ///
    /// A trigger is never retried automatically; use an idempotency key and retry yourself after
    /// an [`Unavailable`](ErrorKind::Unavailable) or [`RateLimited`](ErrorKind::RateLimited) error
    /// (see [`Error::retry_after`]).
    pub async fn trigger_run(
        &self,
        namespace: &str,
        name: &str,
        options: &TriggerOptions,
    ) -> Result<(Run, bool), Error> {
        let mut headers = Vec::new();
        for (header, value) in [
            ("Idempotency-Key", &options.idempotency_key),
            ("Concurrency-Key", &options.concurrency_key),
            ("traceparent", &options.traceparent),
            ("tracestate", &options.tracestate),
        ] {
            let Some(value) = value else { continue };
            if HeaderValue::from_str(value).is_err() {
                return Err(Error::new(
                    ErrorKind::Config,
                    format!("trigger_run: {header} is not a valid header value"),
                ));
            }
            headers.push((header, value.clone()));
        }
        let body = serde_json::to_vec(&TriggerBody {
            input: options.input.as_ref(),
            priority: options.priority,
        })
        .map_err(|e| {
            Error::new(
                ErrorKind::Config,
                format!("trigger_run: input does not encode: {e}"),
            )
        })?;
        let path = [namespace, name];
        let (status, run) = self
            .fetch_with(
                &TRIGGER_RUN,
                "trigger_run",
                &path,
                &Query::default(),
                &headers,
                Some(Bytes::from(body)),
            )
            .await?;
        Ok((run, status == 201))
    }

    /// `GET /v1/queues`: the queue of every task name.
    pub async fn list_queues(&self, query: &ListQueuesQuery) -> Result<QueueList, Error> {
        let mut q = Query::default();
        q.put("namespace", query.namespace.as_ref());
        Ok(self.fetch(&LIST_QUEUES, "list_queues", &[], &q).await?.1)
    }

    /// `GET /v1/runs`: runs, newest first, filtered by the query. Pass `next_cursor` of a page as
    /// `cursor` to read the next one.
    pub async fn list_runs(&self, query: &ListRunsQuery) -> Result<RunList, Error> {
        let mut q = Query::default();
        q.put("namespace", query.namespace.as_ref());
        q.put("pipeline", query.pipeline.as_ref());
        q.put("state", query.state.as_ref());
        q.put("startedAfter", query.started_after);
        q.put("startedBefore", query.started_before);
        q.put("limit", query.limit);
        q.put("cursor", query.cursor.as_ref());
        Ok(self.fetch(&LIST_RUNS, "list_runs", &[], &q).await?.1)
    }

    /// `GET /v1/runs/{runId}`: a run with the progress of its stages.
    pub async fn get_run(&self, run_id: &str) -> Result<RunDetail, Error> {
        Ok(self
            .fetch(&GET_RUN, "get_run", &[run_id], &Query::default())
            .await?
            .1)
    }

    /// `GET /v1/runs/{runId}/events`: the run's event log. Pass `next_after` of a page as `after`
    /// to read what follows.
    pub async fn list_run_events(
        &self,
        run_id: &str,
        query: &ListRunEventsQuery,
    ) -> Result<RunEvents, Error> {
        let mut q = Query::default();
        q.put("after", query.after);
        q.put("limit", query.limit);
        Ok(self
            .fetch(&LIST_RUN_EVENTS, "list_run_events", &[run_id], &q)
            .await?
            .1)
    }

    /// `GET /v1/runs/{runId}/tasks`: the tasks of a run, without payloads.
    pub async fn list_run_tasks(
        &self,
        run_id: &str,
        query: &ListRunTasksQuery,
    ) -> Result<RunTaskList, Error> {
        let mut q = Query::default();
        q.put("stageIndex", query.stage_index);
        q.put("state", query.state.as_ref());
        q.put("limit", query.limit);
        q.put("cursor", query.cursor.as_ref());
        Ok(self
            .fetch(&LIST_RUN_TASKS, "list_run_tasks", &[run_id], &q)
            .await?
            .1)
    }

    /// `POST /v1/runs/{runId}/cancel`: cancels a run.
    pub async fn cancel_run(&self, run_id: &str) -> Result<Run, Error> {
        Ok(self
            .fetch(&CANCEL_RUN, "cancel_run", &[run_id], &Query::default())
            .await?
            .1)
    }

    /// `POST /v1/runs/{runId}/retry`: retries a failed run from its failed stage. A run that is
    /// not failed is a [`Conflict`](ErrorKind::Conflict) (`run_not_failed`).
    pub async fn retry_run(&self, run_id: &str) -> Result<Run, Error> {
        Ok(self
            .fetch(&RETRY_RUN, "retry_run", &[run_id], &Query::default())
            .await?
            .1)
    }

    /// `GET /v1/audit`: the audit log, newest first.
    pub async fn list_audit_records(
        &self,
        query: &ListAuditRecordsQuery,
    ) -> Result<AuditRecordList, Error> {
        let mut q = Query::default();
        q.put("namespace", query.namespace.as_ref());
        q.put("limit", query.limit);
        q.put("cursor", query.cursor.as_ref());
        Ok(self
            .fetch(&LIST_AUDIT_RECORDS, "list_audit_records", &[], &q)
            .await?
            .1)
    }

    /// `POST /v1/tasks`: queues a bare task, one that belongs to no pipeline.
    ///
    /// For development only: the orchestrator answers 404 unless it runs with `DEV_BARE_TASKS`,
    /// and the caller must be cluster-wide.
    pub async fn enqueue_task(&self, request: &EnqueueRequest) -> Result<Task, Error> {
        let body = serde_json::to_vec(request).map_err(|e| {
            Error::new(
                ErrorKind::Config,
                format!("enqueue_task: input does not encode: {e}"),
            )
        })?;
        Ok(self
            .fetch_with(
                &ENQUEUE_TASK,
                "enqueue_task",
                &[],
                &Query::default(),
                &[],
                Some(Bytes::from(body)),
            )
            .await?
            .1)
    }

    /// `GET /v1/tasks/{taskId}`: a task. Its payloads are present only for callers on the
    /// orchestrator's payload allow list.
    pub async fn get_task(&self, task_id: &str) -> Result<Task, Error> {
        Ok(self
            .fetch(&GET_TASK, "get_task", &[task_id], &Query::default())
            .await?
            .1)
    }

    /// `GET /v1/workers` (worker API): the registered workers, ordered by registration time. A
    /// caller that is not cluster-wide sees only the workers scoped to its namespace.
    pub async fn list_workers(&self, query: &ListWorkersQuery) -> Result<WorkerList, Error> {
        let mut q = Query::default();
        q.put("namespace", query.namespace.as_ref());
        q.put("taskName", query.task_name.as_ref());
        q.put("lifecycle", query.lifecycle.as_ref());
        q.put("available", query.available);
        Ok(self.fetch(&LIST_WORKERS, "list_workers", &[], &q).await?.1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_parameters_are_filled_in_order_and_encoded() {
        assert_eq!(
            GET_PIPELINE.path_with(&["shop", "orders"]),
            "/v1/pipelines/shop/orders"
        );
        assert_eq!(GET_RUN.path_with(&["a/b c"]), "/v1/runs/a%2Fb%20c");
        assert_eq!(LIST_RUNS.path_with(&[]), "/v1/runs");
        assert_eq!(
            TRIGGER_RUN.path_with(&["ns", "p"]),
            "/v1/pipelines/ns/p/runs"
        );
    }

    #[test]
    fn the_table_has_14_distinct_operations() {
        let mut ids: Vec<_> = OPERATIONS.iter().map(|o| o.id).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), 14);
    }
}
