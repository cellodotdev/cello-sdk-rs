//! An in-memory orchestrator that implements the worker routes of cello's `worker-v1.md`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio::time::{Instant, sleep, sleep_until};

use super::RecordedRequest;
use super::http::{HandlerFn, Response, Server};
use super::result::TaskResult;

/// Every feature of protocol 1.1.
const ALL_FEATURES: &[&str] = &[
    "stop-list",
    "deadline",
    "result-retry",
    "stage-pause",
    "task-metadata",
    "drain",
    "payload-ref",
    "trace-context",
    "queue-scope",
];

/// A task to queue in a [`FakeOrchestrator`], or to run with [`run_task`](super::run_task).
///
/// `TestTask::new` sets the name and the input; the other fields have the defaults of a task
/// queued without a pipeline run: first delivery, one attempt, no deadline.
#[derive(Clone, Debug)]
pub struct TestTask {
    /// The task name.
    pub name: String,
    /// The task input.
    pub input: Value,
    /// The number the first delivery reports. Default 1.
    pub attempt: u32,
    /// The deliveries the task may use. Default 1.
    pub max_attempts: u32,
    /// The priority of the task's run. Default 0.
    pub priority: i32,
    /// Hand the input over by reference even when it is small.
    pub by_reference: bool,
    /// When the first delivery times out. Every later delivery gets the same timeout again.
    pub deadline: Option<jiff::Timestamp>,
    /// The W3C `traceparent` of the delivery.
    pub traceparent: Option<String>,
    /// The W3C `tracestate` of the run.
    pub tracestate: Option<String>,
    /// Setting a run id makes the task a pipeline task that carries the origin fields.
    pub run_id: Option<String>,
    /// The namespace of the run's pipeline.
    pub namespace: Option<String>,
    /// The name of the run's pipeline.
    pub pipeline: Option<String>,
    /// The stage name; defaults to the task name.
    pub stage: Option<String>,
    /// The index of the stage in the pipeline.
    pub stage_index: u32,
    /// The position of the task among the tasks of its stage.
    pub batch_index: u32,
    /// The number of tasks of the stage. Default 1.
    pub batch_count: u32,
}

impl Default for TestTask {
    fn default() -> Self {
        Self {
            name: String::new(),
            input: Value::Null,
            attempt: 1,
            max_attempts: 1,
            priority: 0,
            by_reference: false,
            deadline: None,
            traceparent: None,
            tracestate: None,
            run_id: None,
            namespace: None,
            pipeline: None,
            stage: None,
            stage_index: 0,
            batch_index: 0,
            batch_count: 1,
        }
    }
}

impl TestTask {
    /// A task `name` with `input`, which must serialize to JSON.
    pub fn new(name: &str, input: impl Serialize) -> Self {
        Self {
            name: name.to_owned(),
            input: serde_json::to_value(input).unwrap_or(Value::Null),
            ..Self::default()
        }
    }
}

/// One accepted `POST /v1/workers`.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Registration {
    /// The worker name.
    pub name: String,
    /// The task names the registration lists, as sent.
    pub tasks: Vec<String>,
    /// The capacity.
    pub capacity: u32,
    /// `long-running` or `single-task`.
    pub lifecycle: String,
    /// The protocol versions the worker offered; `None` when it sent none.
    pub protocol_versions: Option<Vec<String>>,
    /// The queue scope as `(namespace, pipeline)`.
    pub scope: Option<(String, String)>,
    /// The id the fake assigned.
    pub worker_id: String,
}

#[derive(Clone)]
struct Config {
    /// `"1.1"`, `"1.0"`, or `""` for an orchestrator that predates negotiation.
    version: String,
    features: Vec<String>,
    heartbeat: u64,
    worker_timeout: u64,
    poll: u64,
    max_inline: u64,
    max_payload: u64,
}

/// Configures a [`FakeOrchestrator`]. Create it with [`FakeOrchestrator::builder`].
pub struct FakeBuilder {
    cfg: Config,
}

impl FakeBuilder {
    /// The highest protocol version the fake supports: `"1.1"` (the default) or `"1.0"`. The
    /// empty string models an orchestrator that predates negotiation: its register response has
    /// no `protocolVersion` and no features.
    pub fn with_protocol_version(mut self, version: &str) -> Self {
        self.cfg.version = version.to_owned();
        self
    }
    /// The features a 1.1 session advertises. The default is every feature of protocol 1.1;
    /// an empty list turns them all off.
    pub fn with_features(mut self, features: &[&str]) -> Self {
        self.cfg.features = features.iter().map(|f| (*f).to_owned()).collect();
        self
    }
    /// The heartbeat interval, the worker timeout and the poll hold, in seconds. Defaults 1, 4
    /// and 2.
    pub fn with_timings(mut self, heartbeat: u64, worker_timeout: u64, poll: u64) -> Self {
        self.cfg.heartbeat = heartbeat;
        self.cfg.worker_timeout = worker_timeout;
        self.cfg.poll = poll;
        self
    }
    /// `maxInlineBytes` and `maxPayloadBytes`. Defaults 1 MiB and 16 MiB. Payloads by reference
    /// need `max_payload` above 0.
    pub fn with_payload_limits(mut self, max_inline: u64, max_payload: u64) -> Self {
        self.cfg.max_inline = max_inline;
        self.cfg.max_payload = max_payload;
        self
    }
    /// Binds `127.0.0.1:0` and starts serving.
    ///
    /// # Panics
    ///
    /// When loopback cannot be bound, as test code does when its setup fails.
    #[allow(clippy::expect_used)]
    pub async fn start(self) -> FakeOrchestrator {
        let inner = Arc::new(Inner {
            cfg: self.cfg,
            state: Mutex::new(State::default()),
            wake: watch::channel(0).0,
        });
        let handler: HandlerFn = {
            let inner = inner.clone();
            Arc::new(move |req| {
                let inner = inner.clone();
                Box::pin(async move { inner.handle(req).await })
            })
        };
        let server = Server::start(handler)
            .await
            .expect("bind the fake orchestrator on loopback");
        FakeOrchestrator { inner, server }
    }
}

/// An in-memory orchestrator that serves the worker routes of cello's `worker-v1.md` on
/// loopback. See the [module docs](super). Dropping it stops its server.
pub struct FakeOrchestrator {
    inner: Arc<Inner>,
    server: Server,
}

impl FakeOrchestrator {
    /// Configures a fake. See [`FakeBuilder`].
    pub fn builder() -> FakeBuilder {
        FakeBuilder {
            cfg: Config {
                version: "1.1".to_owned(),
                features: ALL_FEATURES.iter().map(|f| (*f).to_owned()).collect(),
                heartbeat: 1,
                worker_timeout: 4,
                poll: 2,
                max_inline: 1 << 20,
                max_payload: 16 << 20,
            },
        }
    }

    /// A fake with the default configuration.
    pub async fn start() -> Self {
        Self::builder().start().await
    }
    /// The base URL workers use, for example `http://127.0.0.1:41233`.
    pub fn url(&self) -> String {
        self.server.url()
    }

    /// Queues a task and returns its id.
    pub fn enqueue(&self, task: TestTask) -> String {
        let input = Bytes::from(task.input.to_string());
        let timeout = task.deadline.map(|d| {
            Duration::try_from(d.duration_since(jiff::Timestamp::now())).unwrap_or(Duration::ZERO)
        });
        let task_meta = Meta {
            traceparent: task.traceparent,
            tracestate: task.tracestate,
            run_id: task.run_id,
            namespace: task.namespace,
            pipeline: task.pipeline,
            stage: task.stage,
            stage_index: task.stage_index,
            batch_index: task.batch_index,
            batch_count: task.batch_count,
        };
        let mut st = self.inner.state();
        st.seq += 1;
        let id = uuid(st.seq);
        let by_ref = task.by_reference
            || (self.inner.cfg.max_payload > 0 && input.len() as u64 > self.inner.cfg.max_inline);
        st.tasks.insert(
            id.clone(),
            TaskState {
                name: task.name,
                input,
                by_ref,
                max_attempts: task.max_attempts,
                state: Phase::Queued,
                attempt: task.attempt.saturating_sub(1),
                worker_id: None,
                not_before: Instant::now(),
                priority: task.priority,
                timeout,
                deadline_at: timeout.map(|t| Instant::now() + t),
                assignments: 0,
                meta: task_meta,
            },
        );
        st.order.push(id.clone());
        drop(st);
        self.inner.notify();
        id
    }

    /// The results accepted so far, in order.
    pub fn results(&self) -> Vec<TaskResult> {
        self.inner.state().results.clone()
    }

    /// Waits until `n` results were accepted and returns them all.
    pub async fn wait_results(&self, n: usize) -> Vec<TaskResult> {
        let mut rx = self.inner.wake.subscribe();
        loop {
            {
                let st = self.inner.state();
                if st.results.len() >= n {
                    return st.results.clone();
                }
            }
            if rx.changed().await.is_err() {
                return self.results();
            }
        }
    }

    /// Every request received, in arrival order, injected failures included.
    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.server.requests()
    }

    /// `"<METHOD> <path>"` of every request, for order assertions.
    pub fn request_lines(&self) -> Vec<String> {
        self.requests()
            .iter()
            .map(|r| format!("{} {}", r.method, r.path))
            .collect()
    }

    /// The registrations accepted so far.
    pub fn registrations(&self) -> Vec<Registration> {
        self.inner.state().regs.clone()
    }

    /// The outputs uploaded with `PUT .../output`, by reference.
    pub fn outputs(&self) -> HashMap<String, Bytes> {
        self.inner.state().payloads.clone()
    }

    /// Makes the next request with `method` whose path ends in `path_suffix` answer `status`
    /// with the protocol's error body for that status, without touching any state.
    pub fn fail_next(&self, method: &str, path_suffix: &str, status: u16) {
        self.push_failure(method, path_suffix, status, None);
    }

    /// Like [`fail_next`](Self::fail_next), with the `Retry-After` seconds of the answer set to
    /// `retry_after` instead of the real orchestrator's.
    pub fn fail_next_after(&self, method: &str, path_suffix: &str, status: u16, retry_after: u64) {
        self.push_failure(method, path_suffix, status, Some(retry_after));
    }

    fn push_failure(&self, method: &str, suffix: &str, status: u16, retry_after: Option<u64>) {
        self.inner.state().failures.push(Failure {
            method: method.to_owned(),
            suffix: suffix.to_owned(),
            status,
            retry_after,
        });
    }

    /// Ends an assigned task as if its run had been cancelled: the next heartbeat that lists
    /// it answers with it in `stopTaskIds`.
    pub fn stop(&self, task_id: &str) {
        let mut st = self.inner.state();
        if let Some(t) = st.tasks.get_mut(task_id)
            && matches!(t.state, Phase::Assigned | Phase::Queued)
        {
            t.state = Phase::Cancelled;
            t.worker_id = None;
        }
        drop(st);
        self.inner.notify();
    }

    /// Makes every known worker id answer 404 `worker_not_found`, as after an orchestrator
    /// restart. Their assigned tasks go back to the queue.
    pub fn forget_workers(&self) {
        let mut st = self.inner.state();
        let ids: Vec<String> = st.workers.keys().cloned().collect();
        for id in ids {
            st.remove_worker(&id);
        }
        drop(st);
        self.inner.notify();
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Phase {
    Queued,
    Assigned,
    Succeeded,
    Failed,
    Cancelled,
}

struct TaskState {
    name: String,
    input: Bytes,
    by_ref: bool,
    max_attempts: u32,
    state: Phase,
    /// Counts assignments: the attempt a delivery reports is this value after it is assigned.
    attempt: u32,
    worker_id: Option<String>,
    not_before: Instant,
    priority: i32,
    /// What a delivery may take; `None` without a deadline.
    timeout: Option<Duration>,
    deadline_at: Option<Instant>,
    /// How often the task was handed to a worker.
    assignments: u32,
    meta: Meta,
}

struct Meta {
    traceparent: Option<String>,
    tracestate: Option<String>,
    run_id: Option<String>,
    namespace: Option<String>,
    pipeline: Option<String>,
    stage: Option<String>,
    stage_index: u32,
    batch_index: u32,
    batch_count: u32,
}

struct WorkerState {
    version: String,
    capacity: u32,
    tasks: Vec<String>,
    single: bool,
    draining: bool,
}

struct Failure {
    method: String,
    suffix: String,
    status: u16,
    retry_after: Option<u64>,
}

#[derive(Default)]
struct State {
    seq: u64,
    workers: HashMap<String, WorkerState>,
    tasks: HashMap<String, TaskState>,
    order: Vec<String>,
    regs: Vec<Registration>,
    results: Vec<TaskResult>,
    failures: Vec<Failure>,
    payloads: HashMap<String, Bytes>,
}

impl State {
    /// Forgets a worker and puts its assigned tasks back in the queue, giving the attempt back.
    fn remove_worker(&mut self, id: &str) {
        self.workers.remove(id);
        for t in self.tasks.values_mut() {
            if t.state == Phase::Assigned && t.worker_id.as_deref() == Some(id) {
                t.attempt = t.attempt.saturating_sub(1);
                t.state = Phase::Queued;
                t.worker_id = None;
            }
        }
    }

    /// Fails the assigned tasks whose deadline passed, as a retryable failure with message
    /// `timeout`. Called when a heartbeat, a poll or a result arrives.
    fn expire(&mut self) {
        let now = Instant::now();
        for t in self.tasks.values_mut() {
            if t.state == Phase::Assigned && t.deadline_at.is_some_and(|d| now > d) {
                let timeout = ResultBody {
                    status: "failed".to_owned(),
                    ..ResultBody::default()
                };
                settle(t, &timeout);
            }
        }
    }

    /// Assigns the queued tasks the worker may take, oldest first, up to its free capacity.
    /// Returns them and the earliest time a delayed matching task becomes due.
    fn claim(&mut self, worker_id: &str) -> (Vec<Value>, Option<Instant>) {
        let Some(ws) = self.workers.get(worker_id) else {
            return (Vec::new(), None);
        };
        let (capacity, names) = (ws.capacity, ws.tasks.clone());
        let mut assigned = self
            .tasks
            .values()
            .filter(|t| t.state == Phase::Assigned && t.worker_id.as_deref() == Some(worker_id))
            .count() as u32;
        let now = Instant::now();
        let mut claimed = Vec::new();
        let mut due: Option<Instant> = None;
        for id in &self.order {
            let Some(t) = self.tasks.get_mut(id) else {
                continue;
            };
            if t.state != Phase::Queued || !names.contains(&t.name) {
                continue;
            }
            if t.not_before > now {
                due = Some(due.map_or(t.not_before, |d| d.min(t.not_before)));
                continue;
            }
            if assigned >= capacity {
                break;
            }
            if let (true, Some(timeout)) = (t.assignments > 0, t.timeout) {
                t.deadline_at = Some(now + timeout); // every delivery gets its own deadline
            }
            t.state = Phase::Assigned;
            t.worker_id = Some(worker_id.to_owned());
            t.attempt += 1;
            t.assignments += 1;
            assigned += 1;
            claimed.push(assigned_task(id, t));
        }
        (claimed, due)
    }
}

fn assigned_task(id: &str, t: &TaskState) -> Value {
    let mut v = json!({
        "id": id,
        "name": t.name,
        "attempt": t.attempt,
        "maxAttempts": t.max_attempts,
        "priority": t.priority,
    });
    if t.by_ref {
        v["input"] = Value::Null;
        v["inputRef"] = json!(format!("tasks/{id}/input"));
    } else {
        v["input"] = serde_json::from_slice(&t.input).unwrap_or(Value::Null);
    }
    if let Some(at) = t.deadline_at {
        let left = at.saturating_duration_since(Instant::now());
        if let Ok(left) = jiff::SignedDuration::try_from(left) {
            v["deadline"] = json!(jiff::Timestamp::now() + left);
        }
    }
    let m = &t.meta;
    if let Some(tp) = &m.traceparent {
        v["traceparent"] = json!(tp);
    }
    if let Some(ts) = &m.tracestate {
        v["tracestate"] = json!(ts);
    }
    if let Some(run_id) = &m.run_id {
        v["runId"] = json!(run_id);
        v["namespace"] = json!(m.namespace);
        v["pipeline"] = json!(m.pipeline);
        v["stage"] = json!(m.stage.as_deref().unwrap_or(&t.name));
        v["stageIndex"] = json!(m.stage_index);
        v["batchIndex"] = json!(m.batch_index);
        v["batchCount"] = json!(m.batch_count);
    }
    v
}

fn uuid(n: u64) -> String {
    format!("00000000-0000-4000-8000-{n:012x}")
}

fn is_uuid(s: &str) -> bool {
    let groups: Vec<&str> = s.split('-').collect();
    let lens = [8, 4, 4, 4, 12];
    groups.len() == 5
        && groups.iter().zip(lens).all(|(g, n)| {
            g.len() == n
                && g.bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        })
}

struct Inner {
    cfg: Config,
    state: Mutex<State>,
    wake: watch::Sender<u64>,
}

fn error(status: u16, code: &str, message: &str) -> Response {
    Response::json(status, &json!({"code": code, "error": message}))
}

fn invalid(message: &str) -> Response {
    error(400, "invalid_request", message)
}

fn worker_not_found() -> Response {
    error(404, "worker_not_found", "worker not found")
}

fn not_assigned() -> Response {
    error(
        409,
        "task_not_assigned",
        "task is not assigned to this worker",
    )
}

/// The answer to an injected failure, with the code and `Retry-After` the real orchestrator uses.
fn failure_response(failure: &Failure, path: &str) -> Response {
    let mut resp = match failure.status {
        400 => error(400, "invalid_request", "invalid request"),
        401 => error(401, "unauthenticated", "unauthenticated"),
        403 => error(403, "forbidden", "forbidden"),
        404 if path.ends_with("/input") => error(404, "payload_not_found", "payload not found"),
        404 => worker_not_found(),
        409 => not_assigned(),
        413 => error(413, "payload_too_large", "payload too large"),
        429 => error(429, "rate_limited", "rate limited").header("retry-after", "1"),
        503 if path.ends_with("/poll") => {
            error(503, "shutting_down", "shutting down").header("retry-after", "1")
        }
        503 => error(503, "unavailable", "unavailable").header("retry-after", "5"),
        s => error(s, "internal", "internal error"),
    };
    if let Some(seconds) = failure.retry_after {
        resp.headers.retain(|(name, _)| *name != "retry-after");
        resp = resp.header("retry-after", seconds.to_string());
    }
    resp
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RegisterBody {
    #[serde(default)]
    name: String,
    #[serde(default)]
    tasks: Vec<String>,
    capacity: Option<i64>,
    #[serde(default)]
    lifecycle: String,
    protocol_versions: Option<Vec<String>>,
    scope: Option<ScopeBody>,
}

#[derive(Deserialize)]
struct ScopeBody {
    #[serde(default)]
    namespace: String,
    #[serde(default)]
    pipeline: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HeartbeatBody {
    active_task_ids: Option<Vec<String>>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct ResultBody {
    #[serde(default)]
    status: String,
    output: Option<Box<RawValue>>,
    output_ref: Option<String>,
    error: Option<ResultError>,
    retryable: Option<bool>,
    retry_after_seconds: Option<i64>,
    count_attempt: Option<bool>,
    pause_stage: Option<bool>,
}

#[derive(Deserialize)]
struct ResultError {
    #[serde(default)]
    message: String,
}

impl Inner {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn notify(&self) {
        self.wake.send_modify(|v| *v += 1);
    }

    fn injected_failure(&self, req: &RecordedRequest) -> Option<Failure> {
        let mut st = self.state();
        let i = st
            .failures
            .iter()
            .position(|f| f.method == req.method && req.path.ends_with(&f.suffix))?;
        Some(st.failures.remove(i))
    }

    async fn handle(&self, req: RecordedRequest) -> Response {
        if let Some(failure) = self.injected_failure(&req) {
            return failure_response(&failure, &req.path);
        }
        let path = req.path.trim_start_matches('/').to_owned();
        let segs: Vec<&str> = path.split('/').collect();
        match (req.method.as_str(), segs.as_slice()) {
            ("POST", ["v1", "workers"]) => self.register(&req),
            ("POST", ["v1", "workers", id, "heartbeat"]) => self.heartbeat(id, &req),
            ("POST", ["v1", "workers", id, "poll"]) => self.poll(id).await,
            ("POST", ["v1", "workers", id, "tasks", task, "result"]) => self.result(id, task, &req),
            ("POST", ["v1", "workers", id, "drain"]) => self.drain(id),
            ("GET", ["v1", "workers", id, "tasks", task, "input"]) => self.input(id, task),
            ("PUT", ["v1", "workers", id, "tasks", task, "output"]) => self.output(id, task, &req),
            ("DELETE", ["v1", "workers", id]) => self.deregister(id),
            _ => error(404, "not_found", "not found"),
        }
    }

    fn too_large(&self, req: &RecordedRequest) -> Option<Response> {
        (req.body.len() as u64 > self.cfg.max_inline)
            .then(|| error(413, "payload_too_large", "request body too large"))
    }

    fn negotiate(&self, offered: Option<&Vec<String>>) -> Result<String, String> {
        let mut supported = vec!["1.0"];
        if self.cfg.version == "1.1" {
            supported.push("1.1");
        }
        let Some(offered) = offered else {
            return Ok("1.0".to_owned());
        };
        offered
            .iter()
            .filter(|v| supported.contains(&v.as_str()))
            .max()
            .cloned()
            .ok_or_else(|| {
                format!(
                    "protocolVersions offers no supported version (supported: {})",
                    supported.join(", ")
                )
            })
    }

    fn register(&self, req: &RecordedRequest) -> Response {
        if let Some(r) = self.too_large(req) {
            return r;
        }
        let body: RegisterBody = match serde_json::from_slice(&req.body) {
            Ok(b) => b,
            Err(e) => return invalid(&format!("decode body: {e}")),
        };
        let capacity = body.capacity.unwrap_or(1);
        if body.name.is_empty() || body.name.len() > 253 {
            return invalid("name is required, 1 to 253 characters");
        }
        if body.tasks.is_empty() || body.tasks.len() > 64 {
            return invalid("tasks must list 1 to 64 task names");
        }
        if !(1..=1024).contains(&capacity) {
            return invalid("capacity must be between 1 and 1024");
        }
        if !matches!(body.lifecycle.as_str(), "" | "long-running" | "single-task") {
            return invalid("lifecycle must be long-running or single-task");
        }
        if body.lifecycle == "single-task" && capacity != 1 {
            return invalid("single-task workers need capacity 1");
        }
        if let Some(s) = &body.scope
            && (s.namespace.is_empty() || s.pipeline.is_empty())
        {
            return invalid("scope needs namespace and pipeline");
        }
        let mut seen = std::collections::HashSet::new();
        if !body
            .tasks
            .iter()
            .all(|n| valid_task_name(n) && seen.insert(n))
        {
            return invalid("tasks must be unique task names");
        }
        let selected = match self.negotiate(body.protocol_versions.as_ref()) {
            Ok(v) => v,
            Err(m) => return invalid(&m),
        };
        let capacity = capacity as u32;
        let mut st = self.state();
        st.seq += 1;
        let id = uuid(st.seq);
        st.workers.insert(
            id.clone(),
            WorkerState {
                version: selected.clone(),
                capacity,
                tasks: body.tasks.clone(),
                single: body.lifecycle == "single-task",
                draining: false,
            },
        );
        st.regs.push(Registration {
            name: body.name,
            tasks: body.tasks,
            capacity,
            lifecycle: if body.lifecycle.is_empty() {
                "long-running".to_owned()
            } else {
                body.lifecycle
            },
            protocol_versions: body.protocol_versions,
            scope: body.scope.map(|s| (s.namespace, s.pipeline)),
            worker_id: id.clone(),
        });
        drop(st);
        self.notify();
        let mut resp = json!({
            "workerId": id,
            "heartbeatIntervalSeconds": self.cfg.heartbeat,
            "workerTimeoutSeconds": self.cfg.worker_timeout,
            "pollTimeoutSeconds": self.cfg.poll,
            "maxInlineBytes": self.cfg.max_inline,
            "maxPayloadBytes": self.cfg.max_payload,
        });
        if !self.cfg.version.is_empty() {
            let features: Vec<&String> = if selected == "1.1" {
                self.cfg.features.iter().collect()
            } else {
                Vec::new()
            };
            resp["protocolVersion"] = json!(selected);
            resp["features"] = json!(features);
        }
        Response::json(201, &resp)
    }

    fn heartbeat(&self, id: &str, req: &RecordedRequest) -> Response {
        if let Some(r) = self.too_large(req) {
            return r;
        }
        let mut st = self.state();
        st.expire();
        let Some(ws) = st.workers.get(id) else {
            return worker_not_found();
        };
        let active = match serde_json::from_slice::<HeartbeatBody>(&req.body) {
            Ok(HeartbeatBody {
                active_task_ids: Some(ids),
            }) => ids,
            _ => return invalid("activeTaskIds is required"),
        };
        if !active.iter().all(|i| is_uuid(i)) {
            return invalid("activeTaskIds entries must be UUIDs");
        }
        if ws.version != "1.1" {
            return Response::empty(204);
        }
        let stop: Vec<&String> = active
            .iter()
            .filter(|tid| {
                !st.tasks.get(*tid).is_some_and(|t| {
                    t.state == Phase::Assigned && t.worker_id.as_deref() == Some(id)
                })
            })
            .collect();
        Response::json(200, &json!({ "stopTaskIds": stop }))
    }

    async fn poll(&self, id: &str) -> Response {
        let hold = sleep(Duration::from_secs(self.cfg.poll));
        tokio::pin!(hold);
        let mut rx = self.wake.subscribe();
        loop {
            let due = {
                let mut st = self.state();
                match st.workers.get(id) {
                    None => return worker_not_found(),
                    Some(ws) if ws.draining => return Response::json(200, &json!({"tasks": []})),
                    Some(_) => {}
                }
                st.expire();
                let (claimed, due) = st.claim(id);
                if !claimed.is_empty() {
                    return Response::json(200, &json!({ "tasks": claimed }));
                }
                due
            };
            tokio::select! {
                _ = rx.changed() => {}
                () = &mut hold => return Response::json(200, &json!({"tasks": []})),
                () = async { match due { Some(d) => sleep_until(d).await, None => std::future::pending().await } } => {}
            }
        }
    }

    fn result(&self, id: &str, task_id: &str, req: &RecordedRequest) -> Response {
        if let Some(r) = self.too_large(req) {
            return r;
        }
        let mut st = self.state();
        st.expire();
        let Some(ws_single) = st.workers.get(id).map(|w| w.single) else {
            return not_assigned();
        };
        let assigned = st
            .tasks
            .get(task_id)
            .is_some_and(|t| t.state == Phase::Assigned && t.worker_id.as_deref() == Some(id));
        if !assigned {
            return not_assigned();
        }
        let body: ResultBody = match serde_json::from_slice(&req.body) {
            Ok(b) => b,
            Err(e) => return invalid(&format!("decode body: {e}")),
        };
        let mut message = body
            .error
            .as_ref()
            .map(|e| e.message.clone())
            .unwrap_or_default();
        let mut output = body
            .output
            .as_ref()
            .and_then(|o| serde_json::from_str::<Value>(o.get()).ok());
        if let Some(r) = &body.output_ref {
            if *r != format!("tasks/{task_id}/output") {
                return invalid("outputRef does not belong to this task");
            }
            if body.output.is_some() {
                return invalid("output and outputRef are mutually exclusive");
            }
            output = st
                .payloads
                .get(r)
                .and_then(|p| serde_json::from_slice(p).ok());
        }
        match body.status.as_str() {
            "succeeded" => {
                output.get_or_insert(Value::Null);
            }
            "failed" if message.is_empty() => return invalid("failed requires error.message"),
            "failed" => {}
            "retry" => {
                if body
                    .retry_after_seconds
                    .is_some_and(|s| !(0..=86400).contains(&s))
                {
                    return invalid("retryAfterSeconds must be between 0 and 86400");
                }
                if message.is_empty() {
                    message = "retry requested".to_owned();
                }
            }
            _ => return invalid("status must be succeeded, failed or retry"),
        }
        let name = {
            let Some(t) = st.tasks.get_mut(task_id) else {
                return not_assigned();
            };
            settle(t, &body);
            t.name.clone()
        };
        st.results.push(TaskResult {
            worker_id: id.to_owned(),
            task_id: task_id.to_owned(),
            task_name: name,
            status: body.status.clone(),
            output,
            output_ref: body.output_ref.clone(),
            error: (!message.is_empty()).then_some(message),
            retryable: body.retryable,
            retry_after_seconds: body.retry_after_seconds,
            count_attempt: body.count_attempt,
            pause_stage: body.pause_stage.unwrap_or(false),
            body: serde_json::from_slice(&req.body).unwrap_or(Value::Null),
        });
        if ws_single {
            st.remove_worker(id);
        }
        drop(st);
        self.notify();
        Response::empty(204)
    }

    fn drain(&self, id: &str) -> Response {
        let mut st = self.state();
        let Some(ws) = st.workers.get_mut(id) else {
            return worker_not_found();
        };
        ws.draining = true;
        drop(st);
        self.notify();
        Response::empty(204)
    }

    /// The task when it is assigned to the worker; otherwise the error answer.
    fn assigned_to<'a>(st: &'a State, id: &str, task_id: &str) -> Result<&'a TaskState, Response> {
        if !st.workers.contains_key(id) {
            return Err(worker_not_found());
        }
        st.tasks
            .get(task_id)
            .filter(|t| t.state == Phase::Assigned && t.worker_id.as_deref() == Some(id))
            .ok_or_else(not_assigned)
    }

    fn input(&self, id: &str, task_id: &str) -> Response {
        let st = self.state();
        let t = match Self::assigned_to(&st, id, task_id) {
            Ok(t) => t,
            Err(r) => return r,
        };
        if !t.by_ref {
            return error(
                404,
                "payload_not_found",
                "task input is not stored by reference",
            );
        }
        Response::raw(200, t.input.clone())
    }

    fn output(&self, id: &str, task_id: &str, req: &RecordedRequest) -> Response {
        let mut st = self.state();
        if let Err(r) = Self::assigned_to(&st, id, task_id) {
            return r;
        }
        if req.header("content-length").is_none() {
            return invalid("Content-Length is required");
        }
        if self.cfg.max_payload == 0 || req.body.len() as u64 > self.cfg.max_payload {
            return error(413, "payload_too_large", "output too large");
        }
        let key = format!("tasks/{task_id}/output");
        st.payloads.insert(key.clone(), req.body.clone());
        Response::json(201, &json!({ "outputRef": key }))
    }

    fn deregister(&self, id: &str) -> Response {
        let mut st = self.state();
        if st.workers.contains_key(id) {
            st.remove_worker(id);
            drop(st);
            self.notify();
        }
        Response::empty(204)
    }
}

/// Moves the task to the state its accepted result implies.
fn settle(t: &mut TaskState, body: &ResultBody) {
    t.worker_id = None;
    let requeue = |t: &mut TaskState, after: i64| {
        t.state = Phase::Queued;
        t.not_before = Instant::now() + Duration::from_secs(after.max(0) as u64);
    };
    match body.status.as_str() {
        "succeeded" => t.state = Phase::Succeeded,
        "failed" => {
            let retryable = body.retryable.unwrap_or(true);
            if retryable && t.attempt < t.max_attempts {
                requeue(t, 0);
            } else {
                t.state = Phase::Failed;
            }
        }
        _ => {
            let after = body.retry_after_seconds.unwrap_or(0);
            let counted = body.count_attempt.unwrap_or(true);
            if !counted {
                t.attempt = t.attempt.saturating_sub(1);
                requeue(t, after);
            } else if t.attempt < t.max_attempts {
                requeue(t, after);
            } else {
                t.state = Phase::Failed;
            }
        }
    }
}

fn valid_task_name(n: &str) -> bool {
    let b = n.as_bytes();
    !b.is_empty()
        && b.len() <= 63
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
        && b[0] != b'-'
        && b[b.len() - 1] != b'-'
}
