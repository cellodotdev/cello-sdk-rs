//! One registration of a worker: register, heartbeat, poll and run handlers until shutdown,
//! loss of the session or a fatal answer.

use std::collections::{HashMap, HashSet};
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use reqwest::Method;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinHandle, JoinSet};
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, timeout, timeout_at};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, info, info_span, warn};

use super::context::TASK_CONTEXT;
use super::handler::{PanicError, panic_message};
use super::observe::Next;
use super::outcome::{self, FEATURE_RESULT_RETRY, FEATURE_STAGE_PAUSE, NonRetryable};
use super::result::ResultBody;
use super::{
    CancelReason, Error, ErrorKind, Lifecycle, Pool, ResultStatus, RetryPolicy, Shared,
    TaskContext, TaskStatus,
};
use crate::BoxError;
use crate::protocol::{
    AssignedTask, HeartbeatRequest, HeartbeatResponse, OutputRefResponse, PROTOCOL_VERSIONS,
    PollResponse, RegisterRequest, RegisterResponse, ScopeWire,
};
use crate::transport::{StatusError, TransportError};

/// How long a handler gets to return after its context is cancelled before it is aborted.
const CANCEL_GRACE: Duration = Duration::from_secs(2);
const FEATURE_STOP_LIST: &str = "stop-list";
const FEATURE_DRAIN: &str = "drain";
/// The timeout of the drain and deregister requests of a shutdown.
const SHUTDOWN_CALL_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_HEARTBEAT: Duration = Duration::from_secs(10);
const DEFAULT_POLL_TIMEOUT: Duration = Duration::from_secs(20);
const DEFAULT_MAX_INLINE_BYTES: u64 = 1 << 20;
/// What a 503 waits when it carries no `Retry-After`.
const SHUTTING_DOWN_WAIT: Duration = Duration::from_secs(1);
const UNAVAILABLE_WAIT: Duration = Duration::from_secs(5);

/// How a pool ended without an error.
pub(crate) enum PoolEnd {
    Shutdown,
    /// A single-task worker's result was accepted.
    Reported(ResultStatus),
}

/// Registers, serves and registers again after a lost session, until `stop` is cancelled or
/// the orchestrator ends the worker for good. A single-task worker registers once.
pub(crate) async fn run_pool(
    shared: Arc<Shared>,
    pool: Pool,
    stop: CancellationToken,
) -> Result<PoolEnd, Error> {
    let single = shared.cfg.lifecycle == Lifecycle::SingleTask;
    let shut_down = || {
        if single {
            Err(Error::new(
                ErrorKind::Shutdown,
                "run: single-task worker shut down before its task was reported",
            ))
        } else {
            Ok(PoolEnd::Shutdown)
        }
    };
    loop {
        let Some(reg) = register(&shared, &pool, &stop).await? else {
            return shut_down();
        };
        match run_session(&shared, &pool, reg, &stop).await {
            SessionEnd::Shutdown => return shut_down(),
            SessionEnd::Finished(Finished::Reported(status)) => {
                return Ok(PoolEnd::Reported(status));
            }
            SessionEnd::Finished(Finished::Dropped) => {
                return Err(Error::new(
                    ErrorKind::Rejected,
                    "result: the orchestrator did not take the result of the single task",
                ));
            }
            SessionEnd::Lost if single => {
                return Err(Error::new(
                    ErrorKind::SessionLost,
                    "session: the orchestrator forgot the worker, and a single-task worker does not register again",
                ));
            }
            SessionEnd::Lost => {
                warn!("worker session lost; registering again");
            }
            SessionEnd::Fatal(err) => return Err(err),
        }
    }
}

enum SessionEnd {
    Shutdown,
    Lost,
    Fatal(Error),
    /// A single-task worker's task is over.
    Finished(Finished),
}

/// How the task of a single-task worker ended.
#[derive(Clone, Copy)]
enum Finished {
    Reported(ResultStatus),
    /// The orchestrator refused the result, or it could not be delivered.
    Dropped,
}

/// Registers with backoff. `None`: `stop` was cancelled first.
async fn register(
    shared: &Shared,
    pool: &Pool,
    stop: &CancellationToken,
) -> Result<Option<RegisterResponse>, Error> {
    let request = RegisterRequest {
        name: &shared.cfg.name,
        tasks: &pool.tasks,
        capacity: pool.capacity,
        lifecycle: shared.cfg.lifecycle.as_str(),
        scope: pool.scope.as_ref().map(|s| ScopeWire {
            namespace: &s.namespace,
            pipeline: &s.pipeline,
        }),
        protocol_versions: PROTOCOL_VERSIONS,
    };
    let body = serde_json::to_vec(&request).map_err(|e| {
        Error::new(
            ErrorKind::Protocol,
            format!("register: encode request: {e}"),
        )
    })?;
    let body = Bytes::from(body);
    let backoff = &shared.cfg.register_backoff;
    let mut delay = backoff.initial;
    loop {
        let call = shared.transport.call(
            Method::POST,
            "/v1/workers",
            shared.cfg.request_timeout,
            Some(body.clone()),
        );
        let result = tokio::select! {
            biased;
            () = stop.cancelled() => return Ok(None),
            r = call => r,
        };
        let err = match result {
            Ok(bytes) => return decode_register(&bytes).map(Some),
            Err(err) => err,
        };
        if !err.is_transient() {
            return Err(Error::from_transport("register", &err));
        }
        let wait = err.unavailable_wait(delay);
        warn!(error = %err, delay = ?wait, "register failed; retrying");
        if !sleep_or_cancel(wait, stop).await {
            return Ok(None);
        }
        delay = (delay * 2).min(backoff.max);
    }
}

fn decode_register(bytes: &[u8]) -> Result<RegisterResponse, Error> {
    serde_json::from_slice(bytes).map_err(|e| {
        Error::new(
            ErrorKind::Protocol,
            format!("register: response does not decode: {e}"),
        )
    })
}

/// Why a session ended other than a shutdown.
enum Ended {
    Lost,
    Fatal(Error),
}

/// A registered worker: its id, the limits the orchestrator reported and the tasks it holds.
struct Session {
    shared: Arc<Shared>,
    id: String,
    max_inline: usize,
    max_payload: u64,
    features: HashSet<String>,
    /// Cancelled when the session ends; every task's token is a child of it.
    token: CancellationToken,
    permits: Arc<Semaphore>,
    active: Mutex<HashMap<String, Arc<ActiveTask>>>,
    ended: Mutex<Option<Ended>>,
    /// How the task of a single-task worker ended; set once.
    finished: Mutex<Option<Finished>>,
    /// Cancelled when `finished` is set, to stop polling.
    done: CancellationToken,
}

/// A task between receipt and report.
struct ActiveTask {
    /// A child of the session's token; cancelled with a reason.
    cancel: CancellationToken,
    reason: Arc<OnceLock<CancelReason>>,
    /// Cancelled when the stop list names the task.
    stopped: CancellationToken,
}

impl ActiveTask {
    /// Cancels the task. Only the first reason counts.
    fn cancel_with(&self, reason: CancelReason) {
        let _ = self.reason.set(reason);
        self.cancel.cancel();
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Session {
    fn start(&self, id: &str) -> Arc<ActiveTask> {
        let entry = Arc::new(ActiveTask {
            cancel: self.token.child_token(),
            reason: Arc::new(OnceLock::new()),
            stopped: CancellationToken::new(),
        });
        // A task can be assigned to this worker again while its first delivery is still held:
        // the new delivery replaces the old one, which is told to stop.
        if let Some(old) = lock(&self.active).insert(id.to_owned(), entry.clone()) {
            old.cancel_with(CancelReason::Stopped);
            old.stopped.cancel();
        }
        entry
    }

    /// Removes the task from the active set, unless a newer delivery replaced it.
    fn finish(&self, id: &str, entry: &Arc<ActiveTask>) {
        let mut active = lock(&self.active);
        if active.get(id).is_some_and(|e| Arc::ptr_eq(e, entry)) {
            active.remove(id);
        }
    }

    /// The tasks that are active now, for a heartbeat.
    fn active_snapshot(&self) -> Vec<(String, Arc<ActiveTask>)> {
        lock(&self.active)
            .iter()
            .map(|(id, entry)| (id.clone(), entry.clone()))
            .collect()
    }

    /// Cancels the session's token and with it every task, each with `reason`.
    fn cancel_all(&self, reason: CancelReason) {
        for entry in lock(&self.active).values() {
            let _ = entry.reason.set(reason);
        }
        self.token.cancel();
    }

    /// Acts on a stop list: the tasks the orchestrator no longer assigns to this worker are
    /// cancelled, their results dropped and their ids removed from the active set. It acts only
    /// on the deliveries the heartbeat reported (`sent`): a stop list computed before a task was
    /// assigned again must not cancel the new delivery.
    fn stop(&self, stop_ids: &[String], sent: &[(String, Arc<ActiveTask>)]) {
        for id in stop_ids {
            let Some((_, entry)) = sent.iter().find(|(sent_id, _)| sent_id == id) else {
                continue;
            };
            {
                let mut active = lock(&self.active);
                if active.get(id).is_some_and(|e| Arc::ptr_eq(e, entry)) {
                    active.remove(id);
                }
            }
            entry.cancel_with(CancelReason::Stopped);
            entry.stopped.cancel();
            info!(task_id = %id, reason = "stopped", "task released");
        }
    }

    /// Records how the task of a single-task worker ended. The orchestrator removes such a
    /// worker when it takes the result, so nothing is polled or deregistered after this.
    fn finish_single(&self, how: Finished) {
        if self.shared.cfg.lifecycle == Lifecycle::SingleTask {
            lock(&self.finished).get_or_insert(how);
            self.done.cancel();
        }
    }

    /// Ends the session for a reason the orchestrator imposed. Only the first reason counts.
    fn end(&self, reason: Ended) {
        lock(&self.ended).get_or_insert(reason);
        self.cancel_all(CancelReason::SessionLost);
    }

    /// Ends the session when the orchestrator refused the credentials (401, 403) or they could
    /// not be read: retrying cannot help. Reports whether the session ended.
    fn refused(&self, op: &str, err: &TransportError) -> bool {
        let refused = matches!(
            err,
            TransportError::Credentials(_)
                | TransportError::Status(StatusError {
                    status: 401 | 403,
                    ..
                })
        );
        if refused {
            warn!(error = %err, "{op} refused; ending the session");
            self.end(Ended::Fatal(Error::from_transport(op, err)));
        }
        refused
    }

    /// Handles the answers that end a session: 404 is a lost session, 401, 403 and
    /// credential errors are fatal. Reports whether the session ended.
    fn ends_session(&self, op: &str, err: &TransportError) -> bool {
        if err.status() == Some(404) {
            self.end(Ended::Lost);
            return true;
        }
        self.refused(op, err)
    }
}

async fn run_session(
    shared: &Arc<Shared>,
    pool: &Pool,
    reg: RegisterResponse,
    stop: &CancellationToken,
) -> SessionEnd {
    let seconds = |s: u64, default: Duration| {
        if s == 0 {
            default
        } else {
            Duration::from_secs(s)
        }
    };
    let max_inline = if reg.max_inline_bytes == 0 {
        DEFAULT_MAX_INLINE_BYTES
    } else {
        reg.max_inline_bytes
    };
    let session = Arc::new(Session {
        shared: shared.clone(),
        id: reg.worker_id.clone(),
        max_inline: usize::try_from(max_inline).unwrap_or(usize::MAX),
        max_payload: reg.max_payload_bytes,
        features: reg.features.iter().cloned().collect(),
        token: CancellationToken::new(),
        permits: Arc::new(Semaphore::new(pool.capacity as usize)),
        active: Mutex::new(HashMap::new()),
        ended: Mutex::new(None),
        finished: Mutex::new(None),
        done: CancellationToken::new(),
    });
    info!(
        worker_id = %session.id,
        tasks = ?pool.tasks,
        capacity = pool.capacity,
        protocol_version = reg.protocol_version.as_deref().unwrap_or("1.0"),
        "registered"
    );

    let heartbeat = AbortOnDrop(tokio::spawn(heartbeat_loop(
        session.clone(),
        seconds(reg.heartbeat_interval_seconds, DEFAULT_HEARTBEAT),
    )));
    let mut tasks = JoinSet::new();
    poll_loop(
        &session,
        &mut tasks,
        stop,
        seconds(reg.poll_timeout_seconds, DEFAULT_POLL_TIMEOUT),
    )
    .await;

    // The result of a single-task worker comes first: the orchestrator removes the worker when it
    // takes the result, so a heartbeat in flight then can see a 404 that is not a loss.
    let finished = lock(&session.finished).take();
    if let Some(finished) = finished {
        while tasks.join_next().await.is_some() {}
        drop(heartbeat);
        session.token.cancel();
        return SessionEnd::Finished(finished);
    }
    let ended = lock(&session.ended).take();
    match ended {
        // The orchestrator ended the session: the handlers were cancelled, give them a moment
        // to return. The orchestrator already forgot the worker, so there is nothing to drain.
        Some(ended) => {
            while tasks.join_next().await.is_some() {}
            drop(heartbeat);
            match ended {
                Ended::Lost => SessionEnd::Lost,
                Ended::Fatal(err) => SessionEnd::Fatal(err),
            }
        }
        None => {
            shut_down(&session, &mut tasks, heartbeat).await;
            match lock(&session.finished).take() {
                Some(finished) => SessionEnd::Finished(finished),
                None => SessionEnd::Shutdown,
            }
        }
    }
}

/// The graceful shutdown of a session: drain, wait for the handlers, cancel the ones that
/// outlive the drain timeout, deregister. Heartbeats continue until the handlers are done.
async fn shut_down(s: &Arc<Session>, tasks: &mut JoinSet<()>, heartbeat: AbortOnDrop<()>) {
    // The drain budget covers the drain request too.
    let drain_by = Instant::now() + s.shared.cfg.drain_timeout;
    info!(worker_id = %s.id, active_tasks = lock(&s.active).len(), "draining");
    drain(s).await;

    let finished = timeout_at(drain_by, async {
        while tasks.join_next().await.is_some() {}
    })
    .await;
    if finished.is_err() {
        warn!(
            worker_id = %s.id,
            timeout = ?s.shared.cfg.drain_timeout,
            "drain timeout; cancelling handlers"
        );
        s.cancel_all(CancelReason::Shutdown);
        while tasks.join_next().await.is_some() {}
    }
    info!(worker_id = %s.id, "drained");
    drop(heartbeat);
    s.token.cancel();
    // A single-task worker whose result was accepted is gone already.
    if lock(&s.finished).is_none() {
        deregister(s).await;
    }
}

/// Tells an orchestrator that offers the drain feature to assign this worker no more tasks.
/// Best effort: the worker has stopped polling anyway.
async fn drain(s: &Session) {
    if !s.features.contains(FEATURE_DRAIN) {
        return;
    }
    let path = format!("/v1/workers/{}/drain", s.id);
    if let Err(error) = s
        .shared
        .transport
        .call(Method::POST, &path, SHUTDOWN_CALL_TIMEOUT, None)
        .await
    {
        warn!(worker_id = %s.id, %error, "drain failed");
    }
}

/// Removes the worker. The orchestrator gives the tasks still assigned back to the queue.
async fn deregister(s: &Session) {
    let path = format!("/v1/workers/{}", s.id);
    match s
        .shared
        .transport
        .call(Method::DELETE, &path, SHUTDOWN_CALL_TIMEOUT, None)
        .await
    {
        Ok(_) => info!(worker_id = %s.id, "deregistered"),
        Err(error) => warn!(worker_id = %s.id, %error, "deregister failed"),
    }
}

/// Polls while capacity is free and starts a supervisor for every task received.
async fn poll_loop(
    s: &Arc<Session>,
    tasks: &mut JoinSet<()>,
    stop: &CancellationToken,
    poll_timeout: Duration,
) {
    let path = format!("/v1/workers/{}/poll", s.id);
    let backoff = &s.shared.cfg.register_backoff;
    let timeout = poll_timeout + s.shared.cfg.poll_timeout_margin;
    let mut delay = backoff.initial;
    loop {
        while tasks.try_join_next().is_some() {}
        // Holding one permit while polling means the orchestrator is only asked when capacity is free.
        let permit = tokio::select! {
            biased;
            () = stop.cancelled() => return,
            () = s.token.cancelled() => return,
            () = s.done.cancelled() => return,
            p = s.permits.clone().acquire_owned() => match p {
                Ok(p) => p,
                Err(_) => return,
            },
        };
        let result = tokio::select! {
            biased;
            () = stop.cancelled() => return,
            () = s.token.cancelled() => return,
            () = s.done.cancelled() => return,
            r = s.shared.transport.call(Method::POST, &path, timeout, None) => r,
        };
        let wait = match result {
            Ok(bytes) => match serde_json::from_slice::<PollResponse>(&bytes) {
                Ok(resp) => {
                    delay = backoff.initial;
                    start_tasks(s, tasks, resp.tasks, permit);
                    continue;
                }
                Err(e) => {
                    warn!(error = %e, "poll response does not decode");
                    next_delay(&mut delay, backoff.max)
                }
            },
            Err(err) if s.ends_session("poll", &err) => return,
            // Neither answer is a failure of the worker: the session is kept.
            Err(err) if err.is_unavailable() => {
                let default = if err.code() == Some("shutting_down") {
                    SHUTTING_DOWN_WAIT
                } else {
                    UNAVAILABLE_WAIT
                };
                err.unavailable_wait(default)
            }
            Err(err) => {
                warn!(error = %err, "poll failed");
                next_delay(&mut delay, backoff.max)
            }
        };
        drop(permit);
        tokio::select! {
            biased;
            () = stop.cancelled() => return,
            () = s.token.cancelled() => return,
            () = s.done.cancelled() => return,
            () = sleep(wait) => {}
        }
    }
}

/// The delay to wait now; the next one doubles up to `max`.
fn next_delay(delay: &mut Duration, max: Duration) -> Duration {
    let now = *delay;
    *delay = (*delay * 2).min(max);
    now
}

/// The poll permit belongs to the first task. The orchestrator assigns within the capacity it
/// counts as free, so a further task normally finds a permit at once; if not, its supervisor
/// waits for one while the task stays active and heartbeated.
fn start_tasks(
    s: &Arc<Session>,
    tasks: &mut JoinSet<()>,
    assigned: Vec<AssignedTask>,
    permit: OwnedSemaphorePermit,
) {
    let mut first = Some(permit);
    for task in assigned {
        let span = info_span!(
            "task",
            worker_id = %s.id,
            task_id = %task.id,
            task_name = %task.name,
            attempt = task.attempt,
            run_id = task.run_id.as_deref(),
            pipeline = task.pipeline.as_deref(),
            stage = task.stage.as_deref(),
        );
        span.in_scope(|| info!("task claimed"));
        let entry = s.start(&task.id);
        tasks.spawn(run_task(s.clone(), entry, task, first.take()).instrument(span));
    }
}

async fn heartbeat_loop(s: Arc<Session>, period: Duration) {
    let path = format!("/v1/workers/{}/heartbeat", s.id);
    let mut ticker = interval(period);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticker.tick().await; // the first tick is immediate
    loop {
        tokio::select! {
            () = s.token.cancelled() => return,
            _ = ticker.tick() => {}
        }
        let sent = s.active_snapshot();
        let ids: Vec<String> = sent.iter().map(|(id, _)| id.clone()).collect();
        let body = match serde_json::to_vec(&HeartbeatRequest {
            active_task_ids: &ids,
        }) {
            Ok(b) => Bytes::from(b),
            Err(e) => {
                warn!(error = %e, "heartbeat does not encode");
                continue;
            }
        };
        let call = s.shared.transport.call(
            Method::POST,
            &path,
            s.shared.cfg.request_timeout,
            Some(body),
        );
        let result = tokio::select! {
            () = s.token.cancelled() => return,
            r = call => r,
        };
        // Both 204 (protocol 1.0, no stop list) and 200 (1.1) are accepted.
        let err = match result {
            Ok(bytes) => {
                if !bytes.is_empty() {
                    match serde_json::from_slice::<HeartbeatResponse>(&bytes) {
                        Ok(resp) => s.stop(&resp.stop_task_ids, &sent),
                        Err(e) => warn!(error = %e, "heartbeat response does not decode"),
                    }
                }
                continue;
            }
            Err(err) => err,
        };
        if s.ends_session("heartbeat", &err) {
            return;
        }
        if err.is_unavailable() {
            let default = if err.code() == Some("shutting_down") {
                SHUTTING_DOWN_WAIT
            } else {
                UNAVAILABLE_WAIT
            };
            let wait = err.unavailable_wait(default);
            if !sleep_or_cancel(wait, &s.token).await {
                return;
            }
        } else {
            warn!(error = %err, "heartbeat failed");
        }
    }
}

/// Runs one task from receipt to report and releases its permit and active entry.
async fn run_task(
    s: Arc<Session>,
    entry: Arc<ActiveTask>,
    mut task: AssignedTask,
    permit: Option<OwnedSemaphorePermit>,
) {
    let _permit = match permit {
        Some(p) => p,
        None => {
            let acquired = tokio::select! {
                p = s.permits.clone().acquire_owned() => p.ok(),
                () = entry.cancel.cancelled() => None,
            };
            match acquired {
                Some(p) => p,
                None => {
                    s.finish(&task.id, &entry);
                    return;
                }
            }
        }
    };
    let observe = &s.shared.observe;
    let started = Instant::now();
    observe.metrics.task_started(&task.name);
    let ctx = TaskContext::new(&s.id, &task, entry.cancel.clone(), entry.reason.clone());
    let status = match execute(&s, &entry, &mut task, &ctx).await {
        // The stop list can name the task while its handler finishes: the result is dropped.
        Some(outcome) if !entry.stopped.is_cancelled() => report(&s, &ctx, outcome).await,
        Some(_) => TaskStatus::Dropped,
        None => {
            log_released(&entry);
            hold_after_deadline(&s, &entry).await;
            TaskStatus::Dropped
        }
    };
    observe
        .metrics
        .task_finished(&task.name, status, started.elapsed());
    s.finish(&task.id, &entry);
}

/// Logs why a cancelled task is released. A stop list logs its own release; a task whose input
/// is gone logged it already.
fn log_released(entry: &ActiveTask) {
    let reason = match entry.reason.get() {
        Some(CancelReason::DeadlineExceeded) => "deadline_exceeded",
        Some(CancelReason::SessionLost) => "session_lost",
        Some(CancelReason::Shutdown) => "shutdown",
        Some(CancelReason::Stopped) | None => return,
    };
    info!(reason, "task released");
}

/// What the handler produced; `None` when nothing is owed: the task was cancelled or dropped.
async fn execute(
    s: &Session,
    entry: &ActiveTask,
    task: &mut AssignedTask,
    ctx: &TaskContext,
) -> Option<Result<Bytes, BoxError>> {
    let cancel = &entry.cancel;
    let input = if task.input_ref.is_some() {
        match fetch_input(s, cancel, task).await {
            Fetch::Input(bytes) => bytes,
            Fetch::Gone | Fetch::Cancelled => return None,
            Fetch::Failed(message) => return Some(Err(message.into())),
        }
    } else {
        match task.input.take() {
            Some(raw) => Bytes::copy_from_slice(raw.get().as_bytes()),
            None => Bytes::from_static(b"null"),
        }
    };
    let Some(handler) = s.shared.handlers.get(&task.name).cloned() else {
        return Some(Err(format!("no handler for task {}", task.name).into()));
    };

    let until_deadline = task.deadline.map(remaining);
    // The chain runs inside its own tokio task, so a panic anywhere in it is caught.
    let scope = ctx.clone();
    let next = Next::new(
        ctx.clone(),
        input,
        s.shared.observe.interceptors.clone(),
        handler,
    );
    let mut join = AbortOnDrop(tokio::spawn(
        TASK_CONTEXT.scope(scope, async move { next.run().await }),
    ));
    let mut deadline = pin!(async {
        match until_deadline {
            Some(d) => sleep(d).await,
            None => std::future::pending().await,
        }
    });
    tokio::select! {
        r = &mut join.0 => return joined(r),
        () = &mut deadline => entry.cancel_with(CancelReason::DeadlineExceeded),
        () = cancel.cancelled() => {}
    }
    // The handler gets a moment to notice and return; one that ignores its context is aborted so
    // that its slot is free again.
    // Nothing is reported for a cancelled task, whatever the reason. After its deadline the
    // orchestrator times the delivery out itself, with its own message; a result would race that
    // sweep (and win it, if the sweep has not run yet).
    if timeout(CANCEL_GRACE, &mut join.0).await.is_err() {
        join.0.abort();
    }
    None
}

/// How long until `deadline`; zero when it has passed.
fn remaining(deadline: jiff::Timestamp) -> Duration {
    Duration::try_from(deadline.duration_since(jiff::Timestamp::now())).unwrap_or(Duration::ZERO)
}

/// A task that ran past its deadline stays active, and keeps its slot, until the stop list
/// names it, so that the heartbeats keep saying the delivery was not lost. The orchestrator
/// times the delivery out itself; a result would race that with a 409. Without the stop-list
/// feature the task is released at once.
async fn hold_after_deadline(s: &Session, entry: &ActiveTask) {
    if entry.reason.get() != Some(&CancelReason::DeadlineExceeded)
        || !s.features.contains(FEATURE_STOP_LIST)
    {
        return;
    }
    tokio::select! {
        () = entry.stopped.cancelled() => {}
        () = s.token.cancelled() => {}
    }
}

fn joined(r: Result<Result<Bytes, BoxError>, JoinError>) -> Option<Result<Bytes, BoxError>> {
    match r {
        Ok(result) => Some(result),
        Err(e) if e.is_panic() => Some(Err(PanicError::new(panic_message(e.into_panic())).into())),
        Err(_) => None,
    }
}

enum Fetch {
    Input(Bytes),
    /// The orchestrator no longer assigns the task here, or its input object is gone.
    Gone,
    Cancelled,
    Failed(String),
}

async fn fetch_input(s: &Session, cancel: &CancellationToken, task: &AssignedTask) -> Fetch {
    let path = format!("/v1/workers/{}/tasks/{}/input", s.id, task.id);
    let result = retry_transient(cancel, s.shared.cfg.result_retry, || {
        s.shared
            .transport
            .call(Method::GET, &path, s.shared.cfg.request_timeout, None)
    })
    .await;
    match result {
        None => Fetch::Cancelled,
        Some(Ok(bytes)) => Fetch::Input(bytes),
        Some(Err(err)) if matches!(err.status(), Some(404 | 409)) => {
            info!(task_id = %task.id, reason = "input_gone", "task released");
            Fetch::Gone
        }
        Some(Err(err)) if s.refused("fetch input", &err) => Fetch::Cancelled,
        Some(Err(err)) => Fetch::Failed(format!("fetch input: {err}")),
    }
}

/// A result body, and the error that made it a failure, for the failure hook.
struct Prepared {
    body: ResultBody,
    failure: Option<BoxError>,
}

/// Sends the result, retrying network errors and 5xx. A 409 or any other 4xx drops it. Returns
/// how the task ended.
async fn report(s: &Session, ctx: &TaskContext, outcome: Result<Bytes, BoxError>) -> TaskStatus {
    let Prepared { body, failure } = match outcome {
        Ok(output) => output_body(s, ctx.id(), output).await,
        Err(err) => Prepared {
            body: failure_body(s, err.as_ref()),
            failure: Some(err),
        },
    };
    if let (true, Some(err)) = (body.is_failed(), &failure) {
        s.shared.observe.failed(ctx, err.as_ref());
    }
    let encoded = body.encode();
    let path = format!("/v1/workers/{}/tasks/{}/result", s.id, ctx.id());
    let sent = retry_transient(&s.token, s.shared.cfg.result_retry, || {
        s.shared.transport.call(
            Method::POST,
            &path,
            s.shared.cfg.request_timeout,
            Some(encoded.clone()),
        )
    })
    .await;
    match sent {
        None => TaskStatus::Dropped,
        Some(Ok(_)) => {
            info!(status = body.status(), "result reported");
            s.finish_single(Finished::Reported(body.result_status()));
            body.task_status()
        }
        Some(Err(err)) => {
            warn!(error = %err, "result dropped");
            let conflict = err.status() == Some(409);
            info!(
                reason = if conflict {
                    "result_conflict"
                } else {
                    "result_dropped"
                },
                "task released"
            );
            if !s.refused("result", &err) {
                s.finish_single(Finished::Dropped);
            }
            TaskStatus::Dropped
        }
    }
}

/// The result for a handler's error: an ordinary failure, a non-retryable one or a retry,
/// depending on what the error's source chain holds and what the orchestrator supports.
fn failure_body(s: &Session, err: &(dyn std::error::Error + 'static)) -> ResultBody {
    let support = outcome::Support {
        result_retry: s.features.contains(FEATURE_RESULT_RETRY),
        stage_pause: s.features.contains(FEATURE_STAGE_PAUSE),
    };
    outcome::result_body(err, support).fit_message(s.max_inline)
}

/// Makes a succeeded result fit the orchestrator's cap on request bodies. An output that is
/// too large is uploaded and reported by reference; without payload storage, or when the
/// upload is refused, the task fails.
async fn output_body(s: &Session, task_id: &str, output: Bytes) -> Prepared {
    let body = ResultBody::succeeded(output.clone());
    if body.encode().len() <= s.max_inline {
        return Prepared {
            body,
            failure: None,
        };
    }
    let size = output.len();
    if s.max_payload == 0 {
        return too_large(
            s,
            size,
            &format!(
                "the orchestrator's body limit of {} bytes, and it stores no payloads",
                s.max_inline
            ),
        );
    }
    let path = format!("/v1/workers/{}/tasks/{task_id}/output", s.id);
    let uploaded = retry_transient(&s.token, s.shared.cfg.result_retry, || {
        s.shared.transport.call(
            Method::PUT,
            &path,
            s.shared.cfg.request_timeout,
            Some(output.clone()),
        )
    })
    .await;
    match uploaded {
        // The session ended; the result is not sent.
        None => Prepared {
            body,
            failure: None,
        },
        Some(Ok(bytes)) => match serde_json::from_slice::<OutputRefResponse>(&bytes) {
            Ok(r) => Prepared {
                body: ResultBody::by_reference(r.output_ref),
                failure: None,
            },
            Err(_) => failed(s, "put output: response has no outputRef".into()),
        },
        Some(Err(err)) if err.status() == Some(413) => {
            too_large(s, size, "the orchestrator's payload limit")
        }
        Some(Err(err)) if s.refused("put output", &err) => Prepared {
            body,
            failure: None,
        },
        Some(Err(err)) => failed(s, format!("put output: {err}").into()),
    }
}

/// A plain failure with `err` as its reason.
fn failed(s: &Session, err: BoxError) -> Prepared {
    Prepared {
        body: failure_body(s, err.as_ref()),
        failure: Some(err),
    }
}

/// The failure for an output the orchestrator cannot take. It is not retryable: sending the
/// task again would produce the same output.
fn too_large(s: &Session, size: usize, limit: &str) -> Prepared {
    failed(
        s,
        NonRetryable::new(format!("output of {size} bytes exceeds {limit}")).into(),
    )
}

/// Calls `f` again after a network error or a 5xx, up to `policy.attempts` tries with doubling
/// delay; a 503 waits its `Retry-After` instead. `None`: `token` was cancelled.
async fn retry_transient<T, F, Fut>(
    token: &CancellationToken,
    policy: RetryPolicy,
    mut f: F,
) -> Option<Result<T, TransportError>>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, TransportError>>,
{
    let mut delay = policy.initial;
    let mut attempt = 0;
    loop {
        attempt += 1;
        let result = tokio::select! {
            biased;
            () = token.cancelled() => return None,
            r = f() => r,
        };
        let err = match result {
            Ok(v) => return Some(Ok(v)),
            Err(err) => err,
        };
        if !err.is_transient() || attempt >= policy.attempts {
            return Some(Err(err));
        }
        let wait = err.unavailable_wait(delay);
        delay *= 2;
        if !sleep_or_cancel(wait, token).await {
            return None;
        }
    }
}

/// Sleeps for `wait`; false when `token` was cancelled first.
async fn sleep_or_cancel(wait: Duration, token: &CancellationToken) -> bool {
    tokio::select! {
        () = sleep(wait) => true,
        () = token.cancelled() => false,
    }
}

/// Aborts the task when dropped, so that dropping a future that owns a spawned task stops it.
struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}
