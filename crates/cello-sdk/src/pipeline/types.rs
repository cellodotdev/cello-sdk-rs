use std::collections::BTreeMap;
use std::time::Duration;

use serde::Serialize;

use super::core_v1::{
    EnvFromSource, EnvVar, PodSecurityContext, ResourceRequirements, SecurityContext, Toleration,
};
use super::duration;

/// Generates chainable setters: `name(value)` sets `field` to the expression.
macro_rules! setters {
    ($($(#[$meta:meta])* $name:ident($arg:ty) => $field:ident = $value:expr;)*) => {
        $($(#[$meta])* #[must_use]
        pub fn $name(mut self, $name: $arg) -> Self {
            self.$field = $value;
            self
        })*
    };
}

/// One durable multi-stage pipeline definition: a `cello.dev/v1alpha1` `Pipeline`.
///
/// The fields are `metadata` (`name`, `namespace`, `labels`, `annotations`) and `spec` flattened.
/// Unset optional fields are left out of the manifest.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Pipeline {
    /// `metadata.name`: a DNS-1123 subdomain.
    pub name: String,
    /// `metadata.namespace`. `None` leaves the namespace to whoever applies the manifest.
    pub namespace: Option<String>,
    /// `metadata.labels`. Keys are written sorted.
    pub labels: BTreeMap<String, String>,
    /// `metadata.annotations`. Keys are written sorted.
    pub annotations: BTreeMap<String, String>,
    /// `spec.schedule`: a five-field cron expression evaluated in UTC. `None`: the scheduler never
    /// starts a run of this pipeline.
    pub schedule: Option<String>,
    /// `spec.suspend`: stops schedule ticks and the trigger endpoint from starting runs. Runs
    /// already in progress continue.
    pub suspend: bool,
    /// `spec.historyLimit`: keeps only the newest finished runs of an outcome.
    pub history_limit: Option<HistoryLimit>,
    /// `spec.concurrencyPolicy`: what happens when a scheduled run is due while an earlier run is
    /// still running. `None` is the CRD default, `Forbid`.
    pub concurrency_policy: Option<ConcurrencyPolicy>,
    /// `spec.runTimeout`: limits a run, measured from its start. At least one second.
    pub run_timeout: Option<Duration>,
    /// `spec.stages`: run in order; each completes durably before the next starts.
    pub stages: Vec<Stage>,
}

impl Pipeline {
    /// A pipeline with `name` and no stages.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            ..Self::default()
        }
    }

    setters! {
        /// Sets `metadata.namespace`.
        namespace(impl Into<String>) => namespace = Some(namespace.into());
        /// Sets `spec.schedule`.
        schedule(impl Into<String>) => schedule = Some(schedule.into());
        /// Sets `spec.suspend`.
        suspend(bool) => suspend = suspend;
        /// Sets `spec.historyLimit`.
        history_limit(HistoryLimit) => history_limit = Some(history_limit);
        /// Sets `spec.concurrencyPolicy`.
        concurrency_policy(ConcurrencyPolicy) => concurrency_policy = Some(concurrency_policy);
        /// Sets `spec.runTimeout`.
        run_timeout(Duration) => run_timeout = Some(run_timeout);
    }

    /// Appends a stage.
    #[must_use]
    pub fn stage(mut self, stage: Stage) -> Self {
        self.stages.push(stage);
        self
    }

    /// Adds a label to `metadata.labels`.
    #[must_use]
    pub fn label(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.labels.insert(key.into(), value.into());
        self
    }

    /// Adds an annotation to `metadata.annotations`.
    #[must_use]
    pub fn annotation(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.annotations.insert(key.into(), value.into());
        self
    }
}

/// One step of a [`Pipeline`], run by the workers registered for its name.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Stage {
    /// Identifies the stage within the pipeline. It is also the task name the stage's workers
    /// register (worker protocol v1): `^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`, at most 63 characters.
    pub name: String,
    /// The container image that runs the stage.
    pub image: String,
    /// Overrides the image entrypoint.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub command: Vec<String>,
    /// Splits the previous stage's output arrays into tasks. The first stage cannot fan out.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fan_out: Option<FanOut>,
    /// The number of items in each task of a `PerItem` stage, 1 to 10000. `None` is the CRD
    /// default of 1.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub batch_size: Option<u32>,
    /// Limits how many tasks of the stage are assigned at once, across runs. `None`: no limit.
    /// Required for a worker in `Job` mode.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_parallel: Option<u32>,
    /// Delivers a failed task again. `None`: the first failure is final.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry: Option<Retry>,
    /// What a failed task means for the run. `None` is the CRD default, `FailFast`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_policy: Option<FailurePolicy>,
    /// The share of the stage's tasks, 0 to 100, that may fail with `Continue` before the run
    /// fails. `None` is the CRD default of 100.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_failed_percent: Option<u32>,
    /// Limits how fast the stage's tasks are claimed and lets workers pause the stage.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rate_limit: Option<RateLimit>,
    /// Limits one delivery of a task, measured from the claim. At least one second.
    #[serde(
        serialize_with = "duration::serialize_option",
        skip_serializing_if = "Option::is_none"
    )]
    pub timeout: Option<Duration>,
    /// Makes the orchestrator run the stage's workers as Deployments or Jobs. `None`: workers are
    /// run by hand.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker: Option<Worker>,
}

impl Stage {
    /// A stage `name` run from `image`.
    pub fn new(name: impl Into<String>, image: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            image: image.into(),
            ..Self::default()
        }
    }

    setters! {
        /// Sets the entrypoint override.
        command(impl IntoIterator<Item = impl Into<String>>) => command = command.into_iter().map(Into::into).collect();
        /// Sets `fanOut`.
        fan_out(FanOut) => fan_out = Some(fan_out);
        /// Sets `batchSize`.
        batch_size(u32) => batch_size = Some(batch_size);
        /// Sets `maxParallel`.
        max_parallel(u32) => max_parallel = Some(max_parallel);
        /// Sets `retry`.
        retry(Retry) => retry = Some(retry);
        /// Sets `failurePolicy`.
        failure_policy(FailurePolicy) => failure_policy = Some(failure_policy);
        /// Sets `maxFailedPercent`.
        max_failed_percent(u32) => max_failed_percent = Some(max_failed_percent);
        /// Sets `rateLimit`.
        rate_limit(RateLimit) => rate_limit = Some(rate_limit);
        /// Sets `timeout`.
        timeout(Duration) => timeout = Some(timeout);
        /// Sets `worker`.
        worker(Worker) => worker = Some(worker);
    }
}

/// The worker pods the orchestrator runs for a stage (ADR-0013 in cello).
///
/// Pods run hardened by default: uid and gid 65532, the runtime's default seccomp profile, a
/// read-only root filesystem, all capabilities dropped, and a writable `/tmp`.
/// `pod_security_context` and `security_context` replace those defaults; they are not merged.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Worker {
    /// How the pods run. `None` is the CRD default, `Deployment`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<WorkerMode>,
    /// Bounds the replicas of the stage's Deployment. Required with `Deployment`, not allowed with
    /// `Job`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replicas: Option<Replicas>,
    /// How many tasks one pod works at once, 1 to 1024; injected as `CELLO_WORKER_CAPACITY`.
    /// `None` is the CRD default of 1. Must be 1 with `Job`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capacity: Option<u32>,
    /// Environment variables of the worker container, in order; a value may reference earlier
    /// variables as `$(NAME)`. Names starting with `CELLO_` are rejected: the orchestrator sets
    /// those itself and its values win.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub env: Vec<EnvVar>,
    /// Sources of the worker container's environment variables.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub env_from: Vec<EnvFromSource>,
    /// The worker container's resource requests and limits.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resources: Option<ResourceRequirements>,
    /// The service account the worker pods run as.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service_account_name: Option<String>,
    /// Names of the Secrets the kubelet uses to pull the stage image, in the pipeline's
    /// namespace.
    #[serde(
        serialize_with = "serialize_names",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub image_pull_secrets: Vec<String>,
    /// Restricts the nodes the worker pods may run on.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub node_selector: BTreeMap<String, String>,
    /// Lets the worker pods run on tainted nodes.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub tolerations: Vec<Toleration>,
    /// How long a stopping worker pod may drain before it is killed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub termination_grace_period_seconds: Option<i64>,
    /// Labels for the worker pods; the orchestrator's own labels win.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub pod_labels: BTreeMap<String, String>,
    /// Annotations for the worker pods.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub pod_annotations: BTreeMap<String, String>,
    /// Replaces the pod security context the orchestrator sets by default.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pod_security_context: Option<PodSecurityContext>,
    /// Replaces the container security context the orchestrator sets by default.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub security_context: Option<SecurityContext>,
}

impl Worker {
    /// A Deployment worker with `min` to `max` replicas.
    pub fn deployment(min: u32, max: u32) -> Self {
        Self {
            mode: Some(WorkerMode::Deployment),
            replicas: Some(Replicas { min, max }),
            ..Self::default()
        }
    }

    /// A Job worker: one pod per queued task. The stage needs `max_parallel`, and the image's
    /// worker must use the single-task lifecycle.
    pub fn job() -> Self {
        Self {
            mode: Some(WorkerMode::Job),
            ..Self::default()
        }
    }

    setters! {
        /// Sets `capacity`.
        capacity(u32) => capacity = Some(capacity);
        /// Sets `env`.
        env(Vec<EnvVar>) => env = env;
        /// Sets `envFrom`.
        env_from(Vec<EnvFromSource>) => env_from = env_from;
        /// Sets `resources`.
        resources(ResourceRequirements) => resources = Some(resources);
        /// Sets `serviceAccountName`.
        service_account_name(impl Into<String>) => service_account_name = Some(service_account_name.into());
        /// Sets `imagePullSecrets`.
        image_pull_secrets(Vec<String>) => image_pull_secrets = image_pull_secrets;
        /// Sets `tolerations`.
        tolerations(Vec<Toleration>) => tolerations = tolerations;
        /// Sets `terminationGracePeriodSeconds`.
        termination_grace_period_seconds(i64) => termination_grace_period_seconds = Some(termination_grace_period_seconds);
        /// Sets `podSecurityContext`.
        pod_security_context(PodSecurityContext) => pod_security_context = Some(pod_security_context);
        /// Sets `securityContext`.
        security_context(SecurityContext) => security_context = Some(security_context);
    }
}

/// `imagePullSecrets` is a list of `{name}` objects.
fn serialize_names<S: serde::Serializer>(names: &[String], s: S) -> Result<S::Ok, S::Error> {
    #[derive(Serialize)]
    struct Reference<'a> {
        name: &'a str,
    }
    s.collect_seq(names.iter().map(|name| Reference { name }))
}

/// The replica range of a stage's Deployment.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct Replicas {
    /// The fewest pods, also while the stage has no tasks. 0 lets the stage scale to zero.
    pub min: u32,
    /// The most pods, at least 1 and at least `min`.
    pub max: u32,
}

/// Says how many deliveries a failed task of a stage may use.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Retry {
    /// The number of counted deliveries a task may use, 1 to 100.
    pub max_attempts: u32,
    /// Delays the retries. `None`: a task is retried at once.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backoff: Option<Backoff>,
}

/// The delay between attempts of a failed task.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Backoff {
    /// `Fixed` or `Exponential`.
    #[serde(rename = "type")]
    pub kind: BackoffType,
    /// The delay before the second attempt. Required, at least one second.
    #[serde(serialize_with = "duration::serialize")]
    pub initial: Duration,
    /// Caps an `Exponential` delay; only `Exponential` may set it, and it must be at least
    /// `initial`. `None` is the CRD default cap of 30 days.
    #[serde(
        serialize_with = "duration::serialize_option",
        skip_serializing_if = "Option::is_none"
    )]
    pub max: Option<Duration>,
}

impl Backoff {
    /// Waits `delay` before every retry.
    pub fn fixed(delay: Duration) -> Self {
        Self {
            kind: BackoffType::Fixed,
            initial: delay,
            max: None,
        }
    }

    /// Doubles the wait from `initial`, up to `max`.
    pub fn exponential(initial: Duration, max: Duration) -> Self {
        Self {
            kind: BackoffType::Exponential,
            initial,
            max: Some(max),
        }
    }
}

/// Limits the claims of a stage's tasks and lets workers pause the stage. `max` and `period` are
/// set together; a rate limit sets them, `pause`, or both.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct RateLimit {
    /// The number of claims allowed in any interval of length `period`, at least 1.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max: Option<u32>,
    /// The length of the interval `max` applies to.
    #[serde(
        serialize_with = "duration::serialize_option",
        skip_serializing_if = "Option::is_none"
    )]
    pub period: Option<Duration>,
    /// How long the stage queue pauses when a worker reports provider throttling.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pause: Option<RateLimitPause>,
}

/// How long a stage queue pauses when a worker reports throttling. The first pause lasts
/// `initial`; every further pause doubles, up to `max`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct RateLimitPause {
    /// The length of the first pause. Required.
    #[serde(serialize_with = "duration::serialize")]
    pub initial: Duration,
    /// Caps the doubling. Required, at least `initial`.
    #[serde(serialize_with = "duration::serialize")]
    pub max: Duration,
}

/// How many finished runs of a pipeline are kept. At least one of the two must be set.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct HistoryLimit {
    /// How many of the newest succeeded runs are kept.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub succeeded: Option<u32>,
    /// How many of the newest failed and cancelled runs are kept.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failed: Option<u32>,
}

/// `spec.concurrencyPolicy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum ConcurrencyPolicy {
    /// Skips a scheduled run while an earlier run is still running.
    Forbid,
    /// Starts a scheduled run even while an earlier one is still running.
    Allow,
}

/// `stage.fanOut`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum FanOut {
    /// One task per `batchSize` items of the previous stage's output.
    PerItem,
    /// One task per available worker.
    ///
    /// Deprecated in cello 0.2.0 (ADR-0005): the batch count depends on which workers are
    /// registered when the stage is queued. Use `PerItem` with `maxParallel`.
    PerAvailableWorker,
}

/// The type of a [`Backoff`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum BackoffType {
    /// Waits `initial` before every retry.
    Fixed,
    /// Doubles the wait from `initial`, up to `max`.
    Exponential,
}

/// `stage.failurePolicy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum FailurePolicy {
    /// Fails the run at the first failed task.
    FailFast,
    /// Lets failed tasks pass until `maxFailedPercent` is exceeded. Needs a stage with `fanOut`.
    Continue,
}

/// How the orchestrator runs a stage's worker pods.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum WorkerMode {
    /// One Deployment per stage, whose replicas follow the queue.
    Deployment,
    /// One Job, and so one pod, per queued task, at most `maxParallel` at a time.
    Job,
}
