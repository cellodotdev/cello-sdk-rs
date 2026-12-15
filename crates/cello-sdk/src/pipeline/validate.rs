//! Validation of a [`Pipeline`] against the Pipeline CRD of cello 0.2.0: the schema's bounds and
//! its CEL rules, ported from cello-sdk-go's `pipeline/validate.go`, plus the rules for the
//! fields Go does not mirror.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::time::Duration;

use super::core_v1::{
    EnvFromSource, EnvVar, EnvVarSource, FileKeySelector, KeySelector, ObjectFieldSelector,
    ResourceFieldSelector,
};
use super::cron::validate_schedule;
use super::duration::go_duration;
use super::types::{
    Backoff, BackoffType, FailurePolicy, FanOut, HistoryLimit, Pipeline, RateLimit, RateLimitPause,
    Replicas, Retry, Stage, Worker, WorkerMode,
};

// The bounds are the CRD's markers in api/v1alpha1/pipeline_types.go.
const MAX_STAGES: usize = 64;
const MAX_BATCH_SIZE: u32 = 10_000;
const MAX_ATTEMPTS: u32 = 100;
const MAX_PERCENT: u32 = 100;
const MAX_CAPACITY: u32 = 1024;
const MAX_DURATION_LEN: usize = 32;
const MAX_NAME_LEN: usize = 63;
const MAX_SUBDOMAIN: usize = 253;
/// The longest label value and the longest name part of a label or annotation key.
const MAX_LABEL_PART: usize = 63;
/// Starts the names of the variables the orchestrator sets on managed workers; its values win
/// over `worker.env`.
const RESERVED_ENV_PREFIX: &str = "CELLO_";

/// A rule a pipeline breaks, or a deprecation, with the manifest field path it concerns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation {
    /// The name of the pipeline (`metadata.name`).
    pub pipeline: String,
    /// The manifest field path, for example `spec.stages[1].worker.replicas`.
    pub path: String,
    /// What is wrong.
    pub message: String,
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}: {}", self.pipeline, self.path, self.message)
    }
}

/// Every rule that one or more pipelines break. The text is one
/// `pipeline: validate: <pipeline>: <path>: <message>` line per violation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidationErrors(pub Vec<Violation>);

impl fmt::Display for ValidationErrors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, v) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str("\n")?;
            }
            write!(f, "pipeline: validate: {v}")?;
        }
        Ok(())
    }
}

impl std::error::Error for ValidationErrors {}

impl Pipeline {
    /// Reports every rule the pipeline breaks. `Ok` means the manifest satisfies the Pipeline
    /// schema and its CEL rules.
    pub fn validate(&self) -> Result<(), ValidationErrors> {
        let mut v = Collector::new(&self.name);
        v.metadata(self);
        v.spec(self);
        if v.found.is_empty() {
            Ok(())
        } else {
            Err(ValidationErrors(v.found))
        }
    }

    /// The deprecations in the pipeline: `fanOut: PerAvailableWorker`, deprecated in cello 0.2.0
    /// (it can be removed after two minor releases and 90 days). They do not fail validation.
    pub fn warnings(&self) -> Vec<Violation> {
        self.stages
            .iter()
            .enumerate()
            .filter(|(_, s)| s.fan_out == Some(FanOut::PerAvailableWorker))
            .map(|(i, _)| Violation {
                pipeline: self.name.clone(),
                path: format!("spec.stages[{i}].fanOut"),
                message: "PerAvailableWorker is deprecated; use PerItem with maxParallel"
                    .to_owned(),
            })
            .collect()
    }
}

struct Collector {
    pipeline: String,
    found: Vec<Violation>,
}

impl Collector {
    fn new(pipeline: &str) -> Self {
        Self {
            pipeline: pipeline.to_owned(),
            found: Vec::new(),
        }
    }

    fn add(&mut self, path: impl Into<String>, message: impl Into<String>) {
        self.found.push(Violation {
            pipeline: self.pipeline.clone(),
            path: path.into(),
            message: message.into(),
        });
    }

    fn metadata(&mut self, p: &Pipeline) {
        if p.name.is_empty() {
            self.add("metadata.name", "is required");
        } else if !is_subdomain(&p.name) {
            self.add(
                "metadata.name",
                format!(
                    "\"{}\" is not a DNS-1123 subdomain of at most {MAX_SUBDOMAIN} characters",
                    p.name
                ),
            );
        }
        if let Some(ns) = p.namespace.as_deref().filter(|n| !n.is_empty())
            && !is_dns_label(ns)
        {
            self.add(
                "metadata.namespace",
                format!("\"{ns}\" is not a DNS-1123 label"),
            );
        }
        self.labels("metadata.labels", &p.labels);
        for key in p.annotations.keys() {
            if !is_qualified_name(key) {
                self.add(
                    format!("metadata.annotations[{key}]"),
                    "the key is not a Kubernetes qualified name",
                );
            }
        }
    }

    /// Checks the keys and values of a label map.
    fn labels(&mut self, path: &str, labels: &BTreeMap<String, String>) {
        for (key, value) in labels {
            let at = format!("{path}[{key}]");
            if !is_qualified_name(key) {
                self.add(&at, format!("the key is not a Kubernetes qualified name (optional DNS subdomain prefix and \"/\", then at most {MAX_LABEL_PART} letters, digits, '-', '_' or '.', starting and ending alphanumeric)"));
            }
            if !is_label_value(value) {
                self.add(&at, format!("\"{value}\" is not a label value (empty, or at most {MAX_LABEL_PART} letters, digits, '-', '_' or '.', starting and ending alphanumeric)"));
            }
        }
    }

    fn spec(&mut self, p: &Pipeline) {
        if let Some(schedule) = p.schedule.as_deref() {
            if schedule.is_empty() {
                self.add("spec.schedule", "must not be empty; leave it out instead");
            } else if let Err(e) = validate_schedule(schedule) {
                self.add("spec.schedule", e);
            }
        }
        self.optional_duration("spec.runTimeout", p.run_timeout);
        if let Some(h) = &p.history_limit {
            self.history_limit("spec.historyLimit", h);
        }
        self.stages(&p.stages);
    }

    fn history_limit(&mut self, path: &str, h: &HistoryLimit) {
        if h.succeeded.is_none() && h.failed.is_none() {
            self.add(path, "sets neither succeeded nor failed");
        }
    }

    fn stages(&mut self, stages: &[Stage]) {
        if stages.is_empty() || stages.len() > MAX_STAGES {
            self.add(
                "spec.stages",
                format!("needs 1 to {MAX_STAGES} stages, has {}", stages.len()),
            );
        }
        let mut seen = HashSet::new();
        for (i, s) in stages.iter().enumerate() {
            let path = format!("spec.stages[{i}]");
            if !seen.insert(s.name.as_str()) {
                self.add(
                    format!("{path}.name"),
                    format!("duplicates stage \"{}\"", s.name),
                );
            }
            if i == 0 && s.fan_out.is_some() {
                self.add(format!("{path}.fanOut"), "the first stage cannot fan out");
            }
            self.stage(&path, s);
        }
    }

    fn stage(&mut self, path: &str, s: &Stage) {
        if !is_dns_label(&s.name) {
            self.add(
                format!("{path}.name"),
                format!(
                    "\"{}\" must match ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ and be at most {MAX_NAME_LEN} characters",
                    s.name
                ),
            );
        }
        if s.image.is_empty() {
            self.add(format!("{path}.image"), "is required");
        }
        self.fan_out(path, s);
        self.failure_policy(path, s);
        if s.max_parallel == Some(0) {
            self.add(format!("{path}.maxParallel"), "must be 1 or more, is 0");
        }
        if let Some(r) = &s.retry {
            self.retry(&format!("{path}.retry"), r);
        }
        if let Some(r) = &s.rate_limit {
            self.rate_limit(&format!("{path}.rateLimit"), r);
        }
        self.optional_duration(&format!("{path}.timeout"), s.timeout);
        if let Some(w) = &s.worker {
            self.worker(&format!("{path}.worker"), w);
            if w.mode == Some(WorkerMode::Job) && s.max_parallel.is_none() {
                self.add(
                    format!("{path}.maxParallel"),
                    "is required with worker mode Job",
                );
            }
        }
    }

    fn fan_out(&mut self, path: &str, s: &Stage) {
        let Some(batch) = s.batch_size else { return };
        if !(1..=MAX_BATCH_SIZE).contains(&batch) {
            self.add(
                format!("{path}.batchSize"),
                format!("must be 1 to {MAX_BATCH_SIZE}, is {batch}"),
            );
        }
        if s.fan_out != Some(FanOut::PerItem) {
            self.add(
                format!("{path}.batchSize"),
                "is only allowed with fanOut PerItem",
            );
        }
    }

    fn failure_policy(&mut self, path: &str, s: &Stage) {
        if s.failure_policy == Some(FailurePolicy::Continue) && s.fan_out.is_none() {
            self.add(
                format!("{path}.failurePolicy"),
                "Continue is only allowed on a stage with fanOut",
            );
        }
        if let Some(percent) = s.max_failed_percent {
            if percent > MAX_PERCENT {
                self.add(
                    format!("{path}.maxFailedPercent"),
                    format!("must be 0 to {MAX_PERCENT}, is {percent}"),
                );
            }
            if s.failure_policy != Some(FailurePolicy::Continue) {
                self.add(
                    format!("{path}.maxFailedPercent"),
                    "is only allowed with failurePolicy Continue",
                );
            }
        }
    }

    fn retry(&mut self, path: &str, r: &Retry) {
        if !(1..=MAX_ATTEMPTS).contains(&r.max_attempts) {
            self.add(
                format!("{path}.maxAttempts"),
                format!("must be 1 to {MAX_ATTEMPTS}, is {}", r.max_attempts),
            );
        }
        if let Some(b) = &r.backoff {
            self.backoff(&format!("{path}.backoff"), b);
        }
    }

    fn backoff(&mut self, path: &str, b: &Backoff) {
        self.required_duration(&format!("{path}.initial"), b.initial);
        let Some(max) = b.max else { return };
        if b.kind != BackoffType::Exponential {
            self.add(
                format!("{path}.max"),
                "is only allowed with type Exponential",
            );
        }
        self.duration(&format!("{path}.max"), max);
        if !b.initial.is_zero() && max < b.initial {
            self.add(format!("{path}.max"), "must be at least initial");
        }
    }

    fn rate_limit(&mut self, path: &str, r: &RateLimit) {
        if r.max.is_some() != r.period.is_some() {
            self.add(path, "max and period are set together");
        }
        if r.max.is_none() && r.pause.is_none() {
            self.add(path, "sets max and period, or pause");
        }
        if r.max == Some(0) {
            self.add(format!("{path}.max"), "must be 1 or more, is 0");
        }
        self.optional_duration(&format!("{path}.period"), r.period);
        if let Some(p) = &r.pause {
            self.pause(&format!("{path}.pause"), p);
        }
    }

    fn pause(&mut self, path: &str, p: &RateLimitPause) {
        self.required_duration(&format!("{path}.initial"), p.initial);
        self.required_duration(&format!("{path}.max"), p.max);
        if !p.initial.is_zero() && !p.max.is_zero() && p.max < p.initial {
            self.add(path, "max must be at least initial");
        }
    }

    fn worker(&mut self, path: &str, w: &Worker) {
        let job = w.mode == Some(WorkerMode::Job);
        match (&w.replicas, job) {
            (None, false) => self.add(
                format!("{path}.replicas"),
                "is required with mode Deployment",
            ),
            (Some(_), true) => self.add(format!("{path}.replicas"), "is not allowed with mode Job"),
            (Some(r), false) => self.replicas(&format!("{path}.replicas"), *r),
            (None, true) => {}
        }
        match w.capacity {
            Some(1) | None => {}
            Some(_) if job => self.add(format!("{path}.capacity"), "must be 1 with mode Job"),
            Some(c) if !(1..=MAX_CAPACITY).contains(&c) => self.add(
                format!("{path}.capacity"),
                format!("must be 1 to {MAX_CAPACITY}, is {c}"),
            ),
            Some(_) => {}
        }
        if let Some(name) = w.service_account_name.as_deref()
            && !is_subdomain(name)
        {
            self.add(
                format!("{path}.serviceAccountName"),
                format!(
                    "\"{name}\" is not a DNS-1123 subdomain of at most {MAX_SUBDOMAIN} characters"
                ),
            );
        }
        for (i, name) in w.image_pull_secrets.iter().enumerate() {
            if !is_subdomain(name) {
                self.add(
                    format!("{path}.imagePullSecrets[{i}].name"),
                    format!("\"{name}\" is not a DNS-1123 subdomain of at most {MAX_SUBDOMAIN} characters"),
                );
            }
        }
        for (i, e) in w.env.iter().enumerate() {
            self.env_var(&format!("{path}.env[{i}]"), e);
        }
        for (i, e) in w.env_from.iter().enumerate() {
            self.env_from(&format!("{path}.envFrom[{i}]"), e);
        }
        if let Some(seconds) = w.termination_grace_period_seconds
            && seconds < 0
        {
            self.add(
                format!("{path}.terminationGracePeriodSeconds"),
                format!("must be 0 or more, is {seconds}"),
            );
        }
        self.labels(&format!("{path}.podLabels"), &w.pod_labels);
        for key in w.pod_annotations.keys() {
            if !is_qualified_name(key) {
                self.add(
                    format!("{path}.podAnnotations[{key}]"),
                    "the key is not a Kubernetes qualified name",
                );
            }
        }
    }

    fn replicas(&mut self, path: &str, r: Replicas) {
        if r.max < 1 {
            self.add(format!("{path}.max"), "must be 1 or more, is 0");
        }
        if r.min > r.max {
            self.add(path, format!("min {} is greater than max {}", r.min, r.max));
        }
    }

    /// Checks a variable name or an `envFrom` prefix.
    fn env_name(&mut self, path: &str, s: &str) {
        if s.bytes().any(|b| !(0x20..=0x7e).contains(&b) || b == b'=') {
            self.add(path, format!("\"{s}\" must be printable ASCII without '='"));
        }
        if s.starts_with(RESERVED_ENV_PREFIX) {
            self.add(
                path,
                format!("\"{s}\" starts with CELLO_, which is reserved for the variables the orchestrator sets"),
            );
        }
    }

    fn env_var(&mut self, path: &str, e: &EnvVar) {
        if e.name.is_empty() {
            self.add(format!("{path}.name"), "is required");
        } else {
            self.env_name(&format!("{path}.name"), &e.name);
        }
        let Some(source) = &e.value_from else { return };
        if e.value.as_deref().is_some_and(|v| !v.is_empty()) {
            self.add(
                format!("{path}.valueFrom"),
                "is not allowed when value is set",
            );
        }
        self.value_from(&format!("{path}.valueFrom"), source);
    }

    fn value_from(&mut self, path: &str, s: &EnvVarSource) {
        let set = [
            s.secret_key_ref.is_some(),
            s.config_map_key_ref.is_some(),
            s.field_ref.is_some(),
            s.resource_field_ref.is_some(),
            s.file_key_ref.is_some(),
        ]
        .into_iter()
        .filter(|set| *set)
        .count();
        match set {
            0 => self.add(path, "sets none of secretKeyRef, configMapKeyRef, fieldRef, resourceFieldRef and fileKeyRef"),
            1 => {}
            _ => self.add(path, "sets more than one of secretKeyRef, configMapKeyRef, fieldRef, resourceFieldRef and fileKeyRef"),
        }
        if let Some(k) = &s.secret_key_ref {
            self.key_ref(&format!("{path}.secretKeyRef"), k);
        }
        if let Some(k) = &s.config_map_key_ref {
            self.key_ref(&format!("{path}.configMapKeyRef"), k);
        }
        if let Some(f) = &s.field_ref {
            self.field_ref(&format!("{path}.fieldRef"), f);
        }
        if let Some(r) = &s.resource_field_ref {
            self.resource_field_ref(&format!("{path}.resourceFieldRef"), r);
        }
        if let Some(f) = &s.file_key_ref {
            self.file_key_ref(&format!("{path}.fileKeyRef"), f);
        }
    }

    fn key_ref(&mut self, path: &str, k: &KeySelector) {
        self.source_name(&format!("{path}.name"), &k.name);
        if k.key.is_empty() {
            self.add(format!("{path}.key"), "is required");
        } else if !is_config_key(&k.key) {
            self.add(
                format!("{path}.key"),
                format!("\"{}\" is not a Secret or ConfigMap key (at most {MAX_SUBDOMAIN} letters, digits, '-', '_' or '.'; not \".\" and not starting with \"..\")", k.key),
            );
        }
    }

    fn file_key_ref(&mut self, path: &str, f: &FileKeySelector) {
        for (name, value) in [
            ("key", &f.key),
            ("path", &f.path),
            ("volumeName", &f.volume_name),
        ] {
            if value.is_empty() {
                self.add(format!("{path}.{name}"), "is required");
            }
        }
    }

    fn source_name(&mut self, path: &str, name: &str) {
        if !is_subdomain(name) {
            self.add(
                path,
                format!(
                    "\"{name}\" is not a DNS-1123 subdomain of at most {MAX_SUBDOMAIN} characters"
                ),
            );
        }
    }

    fn field_ref(&mut self, path: &str, f: &ObjectFieldSelector) {
        if f.field_path.is_empty() {
            self.add(format!("{path}.fieldPath"), "is required");
        } else if !is_env_field_path(&f.field_path) {
            self.add(
                format!("{path}.fieldPath"),
                format!("\"{}\" is not a supported pod field: metadata.name, metadata.namespace, metadata.uid, spec.nodeName, spec.serviceAccountName, status.hostIP, status.hostIPs, status.podIP, status.podIPs, metadata.labels['<key>'] or metadata.annotations['<key>'] with a qualified-name key", f.field_path),
            );
        }
    }

    fn resource_field_ref(&mut self, path: &str, r: &ResourceFieldSelector) {
        if r.resource.is_empty() {
            self.add(format!("{path}.resource"), "is required");
            return;
        }
        if !is_env_resource(&r.resource) {
            self.add(
                format!("{path}.resource"),
                format!("\"{}\" is not one of limits.cpu, limits.memory, limits.ephemeral-storage, requests.cpu, requests.memory, requests.ephemeral-storage, limits.hugepages-<size> or requests.hugepages-<size>", r.resource),
            );
            return;
        }
        let Some(divisor) = r.divisor.as_deref().filter(|d| !d.is_empty()) else {
            return;
        };
        if r.resource == "limits.cpu" || r.resource == "requests.cpu" {
            if !matches!(divisor, "1m" | "1") {
                self.add(
                    format!("{path}.divisor"),
                    format!(
                        "\"{divisor}\" is not supported with {}; use 1m or 1",
                        r.resource
                    ),
                );
            }
        } else if !is_byte_divisor(divisor) {
            self.add(
                format!("{path}.divisor"),
                format!("\"{divisor}\" is not supported with {}; use 1, 1k, 1M, 1G, 1T, 1P, 1E, 1Ki, 1Mi, 1Gi, 1Ti, 1Pi or 1Ei", r.resource),
            );
        }
    }

    fn env_from(&mut self, path: &str, e: &EnvFromSource) {
        if let Some(prefix) = e.prefix.as_deref().filter(|p| !p.is_empty()) {
            self.env_name(&format!("{path}.prefix"), prefix);
        }
        match (&e.secret_ref, &e.config_map_ref) {
            (None, None) => self.add(path, "sets neither secretRef nor configMapRef"),
            (Some(_), Some(_)) => self.add(path, "sets both secretRef and configMapRef"),
            _ => {}
        }
        if let Some(s) = &e.secret_ref {
            self.source_name(&format!("{path}.secretRef.name"), &s.name);
        }
        if let Some(c) = &e.config_map_ref {
            self.source_name(&format!("{path}.configMapRef.name"), &c.name);
        }
    }

    fn optional_duration(&mut self, path: &str, d: Option<Duration>) {
        if let Some(d) = d {
            self.duration(path, d);
        }
    }

    fn required_duration(&mut self, path: &str, d: Duration) {
        if d.is_zero() {
            self.add(path, "is required");
        } else {
            self.duration(path, d);
        }
    }

    /// Applies the CRD's Duration rules: at least one second and at most 32 characters once
    /// rendered.
    fn duration(&mut self, path: &str, d: Duration) {
        if d < Duration::from_secs(1) {
            self.add(path, format!("must be at least 1s, is {}", go_duration(d)));
            return;
        }
        let n = go_duration(d).len();
        if n > MAX_DURATION_LEN {
            self.add(
                path,
                format!("renders to {n} characters; the limit is {MAX_DURATION_LEN}"),
            );
        }
    }
}

/// `^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`, at most 63 characters: stage names, which are also task
/// names, and namespaces.
fn is_dns_label(s: &str) -> bool {
    let b = s.as_bytes();
    let alnum = |c: &u8| c.is_ascii_lowercase() || c.is_ascii_digit();
    !b.is_empty()
        && b.len() <= MAX_NAME_LEN
        && b.iter().all(|c| alnum(c) || *c == b'-')
        && b.first().is_some_and(alnum)
        && b.last().is_some_and(alnum)
}

/// A DNS-1123 subdomain: dot-separated labels, at most 253 characters.
fn is_subdomain(s: &str) -> bool {
    s.len() <= MAX_SUBDOMAIN && s.split('.').all(is_dns_label)
}

/// `^[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$`, at most 63 characters.
fn is_label_name(s: &str) -> bool {
    let b = s.as_bytes();
    let alnum = |c: &u8| c.is_ascii_alphanumeric();
    !b.is_empty()
        && b.len() <= MAX_LABEL_PART
        && b.iter()
            .all(|c| alnum(c) || matches!(c, b'-' | b'_' | b'.'))
        && b.first().is_some_and(alnum)
        && b.last().is_some_and(alnum)
}

/// The Kubernetes label value rule: empty, or a name of at most 63 characters.
fn is_label_value(s: &str) -> bool {
    s.is_empty() || is_label_name(s)
}

/// The Kubernetes rule for label and annotation keys: a name of at most 63 characters,
/// optionally preceded by a DNS subdomain and a slash.
fn is_qualified_name(s: &str) -> bool {
    match s.split_once('/') {
        Some((prefix, name)) => is_subdomain(prefix) && is_label_name(name),
        None => is_label_name(s),
    }
}

/// The Kubernetes rule for Secret and ConfigMap keys.
fn is_config_key(s: &str) -> bool {
    s.len() <= MAX_SUBDOMAIN
        && !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        && s != "."
        && !s.starts_with("..")
}

/// Whether `p` is a downward API field usable in an environment variable.
fn is_env_field_path(p: &str) -> bool {
    if matches!(
        p,
        "metadata.name"
            | "metadata.namespace"
            | "metadata.uid"
            | "spec.nodeName"
            | "spec.serviceAccountName"
            | "status.hostIP"
            | "status.hostIPs"
            | "status.podIP"
            | "status.podIPs"
    ) {
        return true;
    }
    let Some(rest) = p.strip_suffix("']") else {
        return false;
    };
    let Some((field, key)) = rest.split_once("['") else {
        return false;
    };
    match field {
        "metadata.labels" => is_qualified_name(key),
        // Kubernetes lowercases annotation keys before checking them.
        "metadata.annotations" => is_qualified_name(&key.to_lowercase()),
        _ => false,
    }
}

fn is_env_resource(r: &str) -> bool {
    matches!(
        r,
        "limits.cpu"
            | "limits.memory"
            | "limits.ephemeral-storage"
            | "requests.cpu"
            | "requests.memory"
            | "requests.ephemeral-storage"
    ) || r.starts_with("limits.hugepages-")
        || r.starts_with("requests.hugepages-")
}

fn is_byte_divisor(d: &str) -> bool {
    matches!(
        d,
        "1" | "1k"
            | "1M"
            | "1G"
            | "1T"
            | "1P"
            | "1E"
            | "1Ki"
            | "1Mi"
            | "1Gi"
            | "1Ti"
            | "1Pi"
            | "1Ei"
    )
}
