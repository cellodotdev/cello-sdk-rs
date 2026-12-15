//! Wire types of the worker protocol, from cello's `worker-v1.md` and `worker-v1.openapi.yaml`.
//! Unknown fields are ignored. Payloads are kept as raw JSON so they pass through unchanged.

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

/// Protocol versions this runtime speaks, offered at registration.
pub(crate) const PROTOCOL_VERSIONS: &[&str] = &["1.0", "1.1"];

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RegisterRequest<'a> {
    pub(crate) name: &'a str,
    pub(crate) tasks: &'a [String],
    pub(crate) capacity: u32,
    pub(crate) lifecycle: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) scope: Option<ScopeWire<'a>>,
    pub(crate) protocol_versions: &'a [&'a str],
}

#[derive(Serialize)]
pub(crate) struct ScopeWire<'a> {
    pub(crate) namespace: &'a str,
    pub(crate) pipeline: &'a str,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RegisterResponse {
    pub(crate) worker_id: String,
    #[serde(default)]
    pub(crate) heartbeat_interval_seconds: u64,
    #[serde(default)]
    pub(crate) poll_timeout_seconds: u64,
    #[serde(default)]
    pub(crate) max_inline_bytes: u64,
    #[serde(default)]
    pub(crate) max_payload_bytes: u64,
    /// Absent for an orchestrator that predates negotiation: protocol 1.0, no features.
    #[serde(default)]
    pub(crate) protocol_version: Option<String>,
    #[serde(default)]
    pub(crate) features: Vec<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct HeartbeatRequest<'a> {
    pub(crate) active_task_ids: &'a [String],
}

/// The 200 answer of a heartbeat; a 204 (protocol 1.0) has no body.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct HeartbeatResponse {
    #[serde(default)]
    pub(crate) stop_task_ids: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PollResponse {
    #[serde(default)]
    pub(crate) tasks: Vec<AssignedTask>,
}

/// A task assigned by a poll. `input` is `None` for a `null` input and for an input by reference.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AssignedTask {
    pub(crate) id: String,
    pub(crate) name: String,
    #[serde(default)]
    pub(crate) input: Option<Box<RawValue>>,
    #[serde(default)]
    pub(crate) input_ref: Option<String>,
    #[serde(default)]
    pub(crate) attempt: u32,
    #[serde(default)]
    pub(crate) max_attempts: u32,
    #[serde(default)]
    pub(crate) priority: i32,
    #[serde(default)]
    pub(crate) deadline: Option<jiff::Timestamp>,
    #[serde(default)]
    pub(crate) traceparent: Option<String>,
    #[serde(default)]
    pub(crate) tracestate: Option<String>,
    #[serde(default)]
    pub(crate) run_id: Option<String>,
    #[serde(default)]
    pub(crate) namespace: Option<String>,
    #[serde(default)]
    pub(crate) pipeline: Option<String>,
    #[serde(default)]
    pub(crate) stage: Option<String>,
    #[serde(default)]
    pub(crate) stage_index: Option<u32>,
    #[serde(default)]
    pub(crate) batch_index: Option<u32>,
    #[serde(default)]
    pub(crate) batch_count: Option<u32>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OutputRefResponse {
    pub(crate) output_ref: String,
}
