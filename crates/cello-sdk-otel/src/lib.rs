//! OpenTelemetry tracing for cello workers.
//!
//! [`TraceInterceptor`] is a [`cello_sdk::worker::Interceptor`] that runs every handler inside
//! a consumer span named `handle <task name>`. The span continues the trace in the task's
//! `traceparent` and `tracestate`: it is a child of the span of that delivery. A task without
//! a valid `traceparent` starts a new trace. It is a separate crate so that `cello-sdk` keeps
//! no tracing-backend dependency (ADR 0005).
//!
//! ```
//! use cello_sdk::worker::Worker;
//! use cello_sdk_otel::TraceInterceptor;
//!
//! let worker = Worker::builder()
//!     .base_url("http://orchestrator.cello.svc:8080")
//!     .interceptor(TraceInterceptor::new()) // spans go to the global tracer provider
//!     .build()
//!     .unwrap();
//! # drop(worker);
//! ```
//!
//! Span attributes: `cello.task.id`, `cello.task.name`, `cello.task.attempt`,
//! `cello.worker.id` and, for tasks of a pipeline run, `cello.run.id`, `cello.pipeline` and
//! `cello.stage`. A handler error is recorded on the span and sets its status to error.

use std::str::FromStr;

use bytes::Bytes;
use cello_sdk::worker::{Interceptor, Next, TaskContext};
use cello_sdk::{BoxError, BoxFuture};
use opentelemetry::context::FutureExt;
use opentelemetry::global::{self, BoxedTracer};
use opentelemetry::trace::{
    SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId, TraceState, Tracer,
};
use opentelemetry::{Context, KeyValue};

const TRACER_NAME: &str = "cello-sdk-rs";

/// Traces handlers. See the [crate docs](crate).
pub struct TraceInterceptor {
    tracer: BoxedTracer,
}

impl TraceInterceptor {
    /// Uses the global tracer provider (`opentelemetry::global`).
    pub fn new() -> Self {
        Self::with_tracer(global::tracer(TRACER_NAME))
    }

    /// Uses `tracer`, for example a tracer of a provider that is not the global one:
    /// `BoxedTracer::new(Box::new(provider.tracer("my-worker")))`.
    pub fn with_tracer(tracer: BoxedTracer) -> Self {
        Self { tracer }
    }
}

impl Default for TraceInterceptor {
    fn default() -> Self {
        Self::new()
    }
}

impl Interceptor for TraceInterceptor {
    fn intercept(
        &self,
        ctx: TaskContext,
        next: Next,
    ) -> BoxFuture<'static, Result<Bytes, BoxError>> {
        // No ambient parent: the parent is the delivery span in the task's traceparent, if any.
        let parent = match remote_span_context(ctx.traceparent(), ctx.tracestate()) {
            Some(remote) => Context::new().with_remote_span_context(remote),
            None => Context::new(),
        };
        let builder = self
            .tracer
            .span_builder(format!("handle {}", ctx.name()))
            .with_kind(SpanKind::Consumer)
            .with_attributes(attributes(&ctx));
        let span = self.tracer.build_with_context(builder, &parent);
        let cx = parent.with_span(span);

        Box::pin(async move {
            let result = next.run().with_context(cx.clone()).await;
            let span = cx.span();
            if let Err(err) = &result {
                span.record_error(&**err);
                span.set_status(Status::error(err.to_string()));
            }
            span.end();
            result
        })
    }
}

fn attributes(ctx: &TaskContext) -> Vec<KeyValue> {
    let mut attrs = vec![
        KeyValue::new("cello.task.id", ctx.id().to_owned()),
        KeyValue::new("cello.task.name", ctx.name().to_owned()),
        KeyValue::new("cello.task.attempt", i64::from(ctx.attempt())),
        KeyValue::new("cello.worker.id", ctx.worker_id().to_owned()),
    ];
    if let Some(run_id) = ctx.run_id() {
        attrs.push(KeyValue::new("cello.run.id", run_id.to_owned()));
        if let Some(pipeline) = ctx.pipeline() {
            attrs.push(KeyValue::new("cello.pipeline", pipeline.to_owned()));
        }
        if let Some(stage) = ctx.stage() {
            attrs.push(KeyValue::new("cello.stage", stage.to_owned()));
        }
    }
    attrs
}

/// The remote parent described by a W3C `traceparent` (`00-<32 hex>-<16 hex>-<2 hex>`) and
/// `tracestate`; `None` when the `traceparent` is absent or invalid. The API crate has no W3C
/// propagator, and this avoids a dependency on the SDK crate for one.
fn remote_span_context(traceparent: Option<&str>, tracestate: Option<&str>) -> Option<SpanContext> {
    let mut parts = traceparent?.trim().split('-');
    let (version, trace_id, span_id, flags) =
        (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
    // Version 00 has exactly four fields; later versions may append more.
    if version.len() != 2 || version.eq_ignore_ascii_case("ff") || !is_hex(version) {
        return None;
    }
    if (version == "00" && parts.next().is_some()) || trace_id.len() != 32 || span_id.len() != 16 {
        return None;
    }
    if flags.len() != 2 || !is_hex(trace_id) || !is_hex(span_id) || !is_hex(flags) {
        return None;
    }
    let context = SpanContext::new(
        TraceId::from_hex(trace_id).ok()?,
        SpanId::from_hex(span_id).ok()?,
        TraceFlags::new(u8::from_str_radix(flags, 16).ok()?),
        true,
        tracestate
            .and_then(|s| TraceState::from_str(s).ok())
            .unwrap_or_default(),
    );
    context.is_valid().then_some(context)
}

fn is_hex(s: &str) -> bool {
    s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[cfg(test)]
mod tests {
    use super::remote_span_context;

    const VALID: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    #[test]
    fn a_valid_traceparent_is_a_sampled_remote_parent() {
        let sc = remote_span_context(Some(VALID), Some("vendor=1")).unwrap();
        assert_eq!(
            sc.trace_id().to_string(),
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        assert_eq!(sc.span_id().to_string(), "00f067aa0ba902b7");
        assert!(sc.is_remote() && sc.is_sampled());
        assert_eq!(sc.trace_state().header(), "vendor=1");
    }

    #[test]
    fn an_invalid_tracestate_is_dropped_and_the_parent_kept() {
        let sc = remote_span_context(Some(VALID), Some("not a tracestate")).unwrap();
        assert_eq!(sc.trace_state().header(), "");
    }

    #[test]
    fn invalid_traceparents_start_a_root_span() {
        for bad in [
            "",
            "garbage",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7",
            "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
            "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
            "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
            "00-4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7-01",
        ] {
            assert!(remote_span_context(Some(bad), None).is_none(), "{bad:?}");
        }
        assert!(remote_span_context(None, None).is_none());
    }

    #[test]
    fn a_later_version_may_append_fields() {
        let tp = "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00-extra";
        let sc = remote_span_context(Some(tp), None).unwrap();
        assert!(!sc.is_sampled());
    }
}
