//! The interceptor through a real worker run, with an in-memory exporter.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::convert::Infallible;

use cello_sdk::testkit::{TestTask, run_task, worker_builder};
use cello_sdk::worker::TaskContext;
use cello_sdk_otel::TraceInterceptor;
use opentelemetry::global::BoxedTracer;
use opentelemetry::trace::{SpanId, SpanKind, TraceId, TracerProvider};
use opentelemetry::{KeyValue, Value};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use serde_json::json;

const TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

fn provider() -> (SdkTracerProvider, InMemorySpanExporter) {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    (provider, exporter)
}

fn interceptor(provider: &SdkTracerProvider) -> TraceInterceptor {
    TraceInterceptor::with_tracer(BoxedTracer::new(Box::new(provider.tracer("test"))))
}

fn attribute<'a>(attrs: &'a [KeyValue], key: &str) -> Option<&'a Value> {
    attrs
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| &kv.value)
}

#[tokio::test]
async fn the_span_is_a_child_of_the_span_in_the_tasks_traceparent() {
    let (provider, exporter) = provider();
    let mut worker = worker_builder()
        .interceptor(interceptor(&provider))
        .build()
        .unwrap();
    worker
        .handle("work", |_: TaskContext, _: ()| async move {
            Ok::<_, Infallible>(1)
        })
        .unwrap();
    let task = TestTask {
        traceparent: Some(TRACEPARENT.into()),
        tracestate: Some("vendor=1".into()),
        run_id: Some("00000000-0000-4000-8000-0000000000aa".into()),
        namespace: Some("shop".into()),
        pipeline: Some("orders".into()),
        ..TestTask::new("work", json!(null))
    };
    run_task(worker, task).await.assert_succeeded();

    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    let span = &spans[0];
    assert_eq!(span.name, "handle work");
    assert_eq!(span.span_kind, SpanKind::Consumer);
    assert_eq!(
        span.parent_span_id,
        SpanId::from_hex("00f067aa0ba902b7").unwrap()
    );
    assert_eq!(
        span.span_context.trace_id(),
        TraceId::from_hex("4bf92f3577b34da6a3ce929d0e0e4736").unwrap()
    );
    assert_eq!(span.span_context.trace_state().header(), "vendor=1");
    assert_eq!(
        attribute(&span.attributes, "cello.task.name")
            .map(ToString::to_string)
            .as_deref(),
        Some("work")
    );
    assert_eq!(
        attribute(&span.attributes, "cello.pipeline")
            .map(ToString::to_string)
            .as_deref(),
        Some("orders")
    );
    assert!(attribute(&span.attributes, "cello.run.id").is_some());
    assert!(attribute(&span.attributes, "cello.stage").is_some());
    assert_eq!(
        attribute(&span.attributes, "cello.task.attempt")
            .map(ToString::to_string)
            .as_deref(),
        Some("1")
    );
}

#[tokio::test]
async fn a_task_without_a_valid_traceparent_starts_a_new_trace_and_errors_are_recorded() {
    let (provider, exporter) = provider();
    let mut worker = worker_builder()
        .interceptor(interceptor(&provider))
        .build()
        .unwrap();
    worker
        .handle("work", |_: TaskContext, _: ()| async move {
            Err::<(), _>("handler failed")
        })
        .unwrap();
    let task = TestTask {
        traceparent: Some("not-a-traceparent".into()),
        ..TestTask::new("work", json!(null))
    };
    run_task(worker, task).await.assert_failed(true);

    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].parent_span_id, SpanId::INVALID);
    assert!(spans[0].span_context.trace_id() != TraceId::INVALID);
    assert!(matches!(
        spans[0].status,
        opentelemetry::trace::Status::Error { ref description } if description == "handler failed"
    ));
    assert!(spans[0].events.iter().any(|e| e.name == "exception"));
}

#[tokio::test]
async fn the_handler_runs_inside_the_span() {
    let (provider, exporter) = provider();
    let mut worker = worker_builder()
        .interceptor(interceptor(&provider))
        .build()
        .unwrap();
    worker
        .handle("work", |_: TaskContext, _: ()| async move {
            use opentelemetry::trace::TraceContextExt;
            let cx = opentelemetry::Context::current();
            Ok::<_, Infallible>(cx.span().span_context().span_id().to_string())
        })
        .unwrap();
    let result = run_task(worker, TestTask::new("work", json!(null))).await;
    let inside: String = result.output();
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans[0].span_context.span_id().to_string(), inside);
}
