//! The metrics through a real worker run.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use cello_sdk::testkit::{TestTask, run_task, worker_builder};
use cello_sdk::worker::{Metrics, TaskContext, TaskStatus};
use cello_sdk_prometheus::WorkerMetrics;
use prometheus_client::encoding::text::encode;
use prometheus_client::registry::Registry;
use serde_json::json;

fn exposition(registry: &Registry) -> String {
    let mut out = String::new();
    encode(&mut out, registry).unwrap();
    out
}

fn sample_lines(text: &str, prefix: &str) -> Vec<String> {
    text.lines()
        .filter(|l| l.starts_with(prefix))
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn one_sample_per_task_name_and_status_after_a_succeeded_and_a_failed_task() {
    let mut registry = Registry::default();
    let metrics = WorkerMetrics::new(&mut registry);

    for (name, fail) in [("ok", false), ("bad", true)] {
        let mut worker = worker_builder().metrics(metrics.clone()).build().unwrap();
        worker
            .handle(name, move |_: TaskContext, _: ()| async move {
                if fail {
                    Err("boom".to_owned())
                } else {
                    Ok::<_, String>(1)
                }
            })
            .unwrap();
        let result = run_task(worker, TestTask::new(name, json!(null))).await;
        assert_eq!(result.status(), if fail { "failed" } else { "succeeded" });
    }

    let text = exposition(&registry);
    let mut samples = sample_lines(&text, "cello_worker_task_results_total");
    samples.sort();
    assert_eq!(
        samples,
        [
            r#"cello_worker_task_results_total{task_name="bad",status="failed"} 1"#,
            r#"cello_worker_task_results_total{task_name="ok",status="succeeded"} 1"#,
        ],
        "{text}"
    );
    // The histogram has a count per task and status, and nothing is in flight.
    for labels in [
        r#"task_name="ok",status="succeeded""#,
        r#"task_name="bad",status="failed""#,
    ] {
        let count = format!("cello_worker_task_duration_seconds_count{{{labels}}} 1");
        assert!(text.contains(&count), "{count} in {text}");
    }
    assert!(
        text.contains(r#"cello_worker_tasks_in_flight{task_name="ok"} 0"#),
        "{text}"
    );
    assert!(
        text.contains(r#"cello_worker_tasks_in_flight{task_name="bad"} 0"#),
        "{text}"
    );
}

#[test]
fn in_flight_counts_started_tasks_and_the_buckets_are_the_default_ones() {
    let mut registry = Registry::default();
    let metrics = WorkerMetrics::new(&mut registry);
    metrics.task_started("a");
    metrics.task_started("a");
    let text = exposition(&registry);
    assert!(
        text.contains(r#"cello_worker_tasks_in_flight{task_name="a"} 2"#),
        "{text}"
    );

    metrics.task_finished(
        "a",
        TaskStatus::Dropped,
        std::time::Duration::from_millis(30),
    );
    let text = exposition(&registry);
    assert!(
        text.contains(r#"cello_worker_tasks_in_flight{task_name="a"} 1"#),
        "{text}"
    );
    assert!(
        text.contains(r#"cello_worker_task_results_total{task_name="a",status="dropped"} 1"#),
        "{text}"
    );
    for le in [
        "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1.0", "2.5", "5.0", "10.0", "+Inf",
    ] {
        assert!(
            text.contains(&format!(r#"cello_worker_task_duration_seconds_bucket{{le="{le}",task_name="a",status="dropped"}}"#)),
            "bucket {le} in {text}"
        );
    }
}
