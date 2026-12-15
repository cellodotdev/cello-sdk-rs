//! Prometheus metrics for cello workers.
//!
//! [`WorkerMetrics`] implements [`cello_sdk::worker::Metrics`] on the
//! [`prometheus-client`](https://docs.rs/prometheus-client) crate. It is a separate crate so
//! that `cello-sdk` keeps no metrics dependency (ADR 0004).
//!
//! ```
//! use cello_sdk::worker::Worker;
//! use cello_sdk_prometheus::WorkerMetrics;
//! use prometheus_client::registry::Registry;
//!
//! let mut registry = Registry::default();
//! let metrics = WorkerMetrics::new(&mut registry);
//! let worker = Worker::builder()
//!     .base_url("http://orchestrator.cello.svc:8080")
//!     .metrics(metrics)
//!     .build()
//!     .unwrap();
//! # drop(worker);
//! ```
//!
//! The metrics, with the names and labels of `cello-sdk-go`'s `celloprom`:
//!
//! - `cello_worker_task_results_total{task_name,status}`: tasks ended, by reported status
//!   (`succeeded`, `failed`, `retry`) or `dropped`;
//! - `cello_worker_task_duration_seconds{task_name,status}`: seconds from start to end;
//! - `cello_worker_tasks_in_flight{task_name}`: tasks started and not yet ended.
//!
//! Labels are bounded by the task names and four statuses, so cardinality does not grow with
//! traffic.

use std::time::Duration;

use cello_sdk::worker::{Metrics, TaskStatus};
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::registry::Registry;

/// The buckets of Go's `prometheus.DefBuckets`.
const DEFAULT_BUCKETS: [f64; 11] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ResultLabels {
    task_name: String,
    status: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct TaskLabels {
    task_name: String,
}

/// The worker metrics. Cloning shares the underlying counters.
#[derive(Clone)]
pub struct WorkerMetrics {
    results: Family<ResultLabels, Counter>,
    duration: Family<ResultLabels, Histogram>,
    in_flight: Family<TaskLabels, Gauge>,
}

impl WorkerMetrics {
    /// Creates the metrics and registers them in `registry`.
    pub fn new(registry: &mut Registry) -> Self {
        let results = Family::<ResultLabels, Counter>::default();
        let duration = Family::<ResultLabels, Histogram>::new_with_constructor(|| {
            Histogram::new(DEFAULT_BUCKETS)
        });
        let in_flight = Family::<TaskLabels, Gauge>::default();
        // The counter is exposed with the `_total` suffix.
        registry.register(
            "cello_worker_task_results",
            "Tasks the worker finished, by task name and status.",
            results.clone(),
        );
        registry.register(
            "cello_worker_task_duration_seconds",
            "Seconds from starting a task to its end, by task name and status.",
            duration.clone(),
        );
        registry.register(
            "cello_worker_tasks_in_flight",
            "Tasks the worker started and has not finished.",
            in_flight.clone(),
        );
        Self {
            results,
            duration,
            in_flight,
        }
    }
}

impl Metrics for WorkerMetrics {
    fn task_started(&self, task_name: &str) {
        self.in_flight
            .get_or_create(&TaskLabels {
                task_name: task_name.to_owned(),
            })
            .inc();
    }

    fn task_finished(&self, task_name: &str, status: TaskStatus, duration: Duration) {
        self.in_flight
            .get_or_create(&TaskLabels {
                task_name: task_name.to_owned(),
            })
            .dec();
        let labels = ResultLabels {
            task_name: task_name.to_owned(),
            status: status.as_str().to_owned(),
        };
        self.results.get_or_create(&labels).inc();
        self.duration
            .get_or_create(&labels)
            .observe(duration.as_secs_f64());
    }
}
