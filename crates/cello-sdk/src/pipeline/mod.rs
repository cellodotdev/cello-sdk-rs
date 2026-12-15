//! Declares cello Pipelines in Rust and renders them as the `cello.dev/v1alpha1` manifests the
//! orchestrator reconciles (feature `pipeline`).
//!
//! The types mirror the `Pipeline` custom resource of cello 0.2.0 field for field: [`Pipeline`]
//! holds `metadata` and `spec` flattened, [`Stage`] a stage and [`Worker`] the `worker` block that
//! makes the orchestrator run a stage's image as a Deployment or one Job per task. Build them with
//! struct literals and `Default`, or with the builder methods. An unset optional field is left out
//! of the manifest.
//!
//! [`Pipeline::validate`] reports every rule the pipeline breaks, each with its manifest field path
//! (for example `spec.stages[1].worker.replicas`). [`to_yaml`], [`write_dir`] and [`main`] validate
//! first and write nothing when a pipeline is invalid.
//!
//! ```
//! use std::time::Duration;
//!
//! use cello_sdk::pipeline::{Pipeline, Stage, Worker, to_yaml};
//!
//! let pipeline = Pipeline::new("squares")
//!     .namespace("examples")
//!     .schedule("0 3 * * *")
//!     .run_timeout(Duration::from_secs(600))
//!     .stage(
//!         Stage::new("square", "ghcr.io/acme/squares:1.0.0")
//!             .command(["/worker", "square"])
//!             .worker(Worker::deployment(1, 3).capacity(2)),
//!     );
//! let yaml = to_yaml(&[pipeline]).unwrap();
//! assert!(yaml.contains("kind: Pipeline"));
//! assert!(yaml.contains("runTimeout: 10m0s"));
//! ```
//!
//! The Kubernetes types of the `worker` block ([`core_v1`]) are written by hand from the CRD's
//! schema; see `docs/adr/0003-pipeline-manifests.md`.

mod cron;
mod duration;
mod generate;
mod types;
mod validate;

#[cfg(test)]
mod tests;

pub mod core_v1;

pub use cron::validate_schedule;
pub use generate::{Error, main, to_yaml, write_dir};
pub use types::{
    Backoff, BackoffType, ConcurrencyPolicy, FailurePolicy, FanOut, HistoryLimit, Pipeline,
    RateLimit, RateLimitPause, Replicas, Retry, Stage, Worker, WorkerMode,
};
pub use validate::{ValidationErrors, Violation};
