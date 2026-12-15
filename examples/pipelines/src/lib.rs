//! A pipeline that runs a Rust worker image as managed stages.
//!
//! `squares` runs every night: stage `generate` makes a list of numbers, stage `square` squares
//! each of them in parallel. Both stages run the same image (`example-pipeline-worker`), told
//! apart by their command, as Deployments the orchestrator scales with the queue.
//!
//! `shout` runs a single-task worker (`example-single-task`) in Job mode: the orchestrator
//! starts one Job pod per queued task, and the pod exits when its task is done.

use std::time::Duration;

use cello_sdk::pipeline::core_v1::EnvFromSource;
use cello_sdk::pipeline::{Backoff, ConcurrencyPolicy, FanOut, Pipeline, Retry, Stage, Worker};

/// The images the example pipelines run.
#[derive(Debug, Clone)]
pub struct Images {
    /// The image of `example-pipeline-worker`.
    pub worker: String,
    /// The image of `example-single-task`.
    pub single_task: String,
}

/// The example pipelines, in `namespace`.
pub fn pipelines(images: &Images, namespace: &str) -> Vec<Pipeline> {
    vec![squares(images, namespace), shout(images, namespace)]
}

fn squares(images: &Images, namespace: &str) -> Pipeline {
    let settings = || vec![EnvFromSource::secret("squares-settings")];
    Pipeline::new("squares")
        .namespace(namespace)
        .schedule("0 3 * * *")
        .concurrency_policy(ConcurrencyPolicy::Forbid)
        .run_timeout(Duration::from_secs(10 * 60))
        .stage(
            Stage::new("generate", &images.worker)
                .command(["/worker", "generate"])
                .worker(Worker::deployment(1, 1).capacity(1).env_from(settings())),
        )
        .stage(
            Stage::new("square", &images.worker)
                .command(["/worker", "square"])
                .fan_out(FanOut::PerItem)
                .batch_size(2)
                .max_parallel(4)
                .retry(Retry {
                    max_attempts: 3,
                    backoff: Some(Backoff::exponential(
                        Duration::from_secs(1),
                        Duration::from_secs(30),
                    )),
                })
                .timeout(Duration::from_secs(60))
                .worker(Worker::deployment(1, 3).capacity(2).env_from(settings())),
        )
}

fn shout(images: &Images, namespace: &str) -> Pipeline {
    Pipeline::new("shout")
        .namespace(namespace)
        .run_timeout(Duration::from_secs(5 * 60))
        .stage(
            Stage::new("shout", &images.single_task)
                .command(["/worker"])
                .max_parallel(2)
                .timeout(Duration::from_secs(60))
                .worker(Worker::job().capacity(1)),
        )
}
