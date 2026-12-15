//! Prints the manifests of the example pipelines, or with `-o <dir>` writes them to files.
//!
//! `EXAMPLE_WORKER_IMAGE` and `EXAMPLE_SINGLE_TASK_IMAGE` set the worker images and
//! `EXAMPLE_NAMESPACE` the namespace.

use std::process::ExitCode;

use example_pipelines::{Images, pipelines};

fn main() -> ExitCode {
    let var =
        |name: &str, default: &str| std::env::var(name).unwrap_or_else(|_| default.to_owned());
    let images = Images {
        worker: var(
            "EXAMPLE_WORKER_IMAGE",
            "ghcr.io/cellodotdev/cello-sdk-rs-example-worker:0.1.0",
        ),
        single_task: var(
            "EXAMPLE_SINGLE_TASK_IMAGE",
            "ghcr.io/cellodotdev/cello-sdk-rs-example-single-task:0.1.0",
        ),
    };
    cello_sdk::pipeline::main(&pipelines(&images, &var("EXAMPLE_NAMESPACE", "examples")))
}
