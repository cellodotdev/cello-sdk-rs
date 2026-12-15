//! The worker of the `squares` pipeline (`examples/pipelines`). One image serves both stages; the
//! stage's `command` (`/worker generate` or `/worker square`) says which handler this process
//! registers. Everything else, the orchestrator URL, the token file, the capacity and the queue
//! scope, comes from the variables the orchestrator injects into a managed pod.
//!
//! - `generate`: input `{"count": n}`, output `[1, 2, ..., n]`.
//! - `square`: input `[i64]` (one batch of the `PerItem` fan-out), output every item squared.

use std::convert::Infallible;
use std::process::ExitCode;

use cello_sdk::worker::{TaskContext, Worker, shutdown_signal};
use serde::Deserialize;

const USAGE: &str = "usage: worker <generate|square>";

#[derive(Deserialize)]
struct Generate {
    count: i64,
}

async fn generate(_: TaskContext, input: Generate) -> Result<Vec<i64>, Infallible> {
    Ok((1..=input.count).collect())
}

async fn square(_: TaskContext, items: Vec<i64>) -> Result<Vec<i64>, Infallible> {
    Ok(items.into_iter().map(|n| n.saturating_mul(n)).collect())
}

#[tokio::main]
async fn main() -> ExitCode {
    let stage = std::env::args().nth(1);
    if !matches!(stage.as_deref(), Some("generate" | "square")) {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    }
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(std::io::stdout)
        .init();
    match run(stage.as_deref().unwrap_or_default()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("{err}");
            ExitCode::FAILURE
        }
    }
}

async fn run(stage: &str) -> Result<(), Box<dyn std::error::Error>> {
    let mut worker = Worker::builder().build()?;
    match stage {
        "generate" => worker.handle("generate", generate)?,
        _ => worker.handle("square", square)?,
    };
    worker.run(shutdown_signal()).await?;
    Ok(())
}
