//! The conformance worker: the worker-under-test contract of cello's `docs/protocol/worker-v1.md`
//! ("Conformance suite") on this SDK. cello's conformance runner starts it in an image and drives
//! the scenarios through the orchestrator API. With `CONFORMANCE_FAULT` set it breaks one rule of
//! the protocol on purpose; the negative runs expect the runner to notice.

mod faults;

use std::process::ExitCode;
use std::time::Duration;

use bytes::Bytes;
use cello_sdk::BoxError;
use cello_sdk::worker::{NonRetryable, Retry, TaskContext, Worker, shutdown_signal};
use serde::Deserialize;
use serde_json::{Number, json};

#[derive(Deserialize)]
struct Sleep {
    seconds: Number,
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(std::io::stdout)
        .init();

    let fault = std::env::var("CONFORMANCE_FAULT").unwrap_or_default();
    let mut builder = Worker::builder().capacity(1);
    // The proxy of a fault stands between the worker and the orchestrator.
    if !fault.is_empty() {
        let upstream = std::env::var("CELLO_ORCHESTRATOR_URL").unwrap_or_default();
        match faults::install(&fault, &upstream).await {
            Ok(url) => builder = builder.base_url(url),
            Err(message) => {
                eprintln!("conformance: {message}");
                return ExitCode::from(2);
            }
        }
    }
    match run(builder).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("{err}");
            ExitCode::FAILURE
        }
    }
}

async fn run(builder: cello_sdk::worker::WorkerBuilder) -> Result<(), BoxError> {
    let mut worker = builder.build()?;
    // One registration with capacity 1: the runner expects exactly one worker, so no limits.
    worker.handle_raw("echo", |_: TaskContext, input: Bytes| async move {
        Ok::<_, BoxError>(input)
    })?;
    worker.handle_raw("fail", |_: TaskContext, _: Bytes| async move {
        Err::<Bytes, BoxError>("boom".into())
    })?;
    worker.handle_raw("fatal", |_: TaskContext, _: Bytes| async move {
        Err::<Bytes, BoxError>(NonRetryable::new("fatal").into())
    })?;
    worker.handle(
        "flaky",
        |ctx: TaskContext, _: serde_json::Value| async move {
            if ctx.attempt() == 1 {
                return Err::<serde_json::Value, BoxError>(
                    Retry::counted().with_message("flaky").into(),
                );
            }
            Ok(json!({ "attempt": ctx.attempt() }))
        },
    )?;
    worker.handle("sleep", |ctx: TaskContext, input: Sleep| async move {
        let seconds = input.seconds.as_f64().unwrap_or(0.0).max(0.0);
        tokio::select! {
            () = tokio::time::sleep(Duration::from_secs_f64(seconds)) => Ok(json!({ "slept": input.seconds })),
            () = ctx.cancelled() => Err::<serde_json::Value, BoxError>(
                format!("cancelled: {:?}", ctx.cancel_reason()).into(),
            ),
        }
    })?;
    worker.run(shutdown_signal()).await?;
    Ok(())
}
