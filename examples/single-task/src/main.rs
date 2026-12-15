//! The worker of the `shout` pipeline (`examples/pipelines`), a stage in Job mode. The
//! orchestrator starts one pod per queued task with `CELLO_WORKER_CAPACITY=1`; the pod handles
//! that task and exits, and the exit status tells the Job how it went: 0 succeeded, 1 failed
//! and may be tried again, 3 failed for good, 2 anything else.
//!
//! The `shout` task takes `{"text": "hello"}` and returns `{"text": "HELLO"}`.

use std::convert::Infallible;
use std::process::ExitCode;

use cello_sdk::worker::{Lifecycle, TaskContext, Worker};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
struct Text {
    text: String,
}

async fn shout(_: TaskContext, input: Text) -> Result<Text, Infallible> {
    Ok(Text {
        text: input.text.to_uppercase(),
    })
}

#[tokio::main]
async fn main() -> ExitCode {
    let mut worker = match Worker::builder().lifecycle(Lifecycle::SingleTask).build() {
        Ok(worker) => worker,
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::from(2);
        }
    };
    if let Err(error) = worker.handle("shout", shout) {
        eprintln!("{error}");
        return ExitCode::from(2);
    }
    cello_sdk::worker::main(worker).await
}
