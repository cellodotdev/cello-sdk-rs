//! A complete cello worker with one typed handler.
use cello_sdk::worker::{TaskContext, Worker, shutdown_signal};
use std::convert::Infallible;

async fn greet(_: TaskContext, name: String) -> Result<String, Infallible> {
    Ok(format!("hello {name}"))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut worker = Worker::builder().build()?;
    worker.handle("greet", greet)?;
    worker.run(shutdown_signal()).await?;
    Ok(())
}
