//! Triggers a run of a pipeline with an idempotency key and waits for it to end.
//!
//! ```text
//! trigger <namespace> <pipeline> [--input <json>] [--idempotency-key <key>]
//! ```
//!
//! The orchestrator URL and the credentials come from the environment (`CELLO_ORCHESTRATOR_URL`,
//! `CELLO_TOKEN_FILE` or `CELLO_TOKEN`). Prints `run <id> created` (or `run <id> exists` when the
//! idempotency key found an earlier run), then `run <id> <state>` when the run ends. Exits 0 when
//! the run succeeded, 1 when it did not or a call failed, and 2 for bad arguments.

use std::process::ExitCode;
use std::time::{SystemTime, UNIX_EPOCH};

use cello_sdk::client::{Client, RunState, TriggerOptions};

const USAGE: &str =
    "usage: trigger <namespace> <pipeline> [--input <json>] [--idempotency-key <key>]";

struct Args {
    namespace: String,
    pipeline: String,
    options: TriggerOptions,
}

fn parse(args: impl IntoIterator<Item = String>) -> Result<Args, String> {
    let mut positional = Vec::new();
    let mut options = TriggerOptions::default();
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--input" => {
                let json = args.next().ok_or("--input needs a value")?;
                let value =
                    serde_json::from_str(&json).map_err(|e| format!("--input is not JSON: {e}"))?;
                options.input = Some(value);
            }
            "--idempotency-key" => {
                options.idempotency_key =
                    Some(args.next().ok_or("--idempotency-key needs a value")?);
            }
            flag if flag.starts_with("--") => return Err(format!("unknown flag {flag}")),
            _ => positional.push(arg),
        }
    }
    let [namespace, pipeline] = <[String; 2]>::try_from(positional)
        .map_err(|p| format!("want <namespace> <pipeline>, got {} arguments", p.len()))?;
    if options.idempotency_key.is_none() {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        options.idempotency_key = Some(format!("trigger-{now}"));
    }
    Ok(Args {
        namespace,
        pipeline,
        options,
    })
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = match parse(std::env::args().skip(1)) {
        Ok(args) => args,
        Err(message) => {
            eprintln!("trigger: {message}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    match run(args).await {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(err) => {
            eprintln!("{err}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> Result<bool, cello_sdk::client::Error> {
    let client = Client::builder().build()?;
    let (run, created) = client
        .trigger_run(&args.namespace, &args.pipeline, &args.options)
        .await?;
    println!(
        "run {} {}",
        run.id,
        if created { "created" } else { "exists" }
    );
    let run = client.wait_run(&run.id).await?;
    println!("run {} {}", run.id, run.state);
    Ok(run.state == RunState::Succeeded)
}
