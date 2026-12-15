//! Checks a finished run of the example pipeline through the orchestrator API (`scripts/e2e.sh`).
//!
//! ```text
//! e2e-check --run <id> --namespace <ns> --pipeline <name> --pods <pod,pod,...> [--stage square]
//! ```
//!
//! It asserts that every task of the stage succeeded on a worker; that each of those workers is
//! listed by `list_workers` with the pipeline's scope (so it registered with its injected
//! `CELLO_WORKER_NAMESPACE` and `CELLO_WORKER_PIPELINE` and authenticated with its token file);
//! and that the worker names are pods of the stage Deployments. Exits 1 with the reason when a
//! check fails, 2 for bad arguments.

use std::collections::HashMap;
use std::process::ExitCode;

use cello_sdk::client::{Client, ListRunTasksQuery, ListWorkersQuery, RunTask, Scope, TaskState};

struct Args {
    run: String,
    namespace: String,
    pipeline: String,
    stage: String,
    pods: Vec<String>,
}

fn parse(args: impl IntoIterator<Item = String>) -> Result<Args, String> {
    let mut values: HashMap<String, String> = HashMap::new();
    let mut args = args.into_iter();
    while let Some(flag) = args.next() {
        let name = flag
            .strip_prefix("--")
            .ok_or(format!("unexpected argument {flag}"))?;
        if !matches!(name, "run" | "namespace" | "pipeline" | "stage" | "pods") {
            return Err(format!("unknown flag {flag}"));
        }
        let value = args.next().ok_or(format!("{flag} needs a value"))?;
        values.insert(name.to_owned(), value);
    }
    let mut take = |name: &str| values.remove(name).ok_or(format!("--{name} is required"));
    let (run, namespace, pipeline, pods) = (
        take("run")?,
        take("namespace")?,
        take("pipeline")?,
        take("pods")?,
    );
    Ok(Args {
        run,
        namespace,
        pipeline,
        stage: values
            .remove("stage")
            .unwrap_or_else(|| "square".to_owned()),
        pods: pods
            .split(',')
            .filter(|p| !p.is_empty())
            .map(str::to_owned)
            .collect(),
    })
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = match parse(std::env::args().skip(1)) {
        Ok(args) => args,
        Err(message) => {
            eprintln!(
                "e2e-check: {message}\nusage: e2e-check --run <id> --namespace <ns> --pipeline <name> --pods <a,b,c> [--stage square]"
            );
            return ExitCode::from(2);
        }
    };
    match check(&args).await {
        Ok(summary) => {
            println!("e2e-check: ok: {summary}");
            ExitCode::SUCCESS
        }
        Err(reason) => {
            eprintln!("e2e-check: {reason}");
            ExitCode::FAILURE
        }
    }
}

async fn check(args: &Args) -> Result<String, String> {
    let client = Client::builder().build().map_err(|e| e.to_string())?;

    let tasks = stage_tasks(&client, args).await?;
    if tasks.is_empty() {
        return Err(format!(
            "run {} has no task of stage {}",
            args.run, args.stage
        ));
    }
    let mut workers_of_tasks = Vec::new();
    for task in &tasks {
        if task.state != TaskState::Succeeded {
            return Err(format!(
                "task {} of stage {} is {}, not succeeded",
                task.id, args.stage, task.state
            ));
        }
        let id = task
            .worker_id
            .as_deref()
            .ok_or(format!("task {} has no workerId", task.id))?;
        workers_of_tasks.push(id.to_owned());
    }

    let query = ListWorkersQuery {
        namespace: Some(args.namespace.clone()),
        ..ListWorkersQuery::default()
    };
    let listed = client
        .list_workers(&query)
        .await
        .map_err(|e| e.to_string())?
        .workers;
    let scope = Scope {
        namespace: args.namespace.clone(),
        pipeline: args.pipeline.clone(),
    };
    workers_of_tasks.sort();
    workers_of_tasks.dedup();
    for id in &workers_of_tasks {
        let worker = listed.iter().find(|w| &w.id == id).ok_or(format!(
            "worker {id}, which ran a task, is not in the worker list"
        ))?;
        if worker.scope.as_ref() != Some(&scope) {
            return Err(format!(
                "worker {} has scope {:?}, want {}/{}",
                worker.name, worker.scope, scope.namespace, scope.pipeline
            ));
        }
        if !args.pods.contains(&worker.name) {
            return Err(format!(
                "worker {} is not one of the pods {:?}",
                worker.name, args.pods
            ));
        }
    }
    Ok(format!(
        "{} tasks of stage {} succeeded on {} workers, all scoped to {}/{}",
        tasks.len(),
        args.stage,
        workers_of_tasks.len(),
        scope.namespace,
        scope.pipeline
    ))
}

/// Every task of the stage, over all pages.
async fn stage_tasks(client: &Client, args: &Args) -> Result<Vec<RunTask>, String> {
    let mut tasks = Vec::new();
    let mut cursor = None;
    loop {
        let query = ListRunTasksQuery {
            limit: Some(500),
            cursor: cursor.take(),
            ..ListRunTasksQuery::default()
        };
        let page = client
            .list_run_tasks(&args.run, &query)
            .await
            .map_err(|e| e.to_string())?;
        tasks.extend(page.tasks.into_iter().filter(|t| t.name == args.stage));
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => return Ok(tasks),
        }
    }
}
