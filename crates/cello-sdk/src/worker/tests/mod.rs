//! Runtime tests: a worker against the in-process fake orchestrator.

mod auth;
mod builder;
mod context;
mod limits;
mod observe;
mod outcomes;
mod runtime;
mod shutdown;
mod single_task;
mod typed;

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::{Error, Stopped, Worker, WorkerBuilder};
use crate::testkit::FakeOrchestrator;

/// A builder that talks to `fake` and reads no environment.
pub(super) fn builder(fake: &FakeOrchestrator) -> WorkerBuilder {
    Worker::builder()
        .base_url(fake.url())
        .name("test-worker")
        .drain_timeout(Duration::from_millis(500))
        .env(HashMap::new())
}

/// A worker running in the background until [`Running::stop`].
pub(super) struct Running {
    stop: CancellationToken,
    handle: JoinHandle<Result<Stopped, Error>>,
}

pub(super) fn spawn(worker: Worker) -> Running {
    let stop = CancellationToken::new();
    let handle = tokio::spawn(worker.run(stop.clone().cancelled_owned()));
    Running { stop, handle }
}

impl Running {
    pub(super) async fn stop(self) -> Result<Stopped, Error> {
        self.stop.cancel();
        self.handle.await.expect("the worker task does not panic")
    }
}

/// Waits until `cond` holds. The tests use the real clock: a paused clock advances while a
/// loopback request is still in flight, which makes timeouts and backoffs fire too early.
pub(super) async fn wait_until(what: &str, cond: impl Fn() -> bool) {
    for _ in 0..2000 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {what}");
}

/// The output of the events the current thread's tests capture, see [`capture_logs`].
#[derive(Clone, Default)]
pub(super) struct Captured(Arc<Mutex<Vec<u8>>>);

impl Captured {
    pub(super) fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

thread_local! {
    static CAPTURE: std::cell::RefCell<Option<Captured>> = const { std::cell::RefCell::new(None) };
}

/// Writes every event to the capture of the current thread, if there is one.
struct Router;

impl io::Write for Router {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        CAPTURE.with(|c| {
            if let Some(captured) = &*c.borrow() {
                captured.0.lock().unwrap().extend_from_slice(buf);
            }
        });
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Ends the capture of the current thread when dropped.
pub(super) struct CaptureGuard;

impl Drop for CaptureGuard {
    fn drop(&mut self) {
        CAPTURE.with(|c| *c.borrow_mut() = None);
    }
}

/// Captures the events of the current thread. The tests run on current-thread runtimes, so
/// everything a worker logs lands here. One global subscriber routes events by thread: a
/// per-test subscriber would not see callsites that another test registered first.
pub(super) fn capture_logs() -> (Captured, CaptureGuard) {
    static INSTALL: std::sync::Once = std::sync::Once::new();
    INSTALL.call_once(|| {
        let subscriber = tracing_subscriber::fmt()
            .with_writer(|| Router)
            .with_ansi(false)
            .finish();
        let _ = tracing::subscriber::set_global_default(subscriber);
    });
    let captured = Captured::default();
    CAPTURE.with(|c| *c.borrow_mut() = Some(captured.clone()));
    (captured, CaptureGuard)
}
