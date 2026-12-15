//! Outcomes a handler can ask for besides success and an ordinary failure.

use std::error::Error as StdError;
use std::fmt;
use std::time::Duration;

use tracing::warn;

use super::result::ResultBody;
use crate::BoxError;

/// The largest `retryAfterSeconds` the protocol accepts.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(86_400);

/// Marks an error as final: the task ends failed whatever the stage's retry policy.
///
/// Return it from a handler, or wrap it: the runtime finds it anywhere in the error's
/// [`source`](std::error::Error::source) chain, so errors that wrap it with `thiserror` or
/// `anyhow` keep the mark. The error text sent to the orchestrator is the text of the outermost
/// error.
#[derive(Debug)]
pub struct NonRetryable(BoxError);

impl NonRetryable {
    /// Wraps `source`, the reason the task cannot succeed.
    pub fn new(source: impl Into<BoxError>) -> Self {
        Self(source.into())
    }
}

impl fmt::Display for NonRetryable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl StdError for NonRetryable {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(self.0.as_ref())
    }
}

/// Asks the orchestrator to deliver the task again instead of failing it.
///
/// Return it from a handler, or wrap it: the runtime finds it anywhere in the error's
/// [`source`](std::error::Error::source) chain.
///
/// - [`Retry::after`]: another delivery after a delay, without using up an attempt.
/// - [`Retry::counted`]: another delivery that counts as an attempt, using the stage's backoff.
/// - [`Retry::rate_limited`]: a provider throttled the task; additionally pauses the stage's
///   queue when the stage declares `rateLimit.pause`.
///
/// A retry needs the `result-retry` feature of the orchestrator, `pause_stage` also
/// `stage-pause`. Without them the runtime reports an ordinary failure and logs a warning.
#[derive(Debug, Clone)]
pub struct Retry {
    after: Option<Duration>,
    count_attempt: bool,
    pause_stage: bool,
    message: Option<String>,
}

impl Retry {
    /// Another delivery after `delay`, without using up an attempt: the task was not at fault,
    /// for example because a dependency was briefly unavailable. The delay is rounded up to
    /// whole seconds and capped at 24 hours.
    pub fn after(delay: Duration) -> Self {
        Self {
            after: Some(delay),
            count_attempt: false,
            pause_stage: false,
            message: None,
        }
    }

    /// Another delivery that counts as an attempt, after the stage's backoff.
    pub fn counted() -> Self {
        Self {
            after: None,
            count_attempt: true,
            pause_stage: false,
            message: None,
        }
    }

    /// A provider throttled the task. The delivery does not count, the task is delivered again
    /// after `pause`, and a stage that declares `rateLimit.pause` stops claiming tasks for the
    /// length of its own pause.
    pub fn rate_limited(pause: Duration) -> Self {
        Self {
            after: Some(pause),
            count_attempt: false,
            pause_stage: true,
            message: None,
        }
    }

    /// Sets the error text stored with the task. It must not contain task input or output.
    #[must_use]
    pub fn with_message(mut self, message: impl Into<String>) -> Self {
        self.message = Some(message.into());
        self
    }

    /// The delay before the next delivery; `None` uses the stage's backoff.
    pub fn retry_after(&self) -> Option<Duration> {
        self.after
    }

    /// Whether the delivery counts as an attempt.
    pub fn count_attempt(&self) -> bool {
        self.count_attempt
    }

    /// Whether the stage's queue is paused too.
    pub fn pause_stage(&self) -> bool {
        self.pause_stage
    }
}

impl fmt::Display for Retry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.message {
            Some(m) => f.write_str(m),
            None if self.pause_stage => f.write_str("rate limited"),
            None => f.write_str("retry requested"),
        }
    }
}

impl StdError for Retry {}

/// Which result fields the orchestrator accepts.
#[derive(Clone, Copy)]
pub(crate) struct Support {
    pub(crate) result_retry: bool,
    pub(crate) stage_pause: bool,
}

pub(crate) const FEATURE_RESULT_RETRY: &str = "result-retry";
pub(crate) const FEATURE_STAGE_PAUSE: &str = "stage-pause";

enum Outcome<'a> {
    Failed,
    NonRetryable,
    Retry(&'a Retry),
}

/// Finds the first `NonRetryable` or `Retry` in the source chain of `err`.
fn classify<'a>(err: &'a (dyn StdError + 'static)) -> Outcome<'a> {
    for e in std::iter::successors(Some(err), |&e| e.source()) {
        if let Some(retry) = e.downcast_ref::<Retry>() {
            return Outcome::Retry(retry);
        }
        if e.downcast_ref::<NonRetryable>().is_some() {
            return Outcome::NonRetryable;
        }
    }
    Outcome::Failed
}

fn downgraded(outcome: &str, feature: &str) {
    warn!(outcome, feature, "outcome downgraded");
}

/// The result a handler's error is reported as. An outcome the orchestrator did not advertise
/// support for is reported as an ordinary failure instead.
pub(crate) fn result_body(err: &(dyn StdError + 'static), support: Support) -> ResultBody {
    let message = err.to_string();
    match classify(err) {
        Outcome::Failed => ResultBody::failed(&message),
        Outcome::NonRetryable if support.result_retry => ResultBody::non_retryable(&message),
        Outcome::NonRetryable => {
            downgraded("non_retryable", FEATURE_RESULT_RETRY);
            ResultBody::failed(&message)
        }
        Outcome::Retry(_) if !support.result_retry => {
            downgraded("retry", FEATURE_RESULT_RETRY);
            ResultBody::failed(&message)
        }
        Outcome::Retry(retry) => {
            let pause_stage = retry.pause_stage && {
                if !support.stage_pause {
                    downgraded("pause_stage", FEATURE_STAGE_PAUSE);
                }
                support.stage_pause
            };
            ResultBody::retry(
                &message,
                retry.after.map(ceil_seconds),
                retry.count_attempt,
                pause_stage,
            )
        }
    }
}

/// Whole seconds, rounded up and capped at what the protocol accepts.
fn ceil_seconds(d: Duration) -> u64 {
    let d = d.min(MAX_RETRY_AFTER);
    d.as_secs() + u64::from(d.subsec_nanos() > 0)
}
