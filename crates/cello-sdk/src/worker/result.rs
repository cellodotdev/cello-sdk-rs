use bytes::Bytes;
use serde::Serialize;
use serde_json::value::RawValue;

use super::{ResultStatus, TaskStatus};

/// The orchestrator keeps at most this many bytes of `error.message`.
const MAX_MESSAGE_BYTES: usize = 4096;

/// The body of `POST .../result`.
pub(crate) struct ResultBody {
    status: Status,
    output: Option<Bytes>,
    output_ref: Option<String>,
    message: Option<String>,
    retryable: Option<bool>,
    retry_after_seconds: Option<u64>,
    count_attempt: Option<bool>,
    pause_stage: bool,
}

#[derive(Clone, Copy)]
enum Status {
    Succeeded,
    Failed,
    Retry,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Wire<'a> {
    status: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    output: Option<&'a RawValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_ref: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<WireError<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    retryable: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    retry_after_seconds: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    count_attempt: Option<bool>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pause_stage: bool,
}

#[derive(Serialize)]
struct WireError<'a> {
    message: &'a str,
}

/// Sent when the body cannot be encoded, which cannot happen for valid output.
const FALLBACK: &[u8] = br#"{"status":"failed","error":{"message":"result does not encode"}}"#;

impl ResultBody {
    fn base(status: Status) -> Self {
        Self {
            status,
            output: None,
            output_ref: None,
            message: None,
            retryable: None,
            retry_after_seconds: None,
            count_attempt: None,
            pause_stage: false,
        }
    }

    /// A succeeded result carrying `output`, which must be valid JSON.
    pub(crate) fn succeeded(output: Bytes) -> Self {
        Self {
            output: Some(output),
            ..Self::base(Status::Succeeded)
        }
    }

    /// A succeeded result whose output was uploaded under `output_ref`.
    pub(crate) fn by_reference(output_ref: String) -> Self {
        Self {
            output_ref: Some(output_ref),
            ..Self::base(Status::Succeeded)
        }
    }

    /// A failed result. The message is cut to the orchestrator's 4096 bytes.
    pub(crate) fn failed(message: &str) -> Self {
        let message = if message.is_empty() {
            "task failed"
        } else {
            message
        };
        Self {
            message: Some(cut(message, MAX_MESSAGE_BYTES).to_owned()),
            ..Self::base(Status::Failed)
        }
    }

    /// A failed result that ends the task whatever the stage's retry policy.
    pub(crate) fn non_retryable(message: &str) -> Self {
        Self {
            retryable: Some(false),
            ..Self::failed(message)
        }
    }

    /// A retry result: another delivery is wanted.
    pub(crate) fn retry(
        message: &str,
        retry_after_seconds: Option<u64>,
        count_attempt: bool,
        pause_stage: bool,
    ) -> Self {
        let message = if message.is_empty() {
            "retry requested"
        } else {
            message
        };
        Self {
            message: Some(cut(message, MAX_MESSAGE_BYTES).to_owned()),
            retry_after_seconds,
            count_attempt: Some(count_attempt),
            pause_stage,
            ..Self::base(Status::Retry)
        }
    }

    pub(crate) fn is_failed(&self) -> bool {
        matches!(self.status, Status::Failed)
    }

    /// The status the task ends with when this result is accepted.
    pub(crate) fn task_status(&self) -> TaskStatus {
        match self.status {
            Status::Succeeded => TaskStatus::Succeeded,
            Status::Failed => TaskStatus::Failed,
            Status::Retry => TaskStatus::Retry,
        }
    }

    /// The result as [`Stopped::TaskReported`](super::Stopped::TaskReported) carries it.
    pub(crate) fn result_status(&self) -> ResultStatus {
        match self.status {
            Status::Succeeded => ResultStatus::Succeeded,
            Status::Failed => ResultStatus::Failed {
                retryable: self.retryable != Some(false),
            },
            Status::Retry => ResultStatus::Retry,
        }
    }

    pub(crate) fn status(&self) -> &'static str {
        match self.status {
            Status::Succeeded => "succeeded",
            Status::Failed => "failed",
            Status::Retry => "retry",
        }
    }

    pub(crate) fn encode(&self) -> Bytes {
        let output = self
            .output
            .as_ref()
            .and_then(|o| serde_json::from_slice::<&RawValue>(o).ok());
        let wire = Wire {
            status: self.status(),
            output,
            output_ref: self.output_ref.as_deref(),
            error: self.message.as_deref().map(|message| WireError { message }),
            retryable: self.retryable,
            retry_after_seconds: self.retry_after_seconds,
            count_attempt: self.count_attempt,
            pause_stage: self.pause_stage,
        };
        match serde_json::to_vec(&wire) {
            Ok(v) => Bytes::from(v),
            Err(_) => Bytes::from_static(FALLBACK),
        }
    }

    /// Shortens the message until the encoded body is at most `limit` bytes.
    pub(crate) fn fit_message(mut self, limit: usize) -> Self {
        loop {
            let size = self.encode().len();
            let Some(message) = self.message.as_mut() else {
                return self;
            };
            if size <= limit || message.is_empty() {
                return self;
            }
            let keep = message.len().saturating_sub(size - limit);
            let end = message.floor_char_boundary(keep.min(message.len() - 1));
            message.truncate(end);
        }
    }
}

/// `s` cut to at most `max` bytes at a character boundary.
fn cut(s: &str, max: usize) -> &str {
    &s[..s.floor_char_boundary(max)]
}
