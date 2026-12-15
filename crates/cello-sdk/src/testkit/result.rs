use serde::de::DeserializeOwned;
use serde_json::Value;

/// A result a [`FakeOrchestrator`](super::FakeOrchestrator) accepted.
///
/// The `assert_*` methods panic with a message that says what was recorded, so they can be
/// used directly in tests.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct TaskResult {
    /// The id of the worker that sent the result.
    pub worker_id: String,
    /// The id of the task.
    pub task_id: String,
    /// The name of the task.
    pub task_name: String,
    /// `succeeded`, `failed` or `retry`.
    pub status: String,
    /// The output of a succeeded result; for a result by reference, the uploaded output.
    pub output: Option<Value>,
    /// The `outputRef` of a result by reference.
    pub output_ref: Option<String>,
    /// The `error.message` of a failed or retry result.
    pub error: Option<String>,
    /// The `retryable` field of a failed result, as sent.
    pub retryable: Option<bool>,
    /// The `retryAfterSeconds` field of a retry result, as sent.
    pub retry_after_seconds: Option<i64>,
    /// The `countAttempt` field of a retry result, as sent.
    pub count_attempt: Option<bool>,
    /// The `pauseStage` field of a retry result.
    pub pause_stage: bool,
    pub(crate) body: Value,
}

impl TaskResult {
    /// The status the worker sent: `succeeded`, `failed` or `retry`.
    pub fn status(&self) -> &str {
        &self.status
    }

    /// The request body of the result, as JSON.
    pub fn body(&self) -> &Value {
        &self.body
    }

    /// The `error.message` of a failed or retry result.
    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    /// The output of a succeeded result decoded as `T`.
    ///
    /// # Panics
    ///
    /// When the result did not succeed or the output does not decode as `T`.
    pub fn output<T: DeserializeOwned>(&self) -> T {
        self.assert_succeeded();
        let output = self.output.clone().unwrap_or(Value::Null);
        serde_json::from_value(output).unwrap_or_else(|e| {
            panic!(
                "testkit: the output of task {} does not decode as {}: {e}",
                self.task_name,
                std::any::type_name::<T>()
            )
        })
    }

    /// Asserts that the task succeeded.
    ///
    /// # Panics
    ///
    /// When the recorded status is not `succeeded`.
    pub fn assert_succeeded(&self) -> &Self {
        assert!(
            self.status == "succeeded",
            "testkit: task {} was expected to succeed, but the worker reported {}",
            self.task_name,
            self.describe()
        );
        self
    }

    /// Asserts that the task failed, and that the failure is retryable or not as given: a
    /// failure without a `retryable` field is retryable.
    ///
    /// # Panics
    ///
    /// When the recorded status is not `failed` or the retryability differs.
    pub fn assert_failed(&self, retryable: bool) -> &Self {
        assert!(
            self.status == "failed" && self.retryable.unwrap_or(true) == retryable,
            "testkit: task {} was expected to fail with retryable={retryable}, but the worker reported {}",
            self.task_name,
            self.describe()
        );
        self
    }

    /// Asserts that the worker asked for another delivery.
    ///
    /// # Panics
    ///
    /// When the recorded status is not `retry`.
    pub fn assert_retry(&self) -> &Self {
        assert!(
            self.status == "retry",
            "testkit: task {} was expected to ask for a retry, but the worker reported {}",
            self.task_name,
            self.describe()
        );
        self
    }

    /// Asserts that the worker reported provider throttling: a retry that pauses the stage.
    ///
    /// # Panics
    ///
    /// When the recorded result is not a retry with `pauseStage`.
    pub fn assert_rate_limited(&self) -> &Self {
        assert!(
            self.status == "retry" && self.pause_stage,
            "testkit: task {} was expected to be rate limited, but the worker reported {}",
            self.task_name,
            self.describe()
        );
        self
    }

    fn describe(&self) -> String {
        format!("{}: {}", self.status, self.body)
    }
}
