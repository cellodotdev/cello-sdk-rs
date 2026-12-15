use std::future::Future;
use std::marker::PhantomData;

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::value::RawValue;

use super::{NonRetryable, TaskContext};
use crate::{BoxError, BoxFuture};

/// A task handler with its input and output erased to bytes of JSON.
pub(crate) trait ErasedHandler: Send + Sync {
    fn call(&self, ctx: TaskContext, input: Bytes) -> BoxFuture<'static, Result<Bytes, BoxError>>;
}

/// Wraps a raw handler: input bytes in, JSON bytes out.
pub(crate) struct RawHandler<F>(pub(crate) F);

impl<F, Fut, E> ErasedHandler for RawHandler<F>
where
    F: Fn(TaskContext, Bytes) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Bytes, E>> + Send + 'static,
    E: Into<BoxError> + 'static,
{
    fn call(&self, ctx: TaskContext, input: Bytes) -> BoxFuture<'static, Result<Bytes, BoxError>> {
        let fut = (self.0)(ctx, input);
        Box::pin(async move {
            let output = fut.await.map_err(Into::into)?;
            // The output is not echoed into the error: it is task data.
            if serde_json::from_slice::<&RawValue>(&output).is_err() {
                return Err("output is not valid JSON".into());
            }
            Ok(output)
        })
    }
}

/// Wraps a typed handler: decodes the input, encodes the output.
pub(crate) struct TypedHandler<F, In, Out>(pub(crate) F, pub(crate) PhantomData<fn(In) -> Out>);

impl<F, Fut, In, Out, E> ErasedHandler for TypedHandler<F, In, Out>
where
    F: Fn(TaskContext, In) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Out, E>> + Send + 'static,
    In: DeserializeOwned + Send + 'static,
    Out: Serialize + Send + 'static,
    E: Into<BoxError> + 'static,
{
    fn call(&self, ctx: TaskContext, input: Bytes) -> BoxFuture<'static, Result<Bytes, BoxError>> {
        let value = match serde_json::from_slice::<In>(&input) {
            Ok(value) => value,
            Err(e) => {
                // Resending the same input fails the same way, so the failure is final.
                let err = NonRetryable::new(decode_message::<In>(&e));
                return Box::pin(async move { Err(err.into()) });
            }
        };
        let fut = (self.0)(ctx, value);
        Box::pin(async move {
            let output = fut.await.map_err(Into::into)?;
            serde_json::to_vec(&output)
                .map(Bytes::from)
                .map_err(|e| format!("output does not encode: {e}").into())
        })
    }
}

/// The message for an input that does not decode. It names the target type and where the
/// problem is, but never uses the serde error's `Display`: that can echo input values.
fn decode_message<In>(e: &serde_json::Error) -> String {
    use serde_json::error::Category;
    let category = match e.classify() {
        Category::Io => "io",
        Category::Syntax => "syntax",
        Category::Data => "data",
        Category::Eof => "eof",
    };
    format!(
        "input does not decode as {}: {category} error at line {} column {}",
        std::any::type_name::<In>(),
        e.line(),
        e.column()
    )
}

/// The error a handler's panic is reported as: its text is `panic: <message>`.
///
/// The failure hook ([`WorkerBuilder::on_failure`](super::WorkerBuilder::on_failure)) gets it
/// when a handler panics; use `downcast_ref::<PanicError>()` to tell it from other errors.
#[derive(Debug)]
pub struct PanicError(String);

impl PanicError {
    pub(crate) fn new(message: String) -> Self {
        Self(message)
    }

    /// The panic message: the payload of the panic if it is a string, else `unknown`.
    pub fn message(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for PanicError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "panic: {}", self.0)
    }
}

impl std::error::Error for PanicError {}

/// The message of a panic payload.
pub(crate) fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_owned()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown".to_owned()
    }
}
