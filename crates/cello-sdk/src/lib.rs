//! Rust SDK for cello.
//!
//! The SDK needs a [tokio](https://tokio.rs) runtime: every async API assumes it is
//! called from inside one.
//!
//! - [`worker`] runs task handlers against the cello orchestrator.
//! - [`client`] calls the orchestrator's `/v1` API: trigger runs, read runs, queues and workers.
//! - `pipeline` (feature `pipeline`) declares Pipelines in Rust and renders their manifests.
//! - `testkit` (feature `testkit`) is an in-process fake orchestrator and `run_task`, for testing handlers.
//! - [`CredentialSource`] and [`credentials_from_env`] supply the bearer token every request carries.

use std::pin::Pin;

pub mod client;
mod credentials;
mod env;
#[cfg(feature = "pipeline")]
pub mod pipeline;
mod protocol;
#[cfg(any(test, feature = "testkit"))]
pub mod testkit;
mod transport;
pub mod worker;

pub use credentials::{
    CredentialError, CredentialSource, StaticToken, Token, TokenFile, credentials_from_env,
};

/// A boxed, thread-safe error, the error type handlers return.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// A boxed, sendable future.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
