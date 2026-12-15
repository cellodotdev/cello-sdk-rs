//! Bearer tokens for the orchestrator: where they come from and how they are kept out of logs.
//!
//! Every request of the worker and the client carries `Authorization: Bearer <token>`: a
//! Kubernetes ServiceAccount token whose audience includes the orchestrator's `AUTH_AUDIENCE`
//! (default `cello`). Pods that the orchestrator runs get the token mounted and
//! `CELLO_TOKEN_FILE` set; hand-run workers set `CELLO_TOKEN`.

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use crate::BoxFuture;
use crate::env::EnvLookup;

const REDACTED: &str = "REDACTED";

/// Why a token could not be produced. The text never contains a token.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum CredentialError {
    /// The token file holds only white space.
    #[error("cello: token file {path} is empty")]
    EmptyFile {
        /// The path of the file.
        path: String,
    },
    /// The token file cannot be read.
    #[error("cello: token file {path}: {source}")]
    File {
        /// The path of the file.
        path: String,
        /// Why it cannot be read.
        #[source]
        source: std::io::Error,
    },
    /// A [`StaticToken`] was created from an empty value.
    #[error("cello: static token is empty")]
    EmptyStatic,
    /// A [`Token`] was created from an empty value.
    #[error("cello: token is empty")]
    Empty,
    /// The token has a control character, for example a newline.
    #[error("cello: token contains control characters")]
    ControlCharacters,
    /// The token cannot be an HTTP header value, for example because it is not ASCII.
    #[error("cello: token cannot be sent as an HTTP header value")]
    NotHeaderSafe,
}

/// A bearer token. Its `Debug` and `Display` print `REDACTED`.
#[derive(Clone)]
pub struct Token(String);

impl Token {
    /// Wraps a token. It must not be empty and must not contain control characters.
    pub fn new(value: impl Into<String>) -> Result<Self, CredentialError> {
        let value = value.into();
        if value.is_empty() {
            return Err(CredentialError::Empty);
        }
        if value.chars().any(char::is_control) {
            return Err(CredentialError::ControlCharacters);
        }
        Ok(Self(value))
    }

    /// The token. Use it only to build the `Authorization` header.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED)
    }
}

impl fmt::Display for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED)
    }
}

/// Supplies the bearer token sent with every request to the orchestrator.
///
/// [`token`](Self::token) is called once per request, so a source can rotate its token.
/// A source that fails ends the worker: the error is fatal, as a 401 answer is.
pub trait CredentialSource: Send + Sync + 'static {
    /// The token for the next request.
    fn token(&self) -> BoxFuture<'_, Result<Token, CredentialError>>;
}

/// A fixed token. Its `Debug` and `Display` print `REDACTED`.
#[derive(Clone)]
pub struct StaticToken(Token);

impl StaticToken {
    /// Trims `value`. It must not be empty and must not contain control characters.
    pub fn new(value: impl AsRef<str>) -> Result<Self, CredentialError> {
        let value = value.as_ref().trim();
        if value.is_empty() {
            return Err(CredentialError::EmptyStatic);
        }
        Token::new(value).map(Self)
    }
}

impl CredentialSource for StaticToken {
    fn token(&self) -> BoxFuture<'_, Result<Token, CredentialError>> {
        Box::pin(std::future::ready(Ok(self.0.clone())))
    }
}

impl fmt::Debug for StaticToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED)
    }
}

impl fmt::Display for StaticToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED)
    }
}

/// Reads the token from a file on every call and trims surrounding white space. The kubelet
/// rewrites a projected ServiceAccount token before it expires; reading per request picks up
/// the new one without a restart.
pub struct TokenFile {
    path: PathBuf,
}

impl TokenFile {
    /// A source that reads `path`.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }
}

impl CredentialSource for TokenFile {
    fn token(&self) -> BoxFuture<'_, Result<Token, CredentialError>> {
        Box::pin(async move {
            let path = self.path.display().to_string();
            let raw = tokio::fs::read_to_string(&self.path)
                .await
                .map_err(|source| CredentialError::File {
                    path: path.clone(),
                    source,
                })?;
            let value = raw.trim();
            if value.is_empty() {
                return Err(CredentialError::EmptyFile { path });
            }
            Token::new(value)
        })
    }
}

impl fmt::Debug for TokenFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenFile")
            .field("path", &self.path)
            .field("token", &REDACTED)
            .finish()
    }
}

const TOKEN_FILE_ENV: &str = "CELLO_TOKEN_FILE";
const TOKEN_ENV: &str = "CELLO_TOKEN";

/// The credentials the environment configures: the file named by `CELLO_TOKEN_FILE`, which is
/// read again for every request, else the token in `CELLO_TOKEN`, else `None`, which sends no
/// header. Empty variables count as unset.
pub fn credentials_from_env() -> Result<Option<Arc<dyn CredentialSource>>, CredentialError> {
    credentials_from_lookup(&crate::env::process_env())
}

pub(crate) fn credentials_from_lookup(
    env: &EnvLookup,
) -> Result<Option<Arc<dyn CredentialSource>>, CredentialError> {
    if let Some(path) = env(TOKEN_FILE_ENV) {
        return Ok(Some(Arc::new(TokenFile::new(path))));
    }
    // An environment variable often carries a trailing newline from `echo` or a secret mount.
    match env(TOKEN_ENV).map(|v| v.trim().to_owned()) {
        Some(token) if !token.is_empty() => Ok(Some(Arc::new(StaticToken::new(token)?))),
        _ => Ok(None),
    }
}

/// Where a builder gets its credentials.
#[derive(Default)]
pub(crate) enum Credentials {
    /// The environment: [`credentials_from_env`].
    #[default]
    FromEnv,
    /// Explicit credentials, which override the environment.
    Source(Arc<dyn CredentialSource>),
    /// Explicitly none: no `Authorization` header.
    Nothing,
}

impl Credentials {
    pub(crate) fn resolve(
        self,
        env: &EnvLookup,
    ) -> Result<Option<Arc<dyn CredentialSource>>, CredentialError> {
        match self {
            Self::FromEnv => credentials_from_lookup(env),
            Self::Source(source) => Ok(Some(source)),
            Self::Nothing => Ok(None),
        }
    }
}
